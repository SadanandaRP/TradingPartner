"""Market-hours gate and persistent single-flight queue for heavy research jobs."""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from core.database import connect
from services.exchange_calendar import load_nse_holidays, is_nse_trading_day

IST = ZoneInfo("Asia/Kolkata")
_QUEUE_KEY = "deferred_research_jobs_v1"
_LOCK = threading.RLock()
_STOP = threading.Event()
_THREAD = None
_RUNNING = False
_WINDOW_CLOSED = threading.Event()
_ALLOWED = {"historical_validation", "missed_trade_audit"}
_SAFE_START = (16, 5)
_MARKET_ACTIVITY_START = (9, 0)
_LAST_WINDOW_WARNING_REASON = None


def _read_queue():
    with connect() as db:
        row = db.execute("SELECT value FROM app_state WHERE key=?", (_QUEUE_KEY,)).fetchone()
    if not row:
        return []
    try:
        value = json.loads(row["value"])
        return [item for item in value if item.get("job") in _ALLOWED]
    except (TypeError, ValueError, AttributeError):
        return []


def _write_queue(items):
    payload = json.dumps(items, separators=(",", ":"), sort_keys=True)
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                   (_QUEUE_KEY, payload))


def _research_window(now=None):
    now = (now or datetime.now(IST)).astimezone(IST)
    # Weekends are unambiguously non-trading days and do not depend on a
    # holiday-file lookup. Weekday holidays still require the verified calendar.
    if now.weekday() >= 5:
        return True, "NON_TRADING_DAY"
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        return False, calendar.get("reason") or "NSE_HOLIDAY_CALENDAR_UNAVAILABLE"
    if not is_nse_trading_day(now.date(), calendar.get("holidays") or set()):
        return True, "NON_TRADING_DAY"
    clock = (now.hour, now.minute)
    if _MARKET_ACTIVITY_START <= clock < _SAFE_START:
        return False, "NSE_MARKET_HOURS"
    if clock < _MARKET_ACTIVITY_START:
        return False, "WAITING_FOR_POSTMARKET_OR_NONTRADING_DAY"
    return True, "POST_MARKET_SAFE_WINDOW"


def research_window_status():
    allowed, reason = _research_window()
    return {"allowed": allowed, "reason": reason, "timezone": "Asia/Kolkata",
            "historical_validation_allowed": True,
            "missed_trade_audit_allowed": True,
            "historical_validation_policy": "ANYTIME_SHARED_REST_QUOTA_GOVERNED",
            "missed_trade_audit_policy": "ANYTIME_SHARED_REST_QUOTA_GOVERNED",
            "market_activity_start": "09:00", "market_open": "09:15",
            "market_close": "15:30", "post_close_end": "16:00",
            "post_market_start": "16:05",
            "entry_authorized": False, "live_orders_enabled": False}


def _job_window(job, now=None):
    """Both historical replay jobs are market-hours independent and quota governed."""
    if job in {"historical_validation", "missed_trade_audit"}:
        return True, f"{job.upper()}_ANYTIME_SHARED_REST_QUOTA_GOVERNED"
    return _research_window(now)


def should_stop_research():
    """Current-session audit workers yield when the NSE market window closes."""
    return _WINDOW_CLOSED.is_set()


def shutdown_requested():
    """Tell all research workers to stop cooperatively during app shutdown."""
    return _STOP.is_set()


def queue_snapshot():
    with _LOCK:
        return {"queued_jobs": _read_queue(), "scheduler_running": bool(_THREAD and _THREAD.is_alive()),
                "active_heavy_research_job": _active_job(), "market_window": research_window_status(),
                "entry_authorized": False, "live_orders_enabled": False}


def _fyers_rest_ready():
    """Return whether the in-memory FYERS REST session is authenticated."""
    try:
        from services.fyers_connection import fyers_status
        status = fyers_status()
        return bool(status.get("connected")), str(status.get("connection_state") or "UNKNOWN")
    except Exception as exc:
        return False, type(exc).__name__


def _publish_waiting_for_fyers_auth(job, reason):
    detail = (
        "Waiting for FYERS read-only REST authentication before historical "
        "requests are dispatched. Connect FYERS; no history request has been sent."
        f" Connection state: {reason}."
    )
    if job == "historical_validation":
        from services.historical_validation_worker import _update, snapshot
        if snapshot().get("status") != "RUNNING":
            _update(status="QUEUED", stage="WAITING_FOR_FYERS_AUTH",
                    detail=detail, entry_authorized=False, live_orders_enabled=False)
    else:
        from services.missed_trade_audit import _set_deferred
        _set_deferred(stage="WAITING_FOR_FYERS_AUTH", detail=detail)


def _active_job():
    try:
        from services.historical_validation_worker import snapshot as historical_snapshot
        from services.missed_trade_audit import snapshot as audit_snapshot
        for name, getter in (("historical_validation", historical_snapshot),
                             ("missed_trade_audit", audit_snapshot)):
            if getter().get("status") in {"RUNNING", "QUEUED", "QUEUED_FOR_SAFE_WINDOW", "QUEUED_UNTIL_MARKET_CLOSE"}:
                return name
    except Exception:
        return None
    return None


def request(job):
    """Persist a deduplicated request; never launch heavy work in the caller."""
    if job not in _ALLOWED:
        raise ValueError("UNSUPPORTED_RESEARCH_JOB")
    allowed, reason = _job_window(job)
    with _LOCK:
        if _active_job() == job:
            queued = any(item.get("job") == job for item in _read_queue())
            return {"status": "QUEUED" if queued else "RUNNING", "job": job,
                    "reason": reason if not allowed else None,
                    "message": ("This research request is already queued; no duplicate was added."
                                if queued else
                                "This research job is already active; no duplicate was queued."),
                    "entry_authorized": False, "live_orders_enabled": False}
        items = _read_queue()
        now = datetime.now(IST).isoformat()
        existing = next((item for item in items if item.get("job") == job), None)
        if not existing:
            items.append({"job": job, "queued_at": now,
                          "status": "QUEUED"})
            _write_queue(items)
        else:
            # A deduplicated queue item represents this new operator request,
            # not the age of an earlier abandoned request. Refresh its timestamp
            # so the UI can reliably distinguish a retained report from this run.
            existing["queued_at"] = now
            existing["status"] = "QUEUED"
            _write_queue(items)
    _publish_queued_state(job)
    queued_status = "QUEUED"
    message = (
        "Historical validation is queued and will start only after FYERS read-only REST authentication is available. "
        "It uses the shared FYERS REST quota limiter and yields to live data requests."
        if job == "historical_validation" else
        "Historical missed-pattern replay and scanner-journal reconciliation are queued "
        "and will start only after FYERS read-only REST authentication is available, "
        "using the shared FYERS REST quota limiter."
        if job == "missed_trade_audit" else
        "Research request saved. It will run when the verified NSE calendar confirms a safe window."
    )
    return {"status": queued_status, "job": job, "reason": reason,
            "message": message, "entry_authorized": False, "live_orders_enabled": False}


def _publish_queued_state(job):
    now = datetime.now(IST).isoformat()
    if job == "historical_validation":
        from services.historical_validation_worker import _update, snapshot
        if snapshot().get("status") not in {"RUNNING", "QUEUED"}:
            _update(
                status="QUEUED", progress=0, stage="WAITING_FOR_FYERS_AUTH",
                detail="Waiting for FYERS read-only REST authentication before historical requests are dispatched.",
                queued_at=now, started_at=None, completed_at=None,
                symbols_loaded=0, last_error=None, failed_stage=None, failed_at=None,
                result=None, history_progress=None, replay_progress=None,
                discovery_progress=None, sensitivity_progress=None,
                walk_forward_progress=None,
                entry_authorized=False, live_orders_enabled=False,
            )
    else:
        from services.missed_trade_audit import _set_deferred
        _set_deferred(now)


def _market_close_ready(now=None):
    return _research_window(now)


def _start_job(job):
    if job == "historical_validation":
        from services.historical_validation_worker import _start_now
        _start_now()
    else:
        from services.missed_trade_audit import _start_audit_now
        _start_audit_now()


def _job_terminal(job):
    if job == "historical_validation":
        from services.historical_validation_worker import snapshot
        status = snapshot().get("status")
    else:
        from services.missed_trade_audit import snapshot
        status = snapshot().get("status")
    return status not in {"RUNNING", "QUEUED", "QUEUED_FOR_SAFE_WINDOW", "QUEUED_UNTIL_MARKET_CLOSE"}


def _run_scheduler():
    global _RUNNING, _LAST_WINDOW_WARNING_REASON
    while not _STOP.is_set():
        try:
            ready, reason = _market_close_ready()
            if ready:
                _WINDOW_CLOSED.clear()
                _LAST_WINDOW_WARNING_REASON = None
            else:
                _WINDOW_CLOSED.set()
            item = None
            fyers_ready, fyers_state = _fyers_rest_ready()
            if not _RUNNING:
                with _LOCK:
                    items = _read_queue()
                    if not fyers_ready:
                        for queued in items:
                            queued["status"] = "WAITING_FOR_FYERS_AUTH"
                        _write_queue(items)
                    else:
                        eligible_index = next(
                            (index for index, queued in enumerate(items)
                             if _job_window(queued.get("job"))[0]),
                            None,
                        )
                        if eligible_index is not None:
                            item = items[eligible_index]
                            item["status"] = "RUNNING"
                            item["started_at"] = datetime.now(IST).isoformat()
                            _write_queue(items)
                            _RUNNING = True
                        else:
                            item = None
                if not fyers_ready:
                    for queued in items:
                        if queued.get("job") in _ALLOWED:
                            _publish_waiting_for_fyers_auth(queued["job"], fyers_state)
                if item:
                    job = item["job"]
                    completed = False
                    try:
                        _start_job(job)
                        while True:
                            if _job_terminal(job):
                                completed = True
                                break
                            # Historical replay and missed-pattern replay are both
                            # market-hours independent. Only current-session jobs may
                            # yield when the market window closes.
                            if job not in {"historical_validation", "missed_trade_audit"} and _WINDOW_CLOSED.is_set():
                                break
                            allowed_now, _ = _job_window(job)
                            if not allowed_now:
                                _WINDOW_CLOSED.set()
                            if _STOP.wait(2):
                                break
                    except Exception as exc:
                        _mark_job_error(job, exc)
                        completed = True
                    finally:
                        with _LOCK:
                            remaining = _read_queue()
                            if completed:
                                remaining = [queued for queued in remaining
                                             if queued.get("job") != job]
                            else:
                                for queued in remaining:
                                    if queued.get("job") == job:
                                        queued["status"] = "QUEUED_FOR_SAFE_WINDOW"
                                        queued.pop("started_at", None)
                            _write_queue(remaining)
                        _RUNNING = False
            if not _RUNNING and item is None:
                if reason not in {"WAITING_FOR_POSTMARKET_OR_NONTRADING_DAY", "NON_TRADING_DAY"}:
                    if reason != _LAST_WINDOW_WARNING_REASON:
                        import logging
                        logging.getLogger("tradingpartner.research").warning(
                            "Deferred research scheduler window closed: %s", reason
                        )
                        _LAST_WINDOW_WARNING_REASON = reason
                else:
                    _LAST_WINDOW_WARNING_REASON = None
        except Exception:
            # Fail closed: keep queued work persisted and retry on the next poll.
            import logging
            logging.getLogger("tradingpartner.research").exception(
                "Deferred research scheduler iteration failed"
            )
        # Poll quickly while an operator-requested job is waiting for FYERS
        # authentication; otherwise retain the low-frequency idle poll.
        try:
            queued_work = bool(_read_queue())
        except Exception:
            queued_work = False
        _STOP.wait(2 if queued_work else 20)


def _mark_job_error(job, exc):
    message = f"{type(exc).__name__}: {str(exc)[:200]}"
    if job == "historical_validation":
        from services.historical_validation_worker import _update
        failed_at = datetime.now(IST).isoformat()
        _update(
            status="ERROR",
            stage="ERROR",
            failed_stage="DEFERRED_RESEARCH_SCHEDULER",
            failed_at=failed_at,
            completed_at=failed_at,
            last_error=message,
            detail=f"Deferred research scheduler could not dispatch or monitor the historical job: {message}",
        )
    else:
        from services.missed_trade_audit import _mark_start_error
        _mark_start_error(message)


def start_scheduler():
    global _THREAD, _RUNNING
    with _LOCK:
        if _THREAD and _THREAD.is_alive():
            return
        # Research requests are process-scoped operator actions. A queue entry
        # left by a prior process must never auto-start in a fresh app session;
        # the operator can explicitly submit it again after reconnecting FYERS.
        _write_queue([])
        _RUNNING = False
        _STOP.clear()
        allowed, _ = _research_window()
        if allowed:
            _WINDOW_CLOSED.clear()
        else:
            _WINDOW_CLOSED.set()
        _THREAD = threading.Thread(target=_run_scheduler, name="DeferredResearchScheduler", daemon=True)
        _THREAD.start()
    # No previous-process requests are restored; the queue starts empty.


def stop_scheduler():
    """Close the research window and join every owned research worker at shutdown."""
    _STOP.set()
    _WINDOW_CLOSED.set()
    with _LOCK:
        scheduler_thread = _THREAD
    if scheduler_thread and scheduler_thread.is_alive():
        scheduler_thread.join(timeout=2.0)

    workers = []
    try:
        from services.historical_validation_worker import worker_thread as historical_thread
        workers.append(("historical_validation", historical_thread()))
    except Exception:
        pass
    try:
        from services.missed_trade_audit import worker_thread as audit_thread
        workers.append(("missed_trade_audit", audit_thread()))
    except Exception:
        pass
    for _, worker in workers:
        if worker and worker.is_alive():
            worker.join(timeout=3.0)
    alive = [name for name, worker in workers if worker and worker.is_alive()]
    return {"worker_alive": bool((scheduler_thread and scheduler_thread.is_alive()) or alive),
            "research_workers_alive": alive}
