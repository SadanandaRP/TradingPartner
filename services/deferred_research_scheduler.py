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
_ALLOWED = {"historical_validation", "missed_trade_audit"}
_SAFE_START = (15, 35)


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


def queue_snapshot():
    with _LOCK:
        return {"queued_jobs": _read_queue(), "scheduler_running": bool(_THREAD and _THREAD.is_alive()),
                "active_heavy_research_job": _active_job(), "entry_authorized": False,
                "live_orders_enabled": False}


def _active_job():
    try:
        from services.historical_validation_worker import snapshot as historical_snapshot
        from services.missed_trade_audit import snapshot as audit_snapshot
        for name, getter in (("historical_validation", historical_snapshot),
                             ("missed_trade_audit", audit_snapshot)):
            if getter().get("status") in {"RUNNING", "QUEUED"}:
                return name
    except Exception:
        return None
    return None


def request(job):
    """Persist a deduplicated request; never launch heavy work in the caller."""
    if job not in _ALLOWED:
        raise ValueError("UNSUPPORTED_RESEARCH_JOB")
    with _LOCK:
        if _active_job() == job:
            return {"status": "RUNNING", "job": job,
                    "message": "This research job is already active; no duplicate was queued.",
                    "entry_authorized": False, "live_orders_enabled": False}
        items = _read_queue()
        existing = next((item for item in items if item.get("job") == job), None)
        if not existing:
            now = datetime.now(IST).isoformat()
            items.append({"job": job, "queued_at": now, "status": "QUEUED_UNTIL_MARKET_CLOSE"})
            _write_queue(items)
        else:
            existing["status"] = "QUEUED_UNTIL_MARKET_CLOSE"
            _write_queue(items)
    _publish_queued_state(job)
    return {"status": "QUEUED_UNTIL_MARKET_CLOSE", "job": job,
            "message": "Research request saved. It will run after the NSE session closes.",
            "entry_authorized": False, "live_orders_enabled": False}


def _publish_queued_state(job):
    now = datetime.now(IST).isoformat()
    if job == "historical_validation":
        from services.historical_validation_worker import _update, snapshot
        if snapshot().get("status") not in {"RUNNING", "QUEUED"}:
            _update(status="QUEUED_UNTIL_MARKET_CLOSE", stage="WAITING_FOR_MARKET_CLOSE",
                    detail="Queued; live feed and scanner have priority.",
                    queued_at=now, entry_authorized=False, live_orders_enabled=False)
    else:
        from services.missed_trade_audit import _set_deferred
        _set_deferred(now)


def _market_close_ready(now=None):
    now = (now or datetime.now(IST)).astimezone(IST)
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        return False, calendar.get("reason") or "NSE_HOLIDAY_CALENDAR_UNAVAILABLE"
    if not is_nse_trading_day(now.date(), calendar.get("holidays") or set()):
        return False, "NOT_AN_NSE_TRADING_DAY"
    if (now.hour, now.minute) < _SAFE_START:
        return False, "WAITING_FOR_NSE_MARKET_CLOSE"
    return True, "MARKET_CLOSED_SAFE_WINDOW"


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
    return status not in {"RUNNING", "QUEUED", "QUEUED_UNTIL_MARKET_CLOSE"}


def _run_scheduler():
    global _RUNNING
    while not _STOP.is_set():
        try:
            ready, reason = _market_close_ready()
            if ready and not _RUNNING:
                with _LOCK:
                    items = _read_queue()
                    if items:
                        item = items[0]
                        item["status"] = "RUNNING"
                        item["started_at"] = datetime.now(IST).isoformat()
                        _write_queue(items)
                        _RUNNING = True
                    else:
                        item = None
                if item:
                    job = item["job"]
                    completed = False
                    try:
                        _start_job(job)
                        while True:
                            if _job_terminal(job):
                                completed = True
                                break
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
                                        queued["status"] = "QUEUED_UNTIL_MARKET_CLOSE"
                                        queued.pop("started_at", None)
                            _write_queue(remaining)
                        _RUNNING = False
            else:
                if reason not in {"WAITING_FOR_NSE_MARKET_CLOSE", "NOT_AN_NSE_TRADING_DAY"}:
                    pass
        except Exception:
            # Fail closed: keep queued work persisted and retry on the next poll.
            pass
        _STOP.wait(20)


def _mark_job_error(job, exc):
    message = f"{type(exc).__name__}: {str(exc)[:200]}"
    if job == "historical_validation":
        from services.historical_validation_worker import _update
        _update(status="ERROR", stage="ERROR", last_error=message,
                detail="Deferred research job failed to start.")
    else:
        from services.missed_trade_audit import _mark_start_error
        _mark_start_error(message)


def start_scheduler():
    global _THREAD
    with _LOCK:
        if _THREAD and _THREAD.is_alive():
            return
        _STOP.clear()
        _THREAD = threading.Thread(target=_run_scheduler, name="DeferredResearchScheduler", daemon=True)
        _THREAD.start()
    # Re-publish persisted requests after process restart so status endpoints remain truthful.
    for item in _read_queue():
        _publish_queued_state(item["job"])


def stop_scheduler():
    _STOP.set()
    with _LOCK:
        thread = _THREAD
    if thread and thread.is_alive():
        thread.join(timeout=2.0)
    return {"worker_alive": bool(thread and thread.is_alive())}
