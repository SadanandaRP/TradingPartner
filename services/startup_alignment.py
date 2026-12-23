"""Align authenticated FYERS startup workers to a five-minute wall-clock boundary.

This module reports scheduler/worker lifecycle only. It does not inspect or
modify WebSocket internals, locks, ticks, or candle construction.
"""
from __future__ import annotations

import logging
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

_IST = ZoneInfo("Asia/Kolkata")
_LOCK = threading.RLock()
_STOP = threading.Event()
_APP_STARTED_AT = None
_SCHEDULED = False
_LAUNCHED = False
_SCHEDULER_THREAD = None
_LOGGER = logging.getLogger("tradingpartner.startup_alignment")
_STATE = {
    "status": "NOT_INITIALIZED",
    "app_started_at": None,
    "scheduled_at": None,
    "boundary_at": None,
    "scheduler_started_at": None,
    "scheduler_completed_at": None,
    "scheduler_error": None,
    "socket": {"status": "NOT_SCHEDULED", "started_at": None,
               "completed_at": None, "error": None, "result": None,
               "thread_alive": False},
    "history": {"status": "NOT_SCHEDULED", "started_at": None,
                "completed_at": None, "error": None, "result": None,
                "thread_alive": False},
}


def _now():
    return datetime.now(_IST).isoformat()


def _snapshot_locked():
    result = dict(_STATE)
    result["socket"] = dict(_STATE["socket"])
    result["history"] = dict(_STATE["history"])
    result["scheduler_alive"] = bool(
        _SCHEDULER_THREAD and _SCHEDULER_THREAD.is_alive()
    )
    result["scheduled"] = _SCHEDULED
    result["launched"] = _LAUNCHED
    return result


def startup_alignment_snapshot():
    """Return read-only scheduler and worker lifecycle diagnostics."""
    with _LOCK:
        return _snapshot_locked()


def _set_worker(name, **values):
    with _LOCK:
        _STATE[name].update(values)


def initialize_startup_alignment():
    global _APP_STARTED_AT, _SCHEDULED, _LAUNCHED, _SCHEDULER_THREAD
    with _LOCK:
        _STOP.clear()
        _APP_STARTED_AT = datetime.now(_IST)
        _SCHEDULED = False
        _LAUNCHED = False
        _SCHEDULER_THREAD = None
        _STATE.update({
            "status": "WAITING_FOR_AUTH",
            "app_started_at": _APP_STARTED_AT.isoformat(),
            "scheduled_at": None,
            "boundary_at": None,
            "scheduler_started_at": None,
            "scheduler_completed_at": None,
            "scheduler_error": None,
            "socket": {"status": "NOT_SCHEDULED", "started_at": None,
                       "completed_at": None, "error": None, "result": None,
                       "thread_alive": False},
            "history": {"status": "NOT_SCHEDULED", "started_at": None,
                        "completed_at": None, "error": None, "result": None,
                        "thread_alive": False},
        })
        return _snapshot_locked()


def _next_boundary(now):
    return datetime.fromtimestamp((int(now.timestamp() // 300) + 1) * 300, _IST)


def _start_worker(name, target):
    _set_worker(name, status="STARTING", started_at=_now(),
                completed_at=None, error=None, result=None, thread_alive=True)

    def run():
        try:
            result = target()
            _set_worker(name, status="START_CALL_RETURNED",
                        completed_at=_now(), result=repr(result)[:500],
                        thread_alive=False)
        except Exception as exc:
            _LOGGER.exception("Aligned startup worker failed: %s", name)
            _set_worker(name, status="START_FAILED", completed_at=_now(),
                        error=f"{type(exc).__name__}: {str(exc)[:300]}",
                        thread_alive=False)

    try:
        thread = threading.Thread(
            target=run, name=f"TradingPartnerAlignedStart-{name}", daemon=True,
        )
        thread.start()
        return thread
    except Exception as exc:
        _LOGGER.exception("Could not launch aligned startup worker: %s", name)
        _set_worker(name, status="THREAD_LAUNCH_FAILED", completed_at=_now(),
                    error=f"{type(exc).__name__}: {str(exc)[:300]}",
                    thread_alive=False)
        return None


def _start_socket_only():
    from services.fyers_data_socket import start_fyers_data_socket
    return start_fyers_data_socket()


def _start_history_only():
    from services.scanner_history_preload import start_history_preload_worker
    return start_history_preload_worker()


def _launch_at_boundary(boundary):
    global _LAUNCHED, _SCHEDULED
    if _STOP.wait(max(0.0, (boundary - datetime.now(_IST)).total_seconds())):
        return
    with _LOCK:
        _STATE["scheduler_started_at"] = _now()
        _STATE["status"] = "CHECKING_AUTH"
    try:
        from services.fyers_connection import is_fyers_authenticated
        if not is_fyers_authenticated():
            with _LOCK:
                _SCHEDULED = False
                _STATE["status"] = "AUTH_NOT_AVAILABLE_AT_BOUNDARY"
                _STATE["scheduler_completed_at"] = _now()
            _LOGGER.warning(
                "FYERS auth expired before aligned startup; waiting for re-authentication."
            )
            return
        with _LOCK:
            if _STOP.is_set() or _LAUNCHED:
                return
            _LAUNCHED = True
            _SCHEDULED = False
            _STATE["status"] = "WORKERS_LAUNCHING"
        # Each worker imports and starts independently: one failure cannot
        # prevent the other worker from being attempted.
        _start_worker("socket", _start_socket_only)
        _start_worker("history", _start_history_only)
        with _LOCK:
            _STATE["status"] = "WORKERS_LAUNCH_REQUESTED"
            _STATE["scheduler_completed_at"] = _now()
        _LOGGER.info("Launched FYERS socket and history workers at %s", boundary.isoformat())
    except Exception as exc:
        _LOGGER.exception("Authenticated aligned startup failed")
        with _LOCK:
            _SCHEDULED = False
            _STATE["status"] = "SCHEDULER_FAILED"
            _STATE["scheduler_error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
            _STATE["scheduler_completed_at"] = _now()


def schedule_authenticated_startup():
    global _SCHEDULED, _LAUNCHED, _SCHEDULER_THREAD
    with _LOCK:
        if _STOP.is_set():
            _STATE["status"] = "STOPPING"
            return _snapshot_locked()
        if _LAUNCHED:
            # Preserve existing re-auth behavior: restart only the socket.
            _start_worker("socket", _start_socket_only)
            _STATE["status"] = "SOCKET_REAUTH_RESTART_REQUESTED"
            return _snapshot_locked()
        if _SCHEDULED:
            return _snapshot_locked()
        boundary = _next_boundary(datetime.now(_IST))
        _SCHEDULED = True
        _STATE.update({
            "status": "SCHEDULED",
            "scheduled_at": _now(),
            "boundary_at": boundary.isoformat(),
            "scheduler_started_at": None,
            "scheduler_completed_at": None,
            "scheduler_error": None,
        })
        _STATE["socket"].update({
            "status": "SCHEDULED", "started_at": None, "completed_at": None,
            "error": None, "result": None, "thread_alive": False,
        })
        _STATE["history"].update({
            "status": "SCHEDULED", "started_at": None, "completed_at": None,
            "error": None, "result": None, "thread_alive": False,
        })
        _SCHEDULER_THREAD = threading.Thread(
            target=_launch_at_boundary, args=(boundary,),
            name="TradingPartnerStartupAlignment", daemon=True,
        )
        try:
            _SCHEDULER_THREAD.start()
        except Exception as exc:
            _SCHEDULED = False
            _STATE["status"] = "SCHEDULER_THREAD_LAUNCH_FAILED"
            _STATE["scheduler_error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
            _STATE["scheduler_completed_at"] = _now()
            _LOGGER.exception("Could not launch FYERS startup alignment scheduler")
        return _snapshot_locked()


def stop_startup_alignment():
    _STOP.set()
    with _LOCK:
        thread = _SCHEDULER_THREAD
    if thread and thread.is_alive() and thread is not threading.current_thread():
        thread.join(timeout=0.5)
    with _LOCK:
        if _STATE["status"] in {"SCHEDULED", "CHECKING_AUTH", "WORKERS_LAUNCHING"}:
            _STATE["status"] = "STOPPED"
        result = _snapshot_locked()
    return result
