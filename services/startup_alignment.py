"""Align authenticated FYERS startup workers to a five-minute wall-clock boundary.

This module owns startup dispatch coordination and diagnostics only. It does
not modify the WebSocket implementation, socket/candle locks, ticks or bars.
"""
from __future__ import annotations

import logging
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

_IST = ZoneInfo("Asia/Kolkata")
_LOCK = threading.RLock()
# Serializes worker invocation against shutdown. This is a scheduler-owned lock;
# it is never passed into or acquired by the socket/candle pipeline.
_DISPATCH_LOCK = threading.Lock()
_STOP = threading.Event()
_SCHEDULED = False
_SCHEDULER_THREAD = None
_LOGGER = logging.getLogger("tradingpartner.startup_alignment")

_WORKER_DEFAULT = {
    "status": "NOT_SCHEDULED",
    "start_invocation_started_at": None,
    "start_invocation_completed_at": None,
    "start_invocation_error": None,
    "start_result_status": None,
    "start_result": None,
    "dispatch_thread_alive": False,
}
_STATE = {
    "status": "NOT_INITIALIZED",
    "app_started_at": None,
    "scheduled_at": None,
    "boundary_at": None,
    "scheduler_started_at": None,
    "scheduler_completed_at": None,
    "scheduler_error": None,
    "shutdown_started_at": None,
    "socket": dict(_WORKER_DEFAULT),
    "history": dict(_WORKER_DEFAULT),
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
    result["shutdown_requested"] = _STOP.is_set()
    result["launched"] = any(
        _STATE[name]["start_invocation_started_at"] is not None
        for name in ("socket", "history")
    )
    return result


def startup_alignment_snapshot():
    """Return scheduler state plus the independent history worker's live status."""
    with _LOCK:
        result = _snapshot_locked()
    try:
        from services.scanner_history_preload import snapshot as history_snapshot
        history = history_snapshot()
        result["history_worker"] = {
            key: history.get(key)
            for key in (
                "status", "started_at", "completed_at", "worker_alive",
                "worker_start_error", "duration_seconds",
                "expected_equities", "completed_equities", "failed_equities",
            )
        }
    except Exception as exc:
        result["history_worker"] = {
            "status": "DIAGNOSTICS_UNAVAILABLE",
            "error": type(exc).__name__,
        }
    return result


def _set_worker(name, **values):
    with _LOCK:
        _STATE[name].update(values)


def initialize_startup_alignment():
    global _SCHEDULED, _SCHEDULER_THREAD
    # Reset is only called during application startup, before authenticated
    # startup dispatch is enabled for this process.
    with _DISPATCH_LOCK:
        _STOP.clear()
        with _LOCK:
            _SCHEDULED = False
            _SCHEDULER_THREAD = None
            _STATE.update({
                "status": "WAITING_FOR_AUTH",
                "app_started_at": _now(),
                "scheduled_at": None,
                "boundary_at": None,
                "scheduler_started_at": None,
                "scheduler_completed_at": None,
                "scheduler_error": None,
                "shutdown_started_at": None,
                "socket": dict(_WORKER_DEFAULT),
                "history": dict(_WORKER_DEFAULT),
            })
            return _snapshot_locked()


def _next_boundary(now):
    return datetime.fromtimestamp((int(now.timestamp() // 300) + 1) * 300, _IST)


def _already_started(name):
    # A re-authentication always requests a socket start at the next aligned
    # boundary. The socket module's existing lifecycle guard prevents duplicate
    # SDK workers. This scheduler deliberately does not read socket locks/state.
    if name == "socket":
        return False
    try:
        from services.scanner_history_preload import snapshot as history_snapshot
        history_status = str(history_snapshot().get("status") or "").upper()
        if history_status in {
            "FAILED", "THREAD_LAUNCH_FAILED", "WAITING_FOR_AUTH",
            "NOT_STARTED", "STOPPED",
        }:
            return False
        if history_status in {"STARTING", "RUNNING", "COMPLETE", "PARTIAL"}:
            return True
    except Exception:
        pass
    with _LOCK:
        status = _STATE[name]["status"]
        return status in {
            "STARTING", "DISPATCH_QUEUED", "START_CALL_RETURNED", "STARTED",
            "RUNNING", "COMPLETE", "PARTIAL",
        }


def record_startup_schedule_error(exc):
    """Record an OAuth callback's scheduler invocation failure separately."""
    with _LOCK:
        _STATE["status"] = "SCHEDULING_FAILED"
        _STATE["scheduler_error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
        _STATE["scheduler_completed_at"] = _now()


def _invoke_worker(name, target):
    """Run one start invocation only if shutdown has not closed dispatch."""
    with _DISPATCH_LOCK:
        if _STOP.is_set():
            _set_worker(name, status="CANCELLED_BY_SHUTDOWN",
                        dispatch_thread_alive=False)
            return
        _set_worker(
            name, status="STARTING",
            start_invocation_started_at=_now(),
            start_invocation_completed_at=None,
            start_invocation_error=None,
            start_result_status=None, start_result=None,
            dispatch_thread_alive=True,
        )
        try:
            result = target()
            result_status = result.get("status") if isinstance(result, dict) else None
            # A socket start function returns a snapshot even when it caught an
            # initialization exception. Preserve that state rather than treating
            # every normal Python return as a successful connection.
            failed = isinstance(result, dict) and str(result_status or "").upper() in {
                "ERROR", "FAILED", "THREAD_LAUNCH_FAILED",
                "WAITING_FOR_AUTH", "STOPPED", "DISCONNECTED",
            }
            result_summary = None
            if isinstance(result, dict):
                result_summary = {
                    key: result.get(key)
                    for key in (
                        "status", "connected", "worker_alive",
                        "worker_start_error", "started_at", "completed_at",
                    )
                    if key in result
                }
            _set_worker(
                name,
                status="START_RESULT_ERROR" if failed else "START_CALL_RETURNED",
                start_invocation_completed_at=_now(),
                start_result_status=result_status,
                start_result=result_summary,
                dispatch_thread_alive=False,
            )
        except Exception as exc:
            _LOGGER.exception("Aligned startup worker failed: %s", name)
            _set_worker(
                name, status="START_FAILED",
                start_invocation_completed_at=_now(),
                start_invocation_error=f"{type(exc).__name__}: {str(exc)[:300]}",
                dispatch_thread_alive=False,
            )


def _start_worker(name, target):
    # The dispatch lock is acquired inside the worker immediately before the
    # actual start call. Shutdown can cancel a thread that has not begun yet.
    with _DISPATCH_LOCK:
        if _STOP.is_set():
            _set_worker(name, status="CANCELLED_BY_SHUTDOWN",
                        dispatch_thread_alive=False)
            return False
        _set_worker(name, status="DISPATCH_QUEUED", dispatch_thread_alive=True)
        try:
            thread = threading.Thread(
                target=_invoke_worker, args=(name, target),
                name=f"TradingPartnerAlignedStart-{name}", daemon=True,
            )
            thread.start()
            return True
        except Exception as exc:
            _LOGGER.exception("Could not launch aligned startup worker: %s", name)
            _set_worker(
                name, status="THREAD_LAUNCH_FAILED",
                start_invocation_completed_at=_now(),
                start_invocation_error=f"{type(exc).__name__}: {str(exc)[:300]}",
                dispatch_thread_alive=False,
            )
            return False


def _start_socket_only():
    from services.fyers_data_socket import start_fyers_data_socket
    return start_fyers_data_socket()


def _start_history_only():
    from services.scanner_history_preload import start_history_preload_worker
    return start_history_preload_worker()


def _launch_at_boundary(boundary, workers):
    global _SCHEDULED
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
            _LOGGER.warning("FYERS auth unavailable at aligned startup boundary.")
            return

        launched = []
        for name, target in workers:
            if _STOP.is_set():
                _set_worker(name, status="CANCELLED_BY_SHUTDOWN",
                            dispatch_thread_alive=False)
                continue
            launched.append(_start_worker(name, target))

        with _LOCK:
            _SCHEDULED = False
            _STATE["status"] = (
                "WORKERS_LAUNCH_REQUESTED" if any(launched)
                else "WORKERS_NOT_LAUNCHED"
            )
            _STATE["scheduler_completed_at"] = _now()
        _LOGGER.info("FYERS aligned startup dispatch completed at boundary %s", boundary.isoformat())
    except Exception as exc:
        _LOGGER.exception("Authenticated aligned startup failed")
        with _LOCK:
            _SCHEDULED = False
            _STATE["status"] = "SCHEDULER_FAILED"
            _STATE["scheduler_error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
            _STATE["scheduler_completed_at"] = _now()


def schedule_authenticated_startup():
    """Schedule only missing/failed workers at the next 5-minute boundary."""
    global _SCHEDULED, _SCHEDULER_THREAD
    with _LOCK:
        if _STOP.is_set():
            _STATE["status"] = "STOPPING"
            return _snapshot_locked()
        if _SCHEDULED:
            return _snapshot_locked()

        workers = []
        if not _already_started("socket"):
            workers.append(("socket", _start_socket_only))
        if not _already_started("history"):
            workers.append(("history", _start_history_only))

        if not workers:
            _STATE["status"] = "WORKERS_ALREADY_DISPATCHED"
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
        _SCHEDULER_THREAD = threading.Thread(
            target=_launch_at_boundary, args=(boundary, tuple(workers)),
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
    """Close the dispatch gate before the application stops other workers."""
    global _SCHEDULED
    # Wait for a currently executing start invocation to finish. Once this
    # returns, no queued scheduler wrapper can call a start function.
    with _DISPATCH_LOCK:
        _STOP.set()
        with _LOCK:
            _SCHEDULED = False
            _STATE["shutdown_started_at"] = _now()
            if _STATE["status"] in {
                "SCHEDULED", "CHECKING_AUTH", "WORKERS_LAUNCHING",
                "WORKERS_LAUNCH_REQUESTED",
            }:
                _STATE["status"] = "STOPPED"
    with _LOCK:
        thread = _SCHEDULER_THREAD
    if thread and thread.is_alive() and thread is not threading.current_thread():
        thread.join(timeout=0.5)
    with _LOCK:
        return _snapshot_locked()
