"""Dedicated research worker; no scanner, paper broker, or execution imports."""
import threading
from datetime import datetime, timezone

from strategy_research.engine import run_research

_LOCK = threading.RLock()
_THREAD = None
_CANCEL = threading.Event()
_STATE = {
    "status": "IDLE", "stage": "NOT_STARTED", "progress": 0,
    "detail": "No research run started.", "period": None,
    "started_at": None, "completed_at": None, "last_error": None,
    "result": None, "entry_authorized": False, "live_orders_enabled": False,
}


def snapshot():
    with _LOCK:
        return dict(_STATE)


def _progress(payload):
    with _LOCK:
        _STATE.update(payload)
        _STATE["heartbeat_at"] = datetime.now(timezone.utc).isoformat()


def _run(period):
    global _THREAD
    try:
        with _LOCK:
            _STATE.update(status="RUNNING", stage="STARTING", progress=0,
                          started_at=datetime.now(timezone.utc).isoformat(),
                          completed_at=None, last_error=None, result=None,
                          period=period, detail="Starting isolated historical research.")
        result = run_research(period, progress=_progress, cancelled=_CANCEL.is_set)
        with _LOCK:
            _STATE.update(status="COMPLETE", stage="COMPLETE", progress=100,
                          completed_at=datetime.now(timezone.utc).isoformat(),
                          detail="Research completed.", result=result)
    except Exception as exc:
        with _LOCK:
            _STATE.update(status="CANCELLED" if str(exc) == "RESEARCH_CANCELLED" else "FAILED",
                          stage="FAILED", completed_at=datetime.now(timezone.utc).isoformat(),
                          last_error=f"{type(exc).__name__}: {str(exc)[:500]}",
                          detail="Research stopped; inspect the error and data coverage.")
    finally:
        with _LOCK:
            _THREAD = None


def start(period):
    global _THREAD
    if period not in {"1M", "3M", "6M", "1Y"}:
        raise ValueError("Unsupported research period.")
    with _LOCK:
        if _THREAD is not None and _THREAD.is_alive():
            raise RuntimeError("STRATEGY_RESEARCH_ALREADY_RUNNING")
        _CANCEL.clear()
        _THREAD = threading.Thread(target=_run, args=(period,),
                                   name="StrategyResearch-Isolated", daemon=True)
        _THREAD.start()
    return snapshot()


def cancel():
    _CANCEL.set()
    return snapshot()
