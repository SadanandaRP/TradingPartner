"""Local daemon for all open PAPER position protection; scanner owns automatic entries."""
import logging
import threading
import time

from services.paper_broker import positions
from services.market_data import MarketDataUnavailable
from services.paper_guardian import manage_strategy_positions

_stop = threading.Event()
_thread = None
_lifecycle_lock = threading.RLock()
_state_lock = threading.RLock()
_state = {
    "status": "STOPPED", "started_at": None, "last_heartbeat_at": None,
    "last_cycle_at": None, "last_cycle_started_at": None, "cycles_completed": 0, "last_error": None,
    "thread_alive": False, "live_orders_enabled": False, "last_actions": [],
}
_last_clock_warning = 0.0
_last_data_warning = 0.0
_last_unexpected_warning = 0.0
_logger = logging.getLogger("tradingpartner.guardian")


def snapshot():
    """Return safe worker diagnostics; never expose credentials or market payloads."""
    with _state_lock:
        result = dict(_state)
    result["thread_alive"] = bool(_thread and _thread.is_alive())
    if not result["thread_alive"] and result["status"] == "RUNNING":
        result["status"] = "STOPPED"
    return result


def _update(**values):
    with _state_lock:
        _state.update(values)


def entry_readiness(*, active_positions=None, max_cycle_age_seconds=12):
    """Require a live, recently successful guardian when paper positions are open."""
    state = snapshot()
    source_positions = positions() if active_positions is None else active_positions
    active = [p for p in source_positions if p.get("status", "OPEN") == "OPEN"]
    if not active:
        return {"ready": True, "required": False, "reason": None, "open_positions": 0,
                "guardian": state}
    reasons = []
    if state.get("status") != "RUNNING" or not state.get("thread_alive"):
        reasons.append("GUARDIAN_WORKER_NOT_RUNNING")
    try:
        age = time.time() - float(state.get("last_cycle_at"))
    except (TypeError, ValueError, OverflowError):
        age = None
    if age is None or age < 0 or age > max_cycle_age_seconds:
        reasons.append("GUARDIAN_CYCLE_STALE")
    if age is not None:
        from datetime import datetime
        for position in active:
            raw_opened = position.get("opened_at")
            try:
                opened_at = datetime.fromisoformat(str(raw_opened).replace("Z", "+00:00")).timestamp()
            except (TypeError, ValueError, OverflowError):
                reasons.append("GUARDIAN_POSITION_OPEN_TIME_INVALID")
                continue
            if float(state.get("last_cycle_started_at") or 0) < opened_at:
                reasons.append("GUARDIAN_HAS_NOT_OBSERVED_ALL_OPEN_POSITIONS")
                break
    if state.get("last_error"):
        reasons.append("GUARDIAN_LAST_CYCLE_FAILED")
    unsafe = {"EXIT_DATA_UNAVAILABLE", "POSITION_MANAGEMENT_ERROR", "TIME_BASED_EXIT_UNAVAILABLE"}
    if any(isinstance(a, dict) and a.get("action") in unsafe for a in (state.get("last_actions") or [])):
        reasons.append("GUARDIAN_POSITION_MANAGEMENT_INCOMPLETE")
    return {"ready": not reasons, "required": True, "reason": ",".join(reasons) or None,
            "open_positions": len(active), "last_cycle_age_seconds": age, "guardian": state}



def _build_position_quote_map(active):
    """Build exit observations only from the detached quote/depth stores."""
    from services.market_data import canonical_symbol, attach_quote_store_depth_snapshot, validate_executable_exit_quote
    from services.quote_snapshot_store import read_quotes, read_depths

    symbols = list(dict.fromkeys(canonical_symbol(p["symbol"]) for p in active))
    quote_rows = read_quotes(symbols, max_age_seconds=15)
    depth_rows = read_depths(symbols, max_age_seconds=15)
    mapping = {}
    for position in active:
        try:
            symbol = canonical_symbol(position["symbol"])
            quote = quote_rows.get(symbol)
            if not quote:
                continue
            snapshot = attach_quote_store_depth_snapshot(quote, depth_rows.get(symbol))
            check = validate_executable_exit_quote(
                snapshot, symbol=symbol, side=position["side"],
                quantity=int(position["quantity"]), require_depth=False,
                max_age_seconds=15,
            )
            if check["valid"]:
                mapping[position["symbol"]] = snapshot
        except Exception as exc:
            _logger.warning(
                "Guardian Quote Snapshot Store observation unavailable for %s (%s).",
                position.get("symbol", "UNKNOWN"), type(exc).__name__,
            )
    return mapping

def _run():
    global _last_clock_warning, _last_data_warning, _last_unexpected_warning
    _update(status="RUNNING", started_at=time.time(), last_error=None)
    while not _stop.is_set():
        cycle_started_at = time.time()
        _update(last_heartbeat_at=cycle_started_at, last_cycle_started_at=cycle_started_at)
        try:
            active = [p for p in positions() if p["status"] == "OPEN"]
            if active:
                mapping = _build_position_quote_map(active)
                actions = manage_strategy_positions(mapping)
                symbol_by_position = {str(p["position_id"]): p.get("symbol") for p in active}
                actions = [
                    {**action, "symbol": symbol_by_position.get(str(action.get("position_id")))}
                    for action in actions
                ]
                time_issues = [x for x in actions if x.get("action") == "TIME_BASED_EXIT_UNAVAILABLE"]
                if time_issues and time.monotonic() - _last_clock_warning >= 60:
                    _last_clock_warning = time.monotonic()
                    _logger.error("Guardian time-based exits unavailable for %s position(s): %s",
                        len(time_issues), ",".join(sorted({x.get("reason", "UNKNOWN") for x in time_issues})))
            with _state_lock:
                completed = _state["cycles_completed"] + 1
            _update(last_cycle_at=time.time(), cycles_completed=completed,
                    last_error=None, last_actions=actions if active else [], status="RUNNING")
        except (MarketDataUnavailable, ValueError) as exc:
            _update(last_error=type(exc).__name__, last_cycle_at=time.time(), last_actions=[])
            if time.monotonic() - _last_data_warning >= 60:
                _last_data_warning = time.monotonic()
                _logger.warning("Guardian cycle skipped: market data unavailable or invalid (%s)", type(exc).__name__)
        except Exception as exc:
            _update(last_error=type(exc).__name__, last_cycle_at=time.time())
            if time.monotonic() - _last_unexpected_warning >= 60:
                _last_unexpected_warning = time.monotonic()
                _logger.exception("Unexpected guardian worker failure")
        _stop.wait(5)
    _update(status="STOPPED", last_heartbeat_at=time.time())


def start_guardian_worker():
    global _thread
    with _lifecycle_lock:
        if _thread and _thread.is_alive():
            return snapshot()
        _stop.clear()
        _thread = threading.Thread(target=_run, name="TradingPartnerPaperGuardian", daemon=True)
        _thread.start()
        return snapshot()


def stop_guardian_worker():
    _stop.set()
    with _lifecycle_lock:
        thread = _thread
    if thread and thread.is_alive():
        thread.join(timeout=3)
    alive = bool(thread and thread.is_alive())
    _update(status="STOPPING" if alive else "STOPPED", thread_alive=alive)
    return snapshot()
