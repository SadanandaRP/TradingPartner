"""Local daemon for all open PAPER position protection; scanner owns automatic entries."""
import logging
import threading
import time

from services.paper_broker import positions, _validate_quantity
from services.market_data import MarketDataUnavailable
from services.paper_guardian import manage_strategy_positions

_stop = threading.Event()
_risk_stop = threading.Event()
_thread = None
_risk_thread = None
_lifecycle_lock = threading.RLock()
_state_lock = threading.RLock()
_state = {
    "status": "STOPPED", "started_at": None, "last_heartbeat_at": None,
    "last_cycle_at": None, "last_cycle_started_at": None, "cycles_completed": 0, "last_error": None,
    "thread_alive": False, "live_orders_enabled": False, "last_actions": [],
    "last_cycle_position_ids": [],
    "risk_snapshot_at": None, "risk_snapshot_status": "UNKNOWN",
    "risk_snapshot_error": None, "peak_equity": None,
    "peak_drawdown_pct": None, "peak_drawdown_active": None,
    "management_status": "UNKNOWN", "management_issues": [],
}
_last_clock_warning = 0.0
_last_data_warning = 0.0
_last_unexpected_warning = 0.0
_last_risk_warning = 0.0
_logger = logging.getLogger("tradingpartner.guardian")


def snapshot():
    """Return safe worker diagnostics; never expose credentials or market payloads."""
    with _state_lock:
        result = dict(_state)
    result["thread_alive"] = bool(_thread and _thread.is_alive())
    result["risk_thread_alive"] = bool(_risk_thread and _risk_thread.is_alive())
    if not result["thread_alive"] and result["status"] == "RUNNING":
        result["status"] = "STOPPED"
    return result


def _update(**values):
    with _state_lock:
        _state.update(values)


def entry_readiness(*, active_positions=None, max_cycle_age_seconds=12):
    """Require a live guardian for every paper entry and fresh coverage of existing positions."""
    state = snapshot()
    source_positions = positions() if active_positions is None else active_positions
    active = [p for p in source_positions if p.get("status", "OPEN") == "OPEN"]
    reasons = []
    if state.get("status") != "RUNNING" or not state.get("thread_alive"):
        reasons.append("GUARDIAN_WORKER_NOT_RUNNING")

    # A live thread can still be stalled. Require a recent heartbeat even
    # before the first position is opened.
    heartbeat_age = None
    try:
        heartbeat_age = time.time() - float(state.get("last_heartbeat_at"))
    except (TypeError, ValueError, OverflowError):
        heartbeat_age = None
    if heartbeat_age is None or heartbeat_age < 0 or heartbeat_age > max_cycle_age_seconds:
        reasons.append("GUARDIAN_HEARTBEAT_STALE")

    age = None
    last_cycle_at = None
    try:
        last_cycle_at = float(state.get("last_cycle_at"))
        age = time.time() - last_cycle_at
    except (TypeError, ValueError, OverflowError):
        age = None
    if age is None or age < 0 or age > max_cycle_age_seconds:
        reasons.append("GUARDIAN_CYCLE_STALE")
    if not state.get("risk_thread_alive"):
        reasons.append("GUARDIAN_RISK_SAMPLER_NOT_RUNNING")
    risk_snapshot_age=None
    try:
        risk_snapshot_at=float(state.get("risk_snapshot_at"))
        risk_snapshot_age=time.time()-risk_snapshot_at
    except (TypeError,ValueError,OverflowError):
        risk_snapshot_at=None
    if (risk_snapshot_age is None or risk_snapshot_age<0
            or risk_snapshot_age>max_cycle_age_seconds
            or state.get("risk_snapshot_status")!="READY"):
        reasons.append("GUARDIAN_RISK_SNAPSHOT_UNAVAILABLE_OR_STALE")
    if state.get("peak_drawdown_active") is True:
        reasons.append("PAPER_PEAK_DRAWDOWN_LIMIT")
    try:
        worker_started_at = float(state.get("started_at"))
    except (TypeError, ValueError, OverflowError):
        worker_started_at = None
    if (last_cycle_at is None or worker_started_at is None
            or last_cycle_at <= worker_started_at):
        reasons.append("GUARDIAN_NO_COMPLETED_CYCLE_AFTER_WORKER_START")
    if active:
        managed_ids = {str(value) for value in (state.get("last_cycle_position_ids") or [])}
        from datetime import datetime
        for position in active:
            position_id = position.get("position_id")
            if not position_id or str(position_id) not in managed_ids:
                reasons.append("GUARDIAN_HAS_NOT_MANAGED_ALL_OPEN_POSITIONS")
                break
            raw_opened = position.get("opened_at")
            try:
                parsed_opened_at = datetime.fromisoformat(str(raw_opened).replace("Z", "+00:00"))
                if parsed_opened_at.tzinfo is None or parsed_opened_at.utcoffset() is None:
                    raise ValueError("timezone-naive opened_at")
                opened_at = parsed_opened_at.timestamp()
            except (TypeError, ValueError, OverflowError):
                reasons.append("GUARDIAN_POSITION_OPEN_TIME_INVALID")
                continue
            try:
                cycle_started_at = float(state.get("last_cycle_started_at") or 0)
            except (TypeError, ValueError, OverflowError):
                cycle_started_at = 0
            if cycle_started_at < opened_at:
                reasons.append("GUARDIAN_HAS_NOT_OBSERVED_ALL_OPEN_POSITIONS")
                break
    # Heartbeat is written before each cycle. It proves the worker is alive,
    # not that the latest management pass succeeded. A failed first cycle must
    # therefore block the first entry too.
    if state.get("last_error"):
        reasons.append("GUARDIAN_LAST_CYCLE_FAILED")
    management_status = state.get("management_status")
    if management_status == "DEGRADED":
        reasons.append("GUARDIAN_POSITION_MANAGEMENT_DEGRADED")
    elif active and management_status != "HEALTHY":
        reasons.append("GUARDIAN_POSITION_MANAGEMENT_DEGRADED")
    elif not active and management_status not in {"UNKNOWN", "HEALTHY"}:
        reasons.append("GUARDIAN_POSITION_MANAGEMENT_STATUS_INVALID")
    unsafe = {"EXIT_DATA_UNAVAILABLE", "POSITION_MANAGEMENT_ERROR", "TIME_BASED_EXIT_UNAVAILABLE",
              "GUARDIAN_CYCLE_ERROR"}
    if any(isinstance(a, dict) and a.get("action") in unsafe for a in (state.get("last_actions") or [])):
        reasons.append("GUARDIAN_POSITION_MANAGEMENT_INCOMPLETE")

    return {"ready": not reasons, "required": True, "reason": ",".join(dict.fromkeys(reasons)) or None,
            "open_positions": len(active), "last_cycle_age_seconds": age, "guardian": state}



def _build_position_quote_map(active):
    """Build exit observations only from the detached quote/depth stores."""
    from services.market_data import canonical_symbol, attach_quote_store_depth_snapshot, validate_l1_executable_exit_quote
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
            # A stale or malformed attached L2 book must not suppress a fresh
            # original L1 quote. Keep the combined snapshot for the guardian's
            # independent L2 attempt and clearly labelled L1 fallback.
            check = validate_l1_executable_exit_quote(
                quote, symbol=symbol, side=position["side"],
                quantity=_validate_quantity(position["quantity"]), max_age_seconds=15,
            )
            if check["valid"]:
                mapping[position["symbol"]] = attach_quote_store_depth_snapshot(
                    quote, depth_rows.get(symbol)
                )
        except Exception as exc:
            _logger.warning(
                "Guardian Quote Snapshot Store observation unavailable for %s (%s).",
                position.get("symbol", "UNKNOWN"), type(exc).__name__,
            )
    return mapping

def _run_risk_sampler():
    """Refresh account MTM independently so a DB wait cannot delay protective exits."""
    global _last_risk_warning
    while not _risk_stop.is_set() and not _stop.is_set():
        try:
            from services.risk import refresh_peak_equity_drawdown_state
            drawdown=refresh_peak_equity_drawdown_state()
            _update(risk_snapshot_at=time.time(),risk_snapshot_status="READY",
                    risk_snapshot_error=None,peak_equity=drawdown.get("peak_equity"),
                    peak_drawdown_pct=drawdown.get("drawdown_pct"),
                    peak_drawdown_active=drawdown.get("threshold_active"))
        except Exception as risk_exc:
            _update(risk_snapshot_at=time.time(),risk_snapshot_status="INSUFFICIENT_DATA",
                    risk_snapshot_error=type(risk_exc).__name__,
                    peak_drawdown_active=None)
            if time.monotonic()-_last_risk_warning>=60:
                _last_risk_warning=time.monotonic()
                _logger.warning("Guardian MTM drawdown sample unavailable (%s).",
                                type(risk_exc).__name__)
        _risk_stop.wait(5)


def _run():
    global _last_clock_warning, _last_data_warning, _last_unexpected_warning
    _update(status="RUNNING", last_error=None)
    while not _stop.is_set():
        cycle_started_at = time.time()
        _update(last_heartbeat_at=cycle_started_at, last_cycle_started_at=cycle_started_at)
        try:
            active = [p for p in positions() if p["status"] == "OPEN"]
            actions = []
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
            unsafe = {"EXIT_DATA_UNAVAILABLE", "POSITION_MANAGEMENT_ERROR", "TIME_BASED_EXIT_UNAVAILABLE"}
            issues = [a for a in actions if isinstance(a, dict) and a.get("action") in unsafe]
            managed_position_ids = [str(p["position_id"]) for p in active if p.get("position_id")]
            _update(last_cycle_at=time.time(), cycles_completed=completed,
                    last_cycle_position_ids=managed_position_ids,
                    last_error=None, last_actions=actions,
                    management_status="DEGRADED" if issues else "HEALTHY",
                    management_issues=issues, status="RUNNING")
        except (MarketDataUnavailable, ValueError) as exc:
            _update(last_error=type(exc).__name__, last_cycle_at=time.time(),
                    last_actions=[{"action": "GUARDIAN_CYCLE_ERROR", "reason": type(exc).__name__}],
                    management_status="DEGRADED",
                    management_issues=[{"action": "GUARDIAN_CYCLE_ERROR", "reason": type(exc).__name__}])
            if time.monotonic() - _last_data_warning >= 60:
                _last_data_warning = time.monotonic()
                _logger.warning("Guardian cycle skipped: market data unavailable or invalid (%s)", type(exc).__name__)
        except Exception as exc:
            issue = {"action": "GUARDIAN_CYCLE_ERROR", "reason": type(exc).__name__}
            _update(last_error=type(exc).__name__, last_cycle_at=time.time(),
                    management_status="DEGRADED", management_issues=[issue],
                    last_actions=[issue])
            if time.monotonic() - _last_unexpected_warning >= 60:
                _last_unexpected_warning = time.monotonic()
                _logger.exception("Unexpected guardian worker failure")
        _stop.wait(5)
    _update(status="STOPPED", last_heartbeat_at=time.time())


def start_guardian_worker():
    global _thread, _risk_thread
    with _lifecycle_lock:
        if _thread and _thread.is_alive():
            if not (_risk_thread and _risk_thread.is_alive()):
                _risk_stop.clear()
                _update(risk_snapshot_at=None,risk_snapshot_status="UNKNOWN",
                        risk_snapshot_error=None,peak_equity=None,
                        peak_drawdown_pct=None,peak_drawdown_active=None)
                _risk_thread=threading.Thread(
                    target=_run_risk_sampler,
                    name="TradingPartnerPaperGuardianRiskSampler",daemon=True,
                )
                _risk_thread.start()
            return snapshot()
        _stop.clear()
        _risk_stop.clear()
        # Invalidate the previous worker's successful cycle and risk sample
        # synchronously before exposing the new thread as a live guardian.
        _update(
            status="STARTING", started_at=time.time(),
            last_heartbeat_at=None, last_cycle_at=None,
            last_cycle_started_at=None, cycles_completed=0,
            last_error=None, last_actions=[], last_cycle_position_ids=[],
            management_status="UNKNOWN", management_issues=[],
            risk_snapshot_at=None, risk_snapshot_status="UNKNOWN",
            risk_snapshot_error=None, peak_equity=None,
            peak_drawdown_pct=None, peak_drawdown_active=None,
        )
        if not (_risk_thread and _risk_thread.is_alive()):
            _risk_thread=threading.Thread(
                target=_run_risk_sampler,
                name="TradingPartnerPaperGuardianRiskSampler",daemon=True,
            )
            _risk_thread.start()
        _thread = threading.Thread(target=_run, name="TradingPartnerPaperGuardian", daemon=True)
        _thread.start()
        return snapshot()


def stop_guardian_worker():
    _stop.set()
    _risk_stop.set()
    with _lifecycle_lock:
        thread = _thread
        risk_thread = _risk_thread
    if thread and thread.is_alive():
        thread.join(timeout=3)
    if risk_thread and risk_thread.is_alive():
        risk_thread.join(timeout=3)
    alive = bool(thread and thread.is_alive())
    risk_alive = bool(risk_thread and risk_thread.is_alive())
    _update(status="STOPPING" if alive or risk_alive else "STOPPED",
            thread_alive=alive,risk_thread_alive=risk_alive)
    return snapshot()
