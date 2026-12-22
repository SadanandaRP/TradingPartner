"""Local daemon for strategy-managed PAPER position protection; scanner owns automatic entries."""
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
    "last_cycle_at": None, "cycles_completed": 0, "last_error": None,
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


def _build_position_quote_map(active):
    """Use fresh socket L2/quotes for monitoring; REST depth is exit-only fallback."""
    from services.market_data import canonical_symbol, display_symbol, fetch_live_quotes, fetch_live_depth, attach_market_depth
    from services.fyers_data_socket import quote_snapshot, depth_snapshot

    mapping = {}
    fallback = []
    for position in active:
        try:
            original = position["symbol"]
            symbol = canonical_symbol(original)
            depth = depth_snapshot(symbol, max_age_seconds=15)
            quote = quote_snapshot(symbol)
    
            if depth and depth.get("valid"):
                bids = depth.get("bids") or []
                asks = depth.get("asks") or []
                mapping[original] = {
                    "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                    "source": "FYERS", "quote_source": "FYERS_DATA_SOCKET",
                    "bid": depth.get("bid"), "ask": depth.get("ask"),
                    "ltp": (quote or {}).get("ltp") or depth.get("ltp"),
                    "volume": (quote or {}).get("volume") or depth.get("volume") or 0,
                    "response_received_at": depth.get("received_at"),
                    "received_at": depth.get("received_at"),
                    "depth_snapshot_received_at": depth.get("received_at"),
                    "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
                    "bid_top_qty": depth.get("bid_size"), "ask_top_qty": depth.get("ask_size"),
                    "bid_depth_qty": sum(int(row.get("size") or 0) for row in bids),
                    "ask_depth_qty": sum(int(row.get("size") or 0) for row in asks),
                    "bid_levels": bids, "ask_levels": asks,
                }
                continue
    
            if quote:
                candidate = {
                    "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                    "source": "FYERS_DATA_SOCKET",
                    "bid": quote.get("bid"), "ask": quote.get("ask"),
                    "ltp": quote.get("ltp"), "volume": quote.get("volume"),
                    "timestamp": quote.get("last_trade_timestamp"),
                    "last_trade_timestamp": quote.get("last_trade_timestamp"),
                    "response_received_at": quote.get("received_at"),
                    "received_at": quote.get("received_at"),
                    "quote_valid": True,
                }
                from services.market_data import validate_executable_exit_quote
                check = validate_executable_exit_quote(
                    candidate, symbol=original, side=position["side"],
                    quantity=int(position["quantity"]), require_depth=False,
                    max_age_seconds=15,
                )
                if check["valid"]:
                    mapping[original] = candidate
                    continue
            # An incomplete/invalid socket L1 quote is not sufficient to monitor
            # a position. Try the read-only REST quote + depth path instead.
            fallback.append(position)
    
        except Exception as exc:
            _logger.warning(
                "Guardian socket quote lookup unavailable for %s (%s).",
                position.get("symbol", "UNKNOWN"), type(exc).__name__,
            )
            fallback.append(position)
            continue
    if fallback:
        try:
            rows = fetch_live_quotes([p["symbol"] for p in fallback])
        except Exception as exc:
            _logger.warning(
                "Guardian batched quote fallback failed; retaining valid socket quotes (%s).",
                type(exc).__name__,
            )
            rows = []
        by_symbol = {row.get("fyers_symbol"): row for row in rows}
        for position in fallback:
            try:
                symbol = canonical_symbol(position["symbol"])
                quote = by_symbol.get(symbol)
                if not quote:
                    continue
                depth = fetch_live_depth(symbol)
                if not depth:
                    continue
                mapping[position["symbol"]] = attach_market_depth(quote, depth)
            except Exception as exc:
                _logger.warning(
                    "Guardian quote/depth fallback unavailable for %s (%s).",
                    position.get("symbol", "UNKNOWN"), type(exc).__name__,
                )
                continue
    return mapping

def _run():
    global _last_clock_warning, _last_data_warning, _last_unexpected_warning
    _update(status="RUNNING", started_at=time.time(), last_error=None)
    while not _stop.is_set():
        _update(last_heartbeat_at=time.time())
        try:
            active = [p for p in positions() if p["status"] == "OPEN" and p.get("strategy_managed")]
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
