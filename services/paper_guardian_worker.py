"""Local daemon for strategy-managed PAPER position protection and opt-in paper entries."""
import os
import threading
import time
import logging
from services.paper_broker import positions
from services.market_data import fetch_live_quotes,MarketDataUnavailable
from services.paper_guardian import manage_strategy_positions

_stop=threading.Event()
_thread=None
_last_scan=0.0
_last_clock_warning=0.0
_last_data_warning=0.0
_last_unexpected_warning=0.0
_logger=logging.getLogger("tradingpartner.guardian")

def _build_position_quote_map(active):
    """Use the read-only FYERS socket for routine monitoring; REST/depth is fallback only."""
    from services.market_data import (
        canonical_symbol, display_symbol, validate_quote, fetch_live_quotes,
        fetch_live_depth, attach_market_depth,
    )
    from services.fyers_data_socket import quote_snapshot
    mapping = {}
    fallback = []
    for position in active:
        original = position["symbol"]
        symbol = canonical_symbol(original)
        item = quote_snapshot(symbol)
        if item:
            check = validate_quote(
                bid=item.get("bid"), ask=item.get("ask"), ltp=item.get("ltp"),
                volume=item.get("volume"), timestamp=item.get("last_trade_timestamp"),
                received_at=item.get("received_at"), max_age_seconds=15,
            )
            if check.get("quote_valid"):
                mapping[original] = {
                    "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                    "bid": item.get("bid"), "ask": item.get("ask"), "ltp": item.get("ltp"),
                    "volume": item.get("volume"), "timestamp": item.get("last_trade_timestamp"),
                    "last_trade_timestamp": item.get("last_trade_timestamp"),
                    "response_received_at": item.get("received_at"),
                    "received_at": item.get("received_at"),
                    "source": "FYERS_DATA_SOCKET", "quote_valid": True,
                    "quote_fresh": check.get("quote_fresh"),
                }
                continue
        fallback.append(position)
    if fallback:
        rows = fetch_live_quotes([p["symbol"] for p in fallback])
        by_symbol = {row.get("fyers_symbol"): row for row in rows}
        for position in fallback:
            symbol = canonical_symbol(position["symbol"])
            quote = by_symbol.get(symbol)
            if not quote:
                continue
            depth = fetch_live_depth(symbol)
            mapping[position["symbol"]] = attach_market_depth(quote, depth)
    return mapping

def _run():
    global _last_scan,_last_clock_warning,_last_data_warning,_last_unexpected_warning
    while not _stop.is_set():
        try:
            active=[p for p in positions() if p["status"]=="OPEN" and p.get("strategy_managed")]
            if active:
                mapping=_build_position_quote_map(active)
                actions=manage_strategy_positions(mapping)
                time_issues=[x for x in actions if x.get("action")=="TIME_BASED_EXIT_UNAVAILABLE"]
                if time_issues and time.monotonic()-_last_clock_warning>=60:
                    _last_clock_warning=time.monotonic()
                    _logger.error("Guardian time-based exits unavailable for %s position(s): %s",
                        len(time_issues),",".join(sorted({x.get("reason","UNKNOWN") for x in time_issues})))
            # Automatic paper entries are deliberately disabled. Paper positions
            # can only be opened through the explicit manual paper-trade workflow.
        except (MarketDataUnavailable,ValueError):
            # Expected data/session failures are visible but rate-limited.
            if time.monotonic()-_last_data_warning>=60:
                _last_data_warning=time.monotonic()
                _logger.warning("Guardian cycle skipped: market data unavailable or invalid")
        except Exception:
            # Retain tracebacks without flooding logs during a persistent fault.
            if time.monotonic()-_last_unexpected_warning>=60:
                _last_unexpected_warning=time.monotonic()
                _logger.exception("Unexpected guardian worker failure")
        _stop.wait(5)

def start_guardian_worker():
    global _thread
    if _thread and _thread.is_alive():return
    _stop.clear()
    _thread=threading.Thread(target=_run,name="TradingPartnerPaperGuardian",daemon=True)
    _thread.start()

def stop_guardian_worker():
    _stop.set()
    if _thread and _thread.is_alive():_thread.join(timeout=2)
