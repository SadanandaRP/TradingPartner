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

def _run():
    global _last_scan,_last_clock_warning,_last_data_warning,_last_unexpected_warning
    while not _stop.is_set():
        try:
            active=[p for p in positions() if p["status"]=="OPEN" and p.get("strategy_managed")]
            if active:
                quotes=fetch_live_quotes([p["symbol"] for p in active])
                mapping={q["symbol"]:q for q in quotes}
                actions=manage_strategy_positions(mapping)
                time_issues=[x for x in actions if x.get("action")=="TIME_BASED_EXIT_UNAVAILABLE"]
                if time_issues and time.monotonic()-_last_clock_warning>=60:
                    _last_clock_warning=time.monotonic()
                    _logger.error("Guardian time-based exits unavailable for %s position(s): %s",
                        len(time_issues),",".join(sorted({x.get("reason","UNKNOWN") for x in time_issues})))
            if os.getenv("PAPER_AUTO_ENTRY_ENABLED","false").strip().lower()=="true":
                now=time.monotonic()
                if now-_last_scan>=300:
                    _last_scan=now
                    from routers.strategy import run_paper_strategy
                    from services.market_data import WATCHLIST
                    run_paper_strategy(",".join(WATCHLIST.keys()))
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
