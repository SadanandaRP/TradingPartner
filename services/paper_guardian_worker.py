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
_logger=logging.getLogger("tradingpartner.guardian")

def _run():
    global _last_scan
    while not _stop.is_set():
        try:
            active=[p for p in positions() if p["status"]=="OPEN" and p.get("strategy_managed")]
            if active:
                quotes=fetch_live_quotes([p["symbol"] for p in active])
                mapping={q["symbol"]:q for q in quotes}
                actions=manage_strategy_positions(mapping)
                for action in actions:
                    if action.get("action")=="TIME_BASED_EXIT_UNAVAILABLE":
                        _logger.error("Guardian cannot verify time-based exit for position %s: %s",
                            action.get("position_id"),action.get("reason"))
            if os.getenv("PAPER_AUTO_ENTRY_ENABLED","false").strip().lower()=="true":
                now=time.monotonic()
                if now-_last_scan>=300:
                    _last_scan=now
                    from routers.strategy import run_paper_strategy
                    from services.market_data import WATCHLIST
                    run_paper_strategy(",".join(WATCHLIST.keys()))
        except (MarketDataUnavailable,ValueError):
            # Expected data/session failures are visible at warning level without
            # logging credentials, quote payloads or other sensitive values.
            _logger.warning("Guardian cycle skipped: market data unavailable or invalid",exc_info=True)
        except Exception:
            # Fail closed and retain a traceback for diagnosis; never silently
            # discard an unexpected guardian or entry-worker failure.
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
