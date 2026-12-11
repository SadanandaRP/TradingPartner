"""Quota-paced startup bootstrap for FYERS 1m/5m/15m history.

Historical provider candles are retained separately from live tick-built bars.
The WebSocket receiver remains asynchronous, but every candle-state mutation is
serialized by the feed candle-build lock. Live derived bars are built strictly
1m -> 5m -> 15m by the single FIFO worker.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import date, timedelta
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from services.market_data import WATCHLIST

_logger = logging.getLogger("tradingpartner.candle_history_bootstrap")
_IST = ZoneInfo("Asia/Kolkata")
_stop = threading.Event()
_thread = None
_lock = threading.RLock()
_lifecycle_lock = threading.RLock()
_SYMBOLS = tuple(dict.fromkeys((
    *WATCHLIST.values(),
    "NSE:NIFTY50-INDEX",
    "NSE:INDIAVIX-INDEX",
)))
_state = {
    "status": "NOT_STARTED",
    "started_at": None,
    "completed_at": None,
    "last_updated_at": None,
    "total_symbols": len(_SYMBOLS),
    "completed_symbols": 0,
    "total_requests_planned": len(_SYMBOLS) * 5,
    "completed_requests": 0,
    "current_symbol": None,
    "current_timeframe": None,
    "timeframes": {
        "1m": {"completed_symbols": 0, "total_symbols": len(_SYMBOLS), "candles_loaded": 0},
        "5m": {"completed_symbols": 0, "total_symbols": len(_SYMBOLS), "candles_loaded": 0},
        "15m": {"completed_symbols": 0, "total_symbols": len(_SYMBOLS), "candles_loaded": 0},
    },
    "symbols": {},
    "last_error": None,
    "entry_authorized": False,
    "live_orders_enabled": False,
}


def _publish(**values):
    with _lock:
        _state.update(values)
        _state["last_updated_at"] = datetime.now(timezone.utc).isoformat()


def snapshot() -> dict:
    with _lock:
        result = dict(_state)
        result["timeframes"] = {key: dict(value) for key, value in _state["timeframes"].items()}
        result["symbols"] = {key: dict(value) for key, value in _state["symbols"].items()}
    result["worker_alive"] = bool(_thread and _thread.is_alive())
    result["entry_authorized"] = False
    result["live_orders_enabled"] = False
    return result


def _fetch_5m_windows(symbol: str, end_date: date, *, fetch=None) -> list[dict]:
    """Load the same bounded 5m windows used by the strategy history adapter."""
    if fetch is None:
        from services.fyers_history import fetch_history
        fetch = fetch_history
    remaining_calendar_days = 40  # 20 trading-session lookback, split under FYERS row limits
    window_end = end_date
    rows = []
    while remaining_calendar_days > 0:
        window_days = min(8, (remaining_calendar_days + 1) // 2)
        window = fetch(
            symbol, "5", window_days, end_date=window_end,
            use_cache=True, budget_wait_seconds=5.0,
        )
        if not window:
            raise RuntimeError(f"FYERS returned an empty 5m history window for {symbol}.")
        rows.extend(window)
        window_start = window_end - timedelta(days=window_days * 2)
        window_end = window_start - timedelta(days=1)
        remaining_calendar_days -= window_days * 2
    unique = {int(row["timestamp"]): row for row in rows}
    return [unique[key] for key in sorted(unique)]


def _load_timeframe(symbol: str, timeframe: str, end_date: date) -> int:
    from services.fyers_history import fetch_history
    if timeframe == "1":
        # FYERS range_from is calendar-based; the adapter stores only the latest
        # two actual session dates from this bounded four-calendar-day request.
        rows = fetch_history(
            symbol, "1", 2, end_date=end_date, use_cache=True,
            budget_wait_seconds=5.0,
        )
        from services.fyers_data_socket import history_bootstrap_snapshot
        coverage = history_bootstrap_snapshot(symbol, 1)
        if coverage.get("sessions_covered", 0) < 1:
            # Retry a wider range only when no validated session was accepted.
            # One actual session is sufficient to seed the local 1m -> 5m -> 15m
            # pipeline; requiring two sessions needlessly retries newer listings
            # and symbols with limited provider history, delaying the whole
            # sequential universe bootstrap.
            rows = fetch_history(
                symbol, "1", 3, end_date=end_date, use_cache=True,
                budget_wait_seconds=5.0,
            )
            coverage = history_bootstrap_snapshot(symbol, 1)
        loaded = coverage["completed_candles"]
        if coverage.get("sessions_covered", 0) < 1:
            raise RuntimeError(
                f"No completed 1m history session was accepted for {symbol}."
            )
        return loaded
    if timeframe == "5":
        rows = _fetch_5m_windows(symbol, end_date)
        if not rows:
            raise RuntimeError(f"No 5m history bars were returned for {symbol}.")
        return len(rows)
    if timeframe == "15":
        rows = fetch_history(
            symbol, "15", 30, end_date=end_date, use_cache=True,
            budget_wait_seconds=5.0,
        )
        if not rows:
            raise RuntimeError(f"No 15m history bars were returned for {symbol}.")
        return len(rows)
    raise ValueError(f"Unsupported bootstrap timeframe: {timeframe}")


def _run():
    from services.fyers_connection import fyers_status
    timeframes = ("1", "5", "15")
    tasks = [(symbol, timeframe) for timeframe in timeframes for symbol in _SYMBOLS]
    _publish(
        status="WAITING_FOR_FYERS",
        started_at=datetime.now(timezone.utc).isoformat(),
        total_requests_planned=len(tasks) + (2 * len(_SYMBOLS)),
    )
    completed = set()
    for symbol, timeframe in tasks:
        if _stop.is_set():
            _publish(status="STOPPED")
            return
        _publish(current_symbol=symbol, current_timeframe=f"{timeframe}m")
        attempt = 0
        while not _stop.is_set():
            if not fyers_status().get("connected"):
                _publish(status="WAITING_FOR_FYERS")
                _stop.wait(5.0)
                continue
            attempt += 1
            _publish(status="RUNNING" if not attempt or attempt == 1 else "RETRYING")
            try:
                end_date = datetime.now(_IST).date()
                count = _load_timeframe(symbol, timeframe, end_date)
                key = f"{symbol}|{timeframe}m"
                with _lock:
                    _state["symbols"].setdefault(symbol, {})[f"{timeframe}m"] = {
                        "status": "COMPLETE", "candles_loaded": count,
                        "completed_at": datetime.now(timezone.utc).isoformat(),
                        "attempts": attempt,
                    }
                    _state["completed_requests"] += 1 if timeframe != "5" else 3
                    frame = _state["timeframes"][f"{timeframe}m"]
                    frame["completed_symbols"] += 1
                    frame["candles_loaded"] += count
                    _state["completed_symbols"] = len({
                        item for item in _SYMBOLS
                        if all(_state["symbols"].get(item, {}).get(f"{tf}m", {}).get("status") == "COMPLETE"
                               for tf in timeframes)
                    })
                    _state["last_error"] = None
                    _state["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                completed.add((symbol, timeframe))
                break
            except Exception as exc:
                error = f"{type(exc).__name__}: {str(exc)[:180]}"
                with _lock:
                    _state["symbols"].setdefault(symbol, {})[f"{timeframe}m"] = {
                        "status": "RETRYING", "attempts": attempt,
                        "last_error": error,
                    }
                    _state["last_error"] = f"{symbol} {timeframe}m: {error}"
                    _state["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                _publish(status="RETRYING")
                delay = min(300.0, 30.0 * (2 ** min(attempt - 1, 4)))
                _logger.warning("FYERS %sm startup history retry for %s in %.0fs: %s",
                                timeframe, symbol, delay, error)
                _stop.wait(delay)
        if _stop.is_set():
            _publish(status="STOPPED")
            return
    if len(completed) == len(tasks):
        _publish(
            status="COMPLETE",
            current_symbol=None,
            current_timeframe=None,
            completed_at=datetime.now(timezone.utc).isoformat(),
            completed_symbols=len(_SYMBOLS),
            last_error=None,
        )


def start_candle_history_bootstrap():
    global _thread
    with _lifecycle_lock:
        if _thread and _thread.is_alive():
            return snapshot()
        _stop.clear()
        _publish(
            status="STARTING",
            started_at=datetime.now(timezone.utc).isoformat(),
            completed_at=None,
            last_error=None,
        )
        _thread = threading.Thread(
            target=_run, name="TradingPartnerCandleHistoryBootstrap", daemon=True
        )
        _thread.start()
        return snapshot()


def stop_candle_history_bootstrap():
    _stop.set()
    with _lifecycle_lock:
        thread = _thread
    if thread and thread.is_alive():
        thread.join(timeout=6.0)
    return snapshot()
