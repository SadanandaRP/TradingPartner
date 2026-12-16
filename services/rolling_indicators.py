"""Asynchronous rolling-indicator snapshots derived from completed local candles.

This service has no FYERS/socket dependency. The candle builder publishes detached
completed-candle copies after its full 1m -> 5m -> 15m build and validation cycle.
Indicator calculations run on this worker, never in the tick/message path.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import queue
import threading
import time

from services.strategy_engine import adx, atr, ema, relative_volume, vwap

_QUEUE = queue.Queue(maxsize=256)
_LOCK = threading.RLock()
_STOP = threading.Event()
_THREAD = None
_HISTORY_SEEDS = {}
_STATE = {
    "status": "STOPPED",
    "worker_alive": False,
    "published": 0,
    "processed": 0,
    "dropped": 0,
    "failed_symbols": 0,
    "last_error": None,
    "last_processed_at": None,
    "symbols": {},
    "entry_authorized": False,
    "live_orders_enabled": False,
}


def _decimal_text(value):
    return str(value) if value is not None else None


def snapshot():
    with _LOCK:
        result = dict(_STATE)
        result["symbols"] = {key: dict(value) for key, value in _STATE["symbols"].items()}
        result["worker_alive"] = bool(_THREAD and _THREAD.is_alive())
        return result


def _set_symbol(symbol, **values):
    with _LOCK:
        row = dict(_STATE["symbols"].get(symbol) or {"symbol": symbol})
        row.update(values)
        _STATE["symbols"][symbol] = row


def publish_completed_candles(symbol, five_minute_rows, fifteen_minute_rows, generation):
    """Queue detached, completed canonical candle rows without waiting for the worker."""
    if _STOP.is_set():
        return False
    payload = {
        "symbol": str(symbol),
        "five": tuple(dict(row) for row in five_minute_rows
                      if row.get("complete") is True),
        "fifteen": tuple(dict(row) for row in fifteen_minute_rows
                         if row.get("complete") is True),
        "generation": int(generation),
        "published_at": time.time(),
    }
    try:
        _QUEUE.put_nowait(payload)
    except queue.Full:
        # Prefer the newest canonical snapshot. A missed intermediate update
        # is harmless because every payload contains the complete retained series.
        try:
            _QUEUE.get_nowait()
            _QUEUE.task_done()
        except queue.Empty:
            pass
        with _LOCK:
            _STATE["dropped"] += 1
        try:
            _QUEUE.put_nowait(payload)
        except queue.Full:
            return False
    with _LOCK:
        _STATE["published"] += 1
    return True


def get_indicator_snapshot(symbol):
    """Return the latest indicator snapshot for one symbol."""
    with _LOCK:
        row = _STATE["symbols"].get(str(symbol))
        return dict(row) if row else None


def _history_seed(symbol):
    """Read fully preloaded prior-session 5m candles; never dispatch REST."""
    cached = _HISTORY_SEEDS.get(symbol)
    if cached is not None:
        return cached, None
    from services.scanner_history_preload import snapshot as preload_snapshot
    preload_row = (preload_snapshot().get("symbols") or {}).get(symbol) or {}
    if preload_row.get("intraday_status") != "READY":
        return ([], []), "STARTUP_5M_HISTORY_NOT_READY"
    from core.time_utils import IST
    from services.fyers_history import read_history_candles
    from services.strategy_engine import aggregate_15m
    today = datetime.now(IST).date()
    rows = read_history_candles(
        symbol, "5", today - timedelta(days=70), today - timedelta(days=1),
    )
    rows = [row for row in rows if datetime.fromtimestamp(
        int(row["timestamp"]), IST
    ).date() < today]
    if len(rows) < 40:
        return ([], []), "INSUFFICIENT_PRELOADED_5M_HISTORY"
    seed = (rows, aggregate_15m(rows))
    _HISTORY_SEEDS[symbol] = seed
    return seed, None


def _calculate(payload):
    symbol = payload["symbol"]
    (historical_five, historical_fifteen), seed_error = _history_seed(symbol)
    live_five = sorted(payload["five"], key=lambda row: int(row["timestamp"]))
    live_fifteen = sorted(payload["fifteen"], key=lambda row: int(row["timestamp"]))
    five = historical_five + live_five
    fifteen = historical_fifteen + live_fifteen
    closes = [Decimal(str(row["close"])) for row in five]
    ema_values = ema(closes, 20)
    atr_values = atr(five, 14)
    vwap_values = vwap(five)
    rvol_values = relative_volume(five, 20)
    adx_values = adx(fifteen, 14)
    return {
        "symbol": symbol,
        "status": "READY" if (
            historical_five
            and ema_values and ema_values[-1] is not None
            and atr_values and atr_values[-1] is not None
            and vwap_values and vwap_values[-1] is not None
            and rvol_values and rvol_values[-1] is not None
            and adx_values and adx_values[-1] is not None
        ) else "WARMING",
        "generation": payload["generation"],
        "history_seed_status": "READY" if historical_five else "WAITING",
        "history_seed_error": seed_error,
        "five_minute_count": len(five),
        "fifteen_minute_count": len(fifteen),
        "latest_5m_timestamp": int(five[-1]["timestamp"]) if five else None,
        "latest_15m_timestamp": int(fifteen[-1]["timestamp"]) if fifteen else None,
        "ema20": _decimal_text(ema_values[-1] if ema_values else None),
        "atr14": _decimal_text(atr_values[-1] if atr_values else None),
        "vwap": _decimal_text(vwap_values[-1] if vwap_values else None),
        "relative_volume20": _decimal_text(rvol_values[-1] if rvol_values else None),
        "adx14": _decimal_text(adx_values[-1] if adx_values else None),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _worker():
    with _LOCK:
        _STATE.update(status="RUNNING", last_error=None)
    while not _STOP.is_set():
        try:
            payload = _QUEUE.get(timeout=0.25)
        except queue.Empty:
            continue
        try:
            result = _calculate(payload)
            symbol = payload["symbol"]
            with _LOCK:
                previous = _STATE["symbols"].get(symbol) or {}
                # Never let an older queued generation overwrite a newer one.
                if int(result["generation"]) >= int(previous.get("generation") or 0):
                    _STATE["symbols"][symbol] = result
                _STATE["processed"] += 1
                _STATE["last_processed_at"] = result["updated_at"]
        except Exception as exc:
            with _LOCK:
                _STATE["failed_symbols"] += 1
                _STATE["last_error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
            _set_symbol(payload.get("symbol", "UNKNOWN"), status="ERROR",
                        last_error=f"{type(exc).__name__}: {str(exc)[:200]}",
                        generation=payload.get("generation"))
        finally:
            _QUEUE.task_done()
    with _LOCK:
        _STATE["status"] = "STOPPED"


def start_rolling_indicator_worker():
    global _THREAD
    with _LOCK:
        if _THREAD and _THREAD.is_alive():
            return snapshot()
        _STOP.clear()
        _HISTORY_SEEDS.clear()
        _STATE.update(
            status="STARTING", published=0, processed=0, dropped=0,
            failed_symbols=0, last_error=None, last_processed_at=None, symbols={},
        )
        while True:
            try:
                _QUEUE.get_nowait()
                _QUEUE.task_done()
            except queue.Empty:
                break
        _THREAD = threading.Thread(
            target=_worker, name="TradingPartnerRollingIndicatorWorker", daemon=True,
        )
        _THREAD.start()
    return snapshot()


def stop_rolling_indicator_worker():
    _STOP.set()
    thread = _THREAD
    if thread and thread.is_alive():
        thread.join(timeout=2.0)
    with _LOCK:
        _STATE["status"] = "STOPPED" if not (thread and thread.is_alive()) else "STOPPING"
    return snapshot()
