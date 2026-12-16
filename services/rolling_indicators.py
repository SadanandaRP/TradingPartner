"""Asynchronous rolling-indicator snapshots derived from completed local candles.

This service has no FYERS/socket dependency. The candle builder publishes detached
completed-candle copies after its full 1m -> 5m -> 15m build and validation cycle.
Indicator calculations run on this worker, never in the tick/message path.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import queue
import threading
import time

from services.strategy_engine import adx, atr, ema, relative_volume, true_ranges, vwap
from core.time_utils import epoch_ist_date

_QUEUE = queue.Queue(maxsize=256)
_LOCK = threading.RLock()
_STOP = threading.Event()
_THREAD = None
_HISTORY_SEEDS = {}
_ROLLING_STATES = {}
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


def publish_completed_candles(symbol, five_minute_rows, fifteen_minute_rows, generation, feed_generation=0):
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
        "feed_generation": int(feed_generation),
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
    from core.time_utils import IST
    today = datetime.now(IST).date()
    cached = _HISTORY_SEEDS.get(symbol)
    if cached is not None and cached[0] == today:
        return cached[1], None
    from services.scanner_history_preload import snapshot as preload_snapshot
    preload_row = (preload_snapshot().get("symbols") or {}).get(symbol) or {}
    if preload_row.get("intraday_status") != "READY":
        return ([], []), "STARTUP_5M_HISTORY_NOT_READY"
    from services.fyers_history import read_history_candles
    from services.strategy_engine import aggregate_15m
    rows = read_history_candles(
        symbol, "5", today - timedelta(days=70), today - timedelta(days=1),
    )
    rows = [row for row in rows if datetime.fromtimestamp(
        int(row["timestamp"]), IST
    ).date() < today]
    if len(rows) < 40:
        return ([], []), "INSUFFICIENT_PRELOADED_5M_HISTORY"
    seed = (rows, aggregate_15m(rows))
    _HISTORY_SEEDS[symbol] = (today, seed)
    return seed, None


class _RollingState:
    """Stateful EMA/ATR/VWAP/RVOL/ADX updates seeded from completed history."""

    def __init__(self, five_history, fifteen_history):
        self.five_count = len(five_history)
        self.fifteen_count = len(fifteen_history)
        closes = [Decimal(str(row["close"])) for row in five_history]
        ema_values = ema(closes, 20)
        atr_values = atr(five_history, 14)
        self.ema20 = ema_values[-1] if ema_values else None
        self.atr14 = atr_values[-1] if atr_values else None
        self.alpha = Decimal(2) / Decimal(21)
        self.previous_volumes = deque(
            [Decimal(str(row["volume"])) for row in five_history[-20:]], maxlen=20,
        )
        self.session_day = epoch_ist_date(five_history[-1]["timestamp"]) if five_history else None
        self.session_pv = Decimal(0)
        self.session_volume = Decimal(0)
        for row in five_history:
            if epoch_ist_date(row["timestamp"]) == self.session_day:
                volume = Decimal(str(row["volume"]))
                typical = (
                    Decimal(str(row["high"])) + Decimal(str(row["low"]))
                    + Decimal(str(row["close"]))
                ) / Decimal(3)
                self.session_pv += typical * volume
                self.session_volume += volume
        self.vwap = (
            self.session_pv / self.session_volume if self.session_volume else None
        )
        self.relative_volume20 = None
        if len(five_history) > 20:
            self.relative_volume20 = relative_volume(five_history, 20)[-1]
        self.last_five = dict(five_history[-1]) if five_history else None

        self.plus_dm = deque(maxlen=14)
        self.minus_dm = deque(maxlen=14)
        self.true_range = deque(maxlen=14)
        self.adx14 = adx(fifteen_history, 14)[-1] if fifteen_history else None
        self.dx_seed = []
        if len(fifteen_history) > 1:
            tr_values = true_ranges(fifteen_history)
            plus_values = []
            minus_values = []
            for index in range(1, len(fifteen_history)):
                up = Decimal(str(fifteen_history[index]["high"])) - Decimal(str(fifteen_history[index-1]["high"]))
                down = Decimal(str(fifteen_history[index-1]["low"])) - Decimal(str(fifteen_history[index]["low"]))
                plus_values.append(max(up, Decimal(0)) if up > down and up > 0 else Decimal(0))
                minus_values.append(max(down, Decimal(0)) if down > up and down > 0 else Decimal(0))
            self.plus_dm.extend(plus_values[-14:])
            self.minus_dm.extend(minus_values[-14:])
            self.true_range.extend(tr_values[1:][-14:])
            if self.adx14 is None:
                for index in range(13, len(plus_values)):
                    start = index - 13
                    tr_sum = sum(tr_values[start+1:index+2], Decimal(0))
                    plus_sum = sum(plus_values[start:index+1], Decimal(0))
                    minus_sum = sum(minus_values[start:index+1], Decimal(0))
                    dx = (
                        Decimal(0) if tr_sum == 0 or plus_sum + minus_sum == 0
                        else abs(plus_sum-minus_sum)/(plus_sum+minus_sum)*Decimal(100)
                    )
                    self.dx_seed.append(dx)
                if len(self.dx_seed) >= 14:
                    self.adx14 = sum(self.dx_seed[:14], Decimal(0))/Decimal(14)
                    self.dx_seed.clear()
        self.last_fifteen = dict(fifteen_history[-1]) if fifteen_history else None

    def append_five(self, row):
        stamp = int(row["timestamp"])
        if self.last_five and stamp <= int(self.last_five["timestamp"]):
            return
        close = Decimal(str(row["close"]))
        high = Decimal(str(row["high"]))
        low = Decimal(str(row["low"]))
        volume = Decimal(str(row["volume"]))
        previous_close = Decimal(str(self.last_five["close"])) if self.last_five else close
        tr = max(high-low, abs(high-previous_close), abs(low-previous_close))
        if self.ema20 is not None:
            self.ema20 = close*self.alpha + self.ema20*(Decimal(1)-self.alpha)
        if self.atr14 is not None:
            self.atr14 = (self.atr14*Decimal(13)+tr)/Decimal(14)
        day = epoch_ist_date(stamp)
        if self.session_day is not None and day != self.session_day:
            self.session_pv = Decimal(0)
            self.session_volume = Decimal(0)
        self.session_day = day
        typical = (high+low+close)/Decimal(3)
        self.session_pv += typical*volume
        self.session_volume += volume
        self.vwap = self.session_pv/self.session_volume if self.session_volume else None
        average_volume = (
            sum(self.previous_volumes, Decimal(0))/Decimal(20)
            if len(self.previous_volumes) == 20 else Decimal(0)
        )
        self.relative_volume20 = volume/average_volume if average_volume else None
        self.previous_volumes.append(volume)
        self.last_five = dict(row)
        self.five_count += 1

    def append_fifteen(self, row):
        stamp = int(row["timestamp"])
        if self.last_fifteen and stamp <= int(self.last_fifteen["timestamp"]):
            return
        high = Decimal(str(row["high"]))
        low = Decimal(str(row["low"]))
        close = Decimal(str(row["close"]))
        previous_high = Decimal(str(self.last_fifteen["high"])) if self.last_fifteen else high
        previous_low = Decimal(str(self.last_fifteen["low"])) if self.last_fifteen else low
        previous_close = Decimal(str(self.last_fifteen["close"])) if self.last_fifteen else close
        up = high-previous_high
        down = previous_low-low
        plus = max(up, Decimal(0)) if up > down and up > 0 else Decimal(0)
        minus = max(down, Decimal(0)) if down > up and down > 0 else Decimal(0)
        tr = max(high-low, abs(high-previous_close), abs(low-previous_close))
        self.plus_dm.append(plus)
        self.minus_dm.append(minus)
        self.true_range.append(tr)
        if len(self.plus_dm) == 14:
            tr_sum = sum(self.true_range, Decimal(0))
            plus_sum = sum(self.plus_dm, Decimal(0))
            minus_sum = sum(self.minus_dm, Decimal(0))
            dx = (
                Decimal(0) if tr_sum == 0 or plus_sum+minus_sum == 0
                else abs(plus_sum-minus_sum)/(plus_sum+minus_sum)*Decimal(100)
            )
            if self.adx14 is None:
                self.dx_seed.append(dx)
                if len(self.dx_seed) >= 14:
                    self.adx14 = sum(self.dx_seed[-14:], Decimal(0))/Decimal(14)
                    self.dx_seed.clear()
            else:
                self.adx14 = (self.adx14*Decimal(13)+dx)/Decimal(14)
        self.last_fifteen = dict(row)
        self.fifteen_count += 1


def _calculate(payload):
    symbol = payload["symbol"]
    (historical_five, historical_fifteen), seed_error = _history_seed(symbol)
    if not historical_five or len(historical_fifteen) < 29:
        return {
            "symbol": symbol, "status": "WARMING",
            "generation": payload["generation"],
            "history_seed_status": "WAITING" if not historical_five else "INSUFFICIENT",
            "history_seed_error": seed_error or "INSUFFICIENT_PRELOADED_15M_HISTORY",
            "five_minute_count": len(historical_five) + len(payload["five"]),
            "fifteen_minute_count": len(historical_fifteen) + len(payload["fifteen"]),
            "latest_5m_timestamp": None, "latest_15m_timestamp": None,
            "ema20": None, "atr14": None, "vwap": None,
            "relative_volume20": None, "adx14": None,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "entry_authorized": False, "live_orders_enabled": False,
        }
    state = _ROLLING_STATES.get(symbol)
    live_five = sorted(payload["five"], key=lambda row: int(row["timestamp"]))
    live_fifteen = sorted(payload["fifteen"], key=lambda row: int(row["timestamp"]))
    incoming_feed_generation = int(payload.get("feed_generation") or 0)
    cached_seed = _HISTORY_SEEDS.get(symbol)
    history_seed_date = cached_seed[0] if cached_seed is not None else None
    rebuild = (
        state is None
        or int(getattr(state, "feed_generation", -1)) != incoming_feed_generation
        or getattr(state, "history_seed_date", None) != history_seed_date
    )
    if state is not None and not rebuild:
        if live_five and state.last_five:
            latest_live = int(live_five[-1]["timestamp"])
            same_stamp = next((row for row in live_five
                               if int(row["timestamp"]) == int(state.last_five["timestamp"])), None)
            rebuild = latest_live < int(state.last_five["timestamp"]) or (
                same_stamp is not None and same_stamp != state.last_five
            )
        if live_fifteen and state.last_fifteen:
            latest_live = int(live_fifteen[-1]["timestamp"])
            same_stamp = next((row for row in live_fifteen
                               if int(row["timestamp"]) == int(state.last_fifteen["timestamp"])), None)
            rebuild = rebuild or latest_live < int(state.last_fifteen["timestamp"]) or (
                same_stamp is not None and same_stamp != state.last_fifteen
            )
    if rebuild:
        state = _RollingState(historical_five, historical_fifteen)
        state.feed_generation = incoming_feed_generation
        state.history_seed_date = history_seed_date
        _ROLLING_STATES[symbol] = state
    for row in live_five:
        state.append_five(row)
    for row in live_fifteen:
        state.append_fifteen(row)
    ready = all(value is not None for value in (
        state.ema20, state.atr14, state.vwap,
        state.relative_volume20, state.adx14,
    ))
    return {
        "symbol": symbol, "status": "READY" if ready else "WARMING",
        "generation": payload["generation"], "feed_generation": incoming_feed_generation,
        "history_seed_status": "READY",
        "history_seed_error": None,
        "five_minute_count": state.five_count,
        "fifteen_minute_count": state.fifteen_count,
        "latest_5m_timestamp": int(state.last_five["timestamp"]) if state.last_five else None,
        "latest_15m_timestamp": int(state.last_fifteen["timestamp"]) if state.last_fifteen else None,
        "ema20": _decimal_text(state.ema20),
        "atr14": _decimal_text(state.atr14),
        "vwap": _decimal_text(state.vwap),
        "relative_volume20": _decimal_text(state.relative_volume20),
        "adx14": _decimal_text(state.adx14),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False, "live_orders_enabled": False,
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
            symbol = payload["symbol"]
            with _LOCK:
                previous = _STATE["symbols"].get(symbol) or {}
            if int(payload.get("generation") or 0) < int(previous.get("generation") or 0):
                continue
            result = _calculate(payload)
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
        _ROLLING_STATES.clear()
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
    alive = bool(thread and thread.is_alive())
    with _LOCK:
        _STATE["status"] = "STOPPING" if alive else "STOPPED"
    return {"worker_alive": alive}
