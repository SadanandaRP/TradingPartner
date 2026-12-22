"""Asynchronous rolling-indicator snapshots derived from completed local candles.

This service has no FYERS/socket dependency. The candle builder publishes detached
completed-candle copies after its full 1m -> 5m -> 15m build and validation cycle.
Indicator calculations run on this worker, never in the tick/message path.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone, time as datetime_time
from decimal import Decimal
import queue
import threading
import time

from services.strategy_engine import adx_wilder_state, atr, ema, relative_volume, vwap
from core.time_utils import epoch_ist_date

# Socket/candle-builder callers only perform a non-blocking put into this
# handoff queue. All rolling-state locks, merging, diagnostics and calculations
# are owned by the rolling-indicator worker, never by the candle-builder thread.
_PUBLISH_QUEUE = queue.Queue(maxsize=4096)
_QUEUE = queue.Queue(maxsize=256)
_PENDING_PAYLOADS = {}
_QUEUED_SYMBOLS = set()
_LOCK = threading.RLock()
_STOP = threading.Event()
_THREAD = None
_HISTORY_SEEDS = {}
_ROLLING_STATES = {}
_LATEST_PAYLOADS = {}
_PUBLISH_DIAGNOSTICS = {}
_PROCESSING_SYMBOLS = set()
_RETRY_NOT_BEFORE = {}
_SYMBOL_LOCKS = {}
_STATE = {
    "status": "STOPPED",
    "worker_alive": False,
    "published": 0,
    "processed": 0,
    "dropped": 0,
    "failed_symbols": 0,
    "last_error": None,
    "last_processed_at": None,
    "last_calculation_duration_ms": None,
    "max_calculation_duration_ms": 0.0,
    "last_publish_ingest_duration_ms": None,
    "max_publish_queue_depth": 0,
    "publish_queue_depth": 0,
    "symbols": {},
    "entry_authorized": False,
    "live_orders_enabled": False,
}


def _required_indicators_available(state):
    """Only ATR, VWAP and 15m ADX are active strategy readiness requirements."""
    return all(value is not None for value in (state.atr14, state.vwap, state.adx14))


def _decimal_text(value):
    return str(value) if value is not None else None


def _symbol_lock(symbol):
    with _LOCK:
        return _SYMBOL_LOCKS.setdefault(str(symbol), threading.RLock())


def _session_prefix_complete(rows, interval_seconds, session_date):
    """Require contiguous live-session candles from the generation's first full bucket.

    Prior-session history is supplied separately as the indicator seed. A
    mid-session restart must not require unavailable pre-restart candles back
    to 09:15, but gaps after the first complete live bucket remain blockers.
    """
    stamps = sorted({
        int(row["timestamp"]) for row in rows
        if row.get("complete") is True
        and epoch_ist_date(row.get("timestamp")) == session_date
    })
    if not stamps:
        return False
    generation_start = stamps[0]
    expected = list(range(generation_start, stamps[-1] + 1, interval_seconds))
    return stamps == expected


def _session_gap_diagnostics(rows, interval_seconds):
    """Report timestamp gaps within today's IST session without filling candles."""
    from core.time_utils import IST
    today = datetime.now(IST).date()
    stamps = sorted({
        int(row["timestamp"]) for row in rows
        if row.get("complete") is True
        and epoch_ist_date(row.get("timestamp")) == today
    })
    missing = 0
    samples = []
    for previous, current in zip(stamps, stamps[1:]):
        delta = current - previous
        if delta > interval_seconds:
            count = max(1, delta // interval_seconds - 1)
            missing += count
            if len(samples) < 10:
                samples.append({
                    "previous_timestamp": previous,
                    "next_timestamp": current,
                    "missing_intervals": count,
                })
    return {"missing_intervals": missing, "gap_samples": samples,
            "observed_session_candles": len(stamps)}


def _symbol_sync_diagnostics(symbol, processed):
    with _LOCK:
        published = dict(_PUBLISH_DIAGNOSTICS.get(symbol) or {})
        pending = _PENDING_PAYLOADS.get(symbol) or {}
        is_queued = symbol in _QUEUED_SYMBOLS
        is_processing = symbol in _PROCESSING_SYMBOLS
        five_pending = len(pending.get("five") or ())
        fifteen_pending = len(pending.get("fifteen") or ())
        queue_depth = _QUEUE.qsize()
    builder_five = published.get("builder_latest_5m_timestamp")
    builder_fifteen = published.get("builder_latest_15m_timestamp")
    processed_five = processed.get("latest_5m_timestamp")
    processed_fifteen = processed.get("latest_15m_timestamp")
    processed_generation = processed.get("feed_generation")
    builder_generation = published.get("feed_generation")
    processed_candle_generation = processed.get("generation")
    builder_candle_generation = published.get("builder_candle_generation")
    if str(processed.get("status") or "").upper() == "ERROR":
        sync_status = "ROLLING_WORKER_ERROR"
    elif (str(processed.get("status") or "").upper() == "WARMING"
          and str(processed.get("history_seed_status") or "").upper() != "READY"):
        sync_status = "HISTORY_SEED_NOT_READY"
    elif builder_generation is not None and processed_generation is not None and int(builder_generation) != int(processed_generation):
        sync_status = "FEED_GENERATION_MISMATCH"
    elif (builder_candle_generation is not None and processed_candle_generation is not None
          and int(builder_candle_generation) > int(processed_candle_generation)):
        sync_status = "PENDING_BUILDER_UPDATE"
    elif (builder_candle_generation is not None and processed_candle_generation is not None
          and int(processed_candle_generation) > int(builder_candle_generation)):
        sync_status = "ROLLING_GENERATION_AHEAD"
    elif builder_five is None:
        sync_status = "WAITING_FOR_BUILDER_5M"
    elif builder_fifteen is None:
        sync_status = "WAITING_FOR_BUILDER_15M"
    elif processed_five is None or processed_fifteen is None:
        sync_status = "NOT_PROCESSED"
    elif processed_five == builder_five and processed_fifteen == builder_fifteen:
        sync_status = "SYNCED"
    elif ((builder_five is not None and processed_five is not None and processed_five > builder_five)
          or (builder_fifteen is not None and processed_fifteen is not None and processed_fifteen > builder_fifteen)):
        sync_status = "PROCESSED_AHEAD"
    else:
        sync_status = "LAGGING"
    queued_status = ("PROCESSING" if is_processing else "QUEUED" if is_queued
                     else "PENDING_UNQUEUED" if pending else "IDLE")
    published_at = published.get("last_published_at")
    pending_age = round(max(0.0, time.time() - float(published_at)), 3) if pending and published_at else None
    processing_lag = None
    if published_at and processed.get("updated_at") and not pending:
        try:
            processed_at = datetime.fromisoformat(
                str(processed["updated_at"]).replace("Z", "+00:00")
            ).timestamp()
            processing_lag = round(max(0.0, processed_at - float(published_at)), 3)
        except (TypeError, ValueError, OverflowError):
            processing_lag = None
    with _symbol_lock(symbol):
        state = _ROLLING_STATES.get(symbol)
        five_rows = list(state.five_rows_by_timestamp.values()) if state else []
        fifteen_rows = list(state.fifteen_rows_by_timestamp.values()) if state else []
    return {
        "rolling_sync_status": sync_status,
        "builder_latest_5m_timestamp": builder_five,
        "builder_latest_15m_timestamp": builder_fifteen,
        "processed_latest_5m_timestamp": processed_five,
        "processed_latest_15m_timestamp": processed_fifteen,
        "builder_feed_generation": builder_generation,
        "processed_feed_generation": processed_generation,
        "builder_candle_generation": builder_candle_generation,
        "processed_candle_generation": processed_candle_generation,
        "rolling_queue_status": queued_status,
        "rolling_queue_depth": queue_depth,
        "pending_5m_updates": five_pending,
        "pending_15m_updates": fifteen_pending,
        "pending_age_seconds": pending_age,
        "processing_lag_seconds": processing_lag,
        "duplicate_update_count": int(published.get("duplicate_update_count") or 0),
        "corrected_update_count": int(published.get("corrected_update_count") or 0),
        "five_minute_gaps": _session_gap_diagnostics(five_rows, 300),
        "fifteen_minute_gaps": _session_gap_diagnostics(fifteen_rows, 900),
    }


def snapshot():
    with _LOCK:
        result = dict(_STATE)
        symbols = {key: dict(value) for key, value in _STATE["symbols"].items()}
        for key in _PUBLISH_DIAGNOSTICS:
            symbols.setdefault(key, {"symbol": key, "status": "WAITING"})
        result["worker_alive"] = bool(_THREAD and _THREAD.is_alive())
        result["queue_depth"] = _QUEUE.qsize()
        result["publish_queue_depth"] = _PUBLISH_QUEUE.qsize()
        result["pending_symbols"] = len(_PENDING_PAYLOADS)
        result["queued_symbols"] = len(_QUEUED_SYMBOLS)
        result["processing_symbols"] = len(_PROCESSING_SYMBOLS)
    result["symbols"] = {
        key: {**value, **_symbol_sync_diagnostics(key, value)}
        for key, value in symbols.items()
    }
    return result


def _set_symbol(symbol, **values):
    with _LOCK:
        row = dict(_STATE["symbols"].get(symbol) or {"symbol": symbol})
        row.update(values)
        _STATE["symbols"][symbol] = row


def _record_published_updates(payload):
    """Track the builder's latest completed timestamps and repeated/corrected updates."""
    symbol = payload["symbol"]
    with _LOCK:
        previous = _PUBLISH_DIAGNOSTICS.get(symbol) or {}
        generation = int(payload.get("feed_generation") or 0)
        if previous and int(previous.get("feed_generation") or 0) != generation:
            previous = {}
        latest_five = previous.get("builder_latest_5m_timestamp")
        latest_fifteen = previous.get("builder_latest_15m_timestamp")
        duplicates = int(previous.get("duplicate_update_count") or 0)
        corrected = int(previous.get("corrected_update_count") or 0)
        known_payload = _LATEST_PAYLOADS.get(symbol) or {}
        pending_payload = _PENDING_PAYLOADS.get(symbol) or {}
        with _symbol_lock(symbol):
            state = _ROLLING_STATES.get(symbol)
            state_five = dict(state.five_rows_by_timestamp) if state else {}
            state_fifteen = dict(state.fifteen_rows_by_timestamp) if state else {}
        for frame, latest_key, known_rows in (
            ("five", "builder_latest_5m_timestamp", state_five),
            ("fifteen", "builder_latest_15m_timestamp", state_fifteen),
        ):
            known = dict(known_rows)
            for source in (known_payload, pending_payload):
                known.update({int(row["timestamp"]): row for row in source.get(frame, ())})
            for row in payload.get(frame, ()):
                stamp = int(row["timestamp"])
                old = known.get(stamp)
                if old is not None:
                    duplicates += 1
                    if dict(old) != dict(row):
                        corrected += 1
                if latest_key == "builder_latest_5m_timestamp":
                    latest_five = max(int(latest_five or stamp), stamp)
                else:
                    latest_fifteen = max(int(latest_fifteen or stamp), stamp)
        _PUBLISH_DIAGNOSTICS[symbol] = {
            "feed_generation": generation,
            "builder_candle_generation": int(payload.get("generation") or 0),
            "builder_latest_5m_timestamp": latest_five,
            "builder_latest_15m_timestamp": latest_fifteen,
            "last_published_at": payload.get("published_at") or time.time(),
            "duplicate_update_count": duplicates,
            "corrected_update_count": corrected,
        }


def _merge_payloads(previous, incoming):
    """Merge completed updates, retaining this session's candles across reconnects."""
    if not previous:
        return incoming
    previous_generation = int(previous.get("feed_generation") or 0)
    incoming_generation = int(incoming.get("feed_generation") or 0)
    if previous_generation != incoming_generation:
        from core.time_utils import IST
        incoming_stamps = [
            int(row["timestamp"])
            for frame in ("five", "fifteen")
            for row in incoming.get(frame, ())
        ]
        session_day = (
            epoch_ist_date(max(incoming_stamps))
            if incoming_stamps else datetime.now(IST).date()
        )
        previous_rows = {
            frame: tuple(row for row in previous.get(frame, ())
                         if epoch_ist_date(row["timestamp"]) == session_day)
            for frame in ("five", "fifteen")
        }
        incoming_rows = {
            frame: tuple(row for row in incoming.get(frame, ())
                         if epoch_ist_date(row["timestamp"]) == session_day)
            for frame in ("five", "fifteen")
        }
    else:
        previous_rows, incoming_rows = previous, incoming
    merged = dict(previous)
    for frame in ("five", "fifteen"):
        rows = {int(row["timestamp"]): dict(row) for row in previous_rows.get(frame, ())}
        rows.update({int(row["timestamp"]): dict(row) for row in incoming_rows.get(frame, ())})
        merged[frame] = tuple(rows[key] for key in sorted(rows))
    merged["generation"] = max(
        int(previous.get("generation") or 0),
        int(incoming.get("generation") or 0),
    )
    merged["feed_generation"] = incoming_generation
    merged["published_at"] = incoming.get("published_at") or previous.get("published_at")
    return merged


def _enqueue_payload(payload):
    """Coalesce incremental snapshots per symbol without blocking the publisher."""
    if _STOP.is_set():
        return False
    symbol = str(payload["symbol"])
    with _LOCK:
        _PENDING_PAYLOADS[symbol] = _merge_payloads(
            _PENDING_PAYLOADS.get(symbol), payload,
        )
        if symbol in _QUEUED_SYMBOLS:
            _STATE["published"] += 1
            return True
        try:
            _QUEUE.put_nowait(symbol)
        except queue.Full:
            _STATE["dropped"] += 1
            return False
        _QUEUED_SYMBOLS.add(symbol)
        _STATE["published"] += 1
    return True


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
    # The caller may be the sequential candle-builder thread. Do not acquire
    # rolling locks, merge payloads, inspect indicator state, or calculate here.
    # The worker performs all of that after this bounded non-blocking handoff.
    try:
        _PUBLISH_QUEUE.put_nowait(payload)
        return True
    except queue.Full:
        return False



def publish_completed_candle_updates(
    symbol, *, five_rows=(), fifteen_rows=(), generation=0, feed_generation=0,
):
    """Non-blocking incremental handoff of builder-produced completed candles."""
    if _STOP.is_set():
        return False
    payload = {
        "symbol": str(symbol),
        "five": tuple(dict(row) for row in five_rows if row.get("complete") is True),
        "fifteen": tuple(dict(row) for row in fifteen_rows if row.get("complete") is True),
        "generation": int(generation),
        "feed_generation": int(feed_generation),
        "published_at": time.time(),
    }
    if not payload["five"] and not payload["fifteen"]:
        return True
    # Keep the candle-builder path independent from rolling-indicator locks.
    try:
        _PUBLISH_QUEUE.put_nowait(payload)
        return True
    except queue.Full:
        return False


def notify_history_preload_complete(symbol):
    """Initialize rolling indicators from history even before a live bar closes."""
    key = str(symbol)
    with _LOCK:
        _HISTORY_SEEDS.pop(key, None)
        _ROLLING_STATES.pop(key, None)
        payload = _LATEST_PAYLOADS.get(key)
    if _STOP.is_set():
        return False
    if payload is None:
        # A fresh-start preload can finish before the first completed live
        # candle. Queue an empty live payload so the worker calculates and
        # publishes historical indicator values immediately. Readiness remains
        # WARMING until current-session completed candles satisfy its gates.
        payload = {
            "symbol": key, "five": (), "fifteen": (),
            "generation": 0, "feed_generation": 0,
            "published_at": time.time(),
        }
    return _enqueue_payload(dict(payload))


def get_indicator_snapshot(symbol):
    """Return the latest indicator snapshot and live synchronization diagnostics."""
    key = str(symbol)
    with _LOCK:
        row = _STATE["symbols"].get(key)
        copied = dict(row) if row else None
    return ({**copied, **_symbol_sync_diagnostics(key, copied)}
            if copied else None)


def _history_seed(symbol):
    """Read fully preloaded prior-session 5m candles; never dispatch REST."""
    from core.time_utils import IST
    today = datetime.now(IST).date()
    cached = _HISTORY_SEEDS.get(symbol)
    if cached is not None and cached[0] == today:
        return cached[1], None
    from services.scanner_history_preload import snapshot as preload_snapshot
    preload_row = (preload_snapshot().get("symbols") or {}).get(symbol) or {}
    seed_status = str(preload_row.get("rolling_seed_status") or "WAITING")
    if seed_status != "READY":
        detail = str(preload_row.get("rolling_seed_error") or "").strip()
        reason = f"ROLLING_SEED_{seed_status}"
        if detail:
            reason += ": " + detail[:180]
        return ([], []), reason
    from services.fyers_history import read_history_candles
    from services.strategy_engine import aggregate_15m
    rows = read_history_candles(
        symbol, "5", today - timedelta(days=70), today - timedelta(days=1),
    )
    rows = [row for row in rows if datetime.fromtimestamp(
        int(row["timestamp"]), IST
    ).date() < today]
    regular_rows = []
    for row in rows:
        local = datetime.fromtimestamp(int(row["timestamp"]), IST)
        clock = local.time().replace(tzinfo=None)
        if (
            clock.second == 0 and clock.microsecond == 0
            and clock.minute % 5 == 0
            and (clock.hour, clock.minute) >= (9, 15)
            and (clock.hour, clock.minute) <= (15, 25)
        ):
            regular_rows.append(row)
    fifteen = aggregate_15m(regular_rows)
    if len(regular_rows) < 84 or len(fifteen) < 28:
        return ([], []), (
            "INSUFFICIENT_PRELOADED_ROLLING_HISTORY: "
            f"valid_5m={len(regular_rows)} required>=84; "
            f"complete_15m={len(fifteen)} required>=28"
        )
    seed = (regular_rows, fifteen)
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

        adx_values, adx_state = adx_wilder_state(fifteen_history, 14)
        self.adx14 = adx_values[-1] if adx_values else None
        self.smoothed_plus_dm = adx_state["smoothed_plus_dm"]
        self.smoothed_minus_dm = adx_state["smoothed_minus_dm"]
        self.smoothed_true_range = adx_state["smoothed_true_range"]
        self.dx_seed = list(adx_state["dx_seed"])
        self.plus_seed = list(adx_state["plus_seed"])
        self.minus_seed = list(adx_state["minus_seed"])
        self.tr_seed = list(adx_state["tr_seed"])
        self.five_rows_by_timestamp = {int(row["timestamp"]): dict(row) for row in five_history}
        self.fifteen_rows_by_timestamp = {int(row["timestamp"]): dict(row) for row in fifteen_history}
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
        self.five_rows_by_timestamp[stamp] = dict(row)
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
        if self.smoothed_plus_dm is None:
            self.plus_seed.append(plus)
            self.minus_seed.append(minus)
            self.tr_seed.append(tr)
            if len(self.plus_seed) < 14:
                self.last_fifteen = dict(row)
                self.fifteen_rows_by_timestamp[stamp] = dict(row)
                self.fifteen_count += 1
                return
            self.smoothed_plus_dm = sum(self.plus_seed, Decimal(0))
            self.smoothed_minus_dm = sum(self.minus_seed, Decimal(0))
            self.smoothed_true_range = sum(self.tr_seed, Decimal(0))
            self.plus_seed.clear()
            self.minus_seed.clear()
            self.tr_seed.clear()
        else:
            self.smoothed_plus_dm = self.smoothed_plus_dm - self.smoothed_plus_dm/Decimal(14) + plus
            self.smoothed_minus_dm = self.smoothed_minus_dm - self.smoothed_minus_dm/Decimal(14) + minus
            self.smoothed_true_range = self.smoothed_true_range - self.smoothed_true_range/Decimal(14) + tr
        denominator = self.smoothed_plus_dm + self.smoothed_minus_dm
        dx = Decimal(0) if self.smoothed_true_range == 0 or denominator == 0 else (
            abs(self.smoothed_plus_dm-self.smoothed_minus_dm)/denominator*Decimal(100)
        )
        if self.adx14 is None:
            self.dx_seed.append(dx)
            if len(self.dx_seed) == 14:
                self.adx14 = sum(self.dx_seed, Decimal(0))/Decimal(14)
                self.dx_seed.clear()
        else:
            self.adx14 = (self.adx14*Decimal(13)+dx)/Decimal(14)
        self.last_fifteen = dict(row)
        self.fifteen_rows_by_timestamp[stamp] = dict(row)
        self.fifteen_count += 1


def _calculate_unlocked(payload):
    symbol = payload["symbol"]
    (historical_five, historical_fifteen), seed_error = _history_seed(symbol)
    if not historical_five or len(historical_fifteen) < 28:
        seed_reason = seed_error or "INSUFFICIENT_PRELOADED_15M_HISTORY"
        indicator_diagnostics = {
            name: {"status": "UNAVAILABLE", "reason": "HISTORY_SEED_NOT_READY",
                   "detail": seed_reason[:180]}
            for name in ("ema20", "atr14", "vwap", "relative_volume20", "adx14")
        }
        return {
            "symbol": symbol, "status": "WARMING",
            "indicator_diagnostics": indicator_diagnostics,
            "generation": payload["generation"],
            "history_seed_status": (
                "WAITING" if seed_error and any(
                    token in seed_error for token in ("_WAITING", "_RUNNING")
                ) else "FAILED" if seed_error and any(
                    token in seed_error for token in ("_FAILED", "_ERROR", "READ_FAILED")
                ) else "INSUFFICIENT"
            ),
            "history_seed_error": seed_error or "INSUFFICIENT_PRELOADED_15M_HISTORY",
            "five_minute_count": len(historical_five) + len(payload["five"]),
            "fifteen_minute_count": len(historical_fifteen) + len(payload["fifteen"]),
            "latest_5m_timestamp": max(
                [int(row["timestamp"]) for row in (*historical_five, *payload["five"])],
                default=None,
            ),
            "latest_15m_timestamp": max(
                [int(row["timestamp"]) for row in (*historical_fifteen, *payload["fifteen"])],
                default=None,
            ),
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
        for rows, known, last in (
            (live_five, state.five_rows_by_timestamp, state.last_five),
            (live_fifteen, state.fifteen_rows_by_timestamp, state.last_fifteen),
        ):
            last_stamp = int(last["timestamp"]) if last else None
            for row in rows:
                stamp = int(row["timestamp"])
                previous = known.get(stamp)
                if previous is not None and previous != row:
                    rebuild = True
                    break
                if previous is None and last_stamp is not None and stamp <= last_stamp:
                    rebuild = True
                    break
            if rebuild:
                break
    if rebuild:
        def merge_rows(history, live):
            merged = {int(row["timestamp"]): dict(row) for row in history}
            merged.update({int(row["timestamp"]): dict(row) for row in live})
            return [merged[stamp] for stamp in sorted(merged)]
        state = _RollingState(merge_rows(historical_five, live_five),
                              merge_rows(historical_fifteen, live_fifteen))
        state.feed_generation = incoming_feed_generation
        state.history_seed_date = history_seed_date
        _ROLLING_STATES[symbol] = state
    else:
        for row in live_five:
            state.append_five(row)
        for row in live_fifteen:
            state.append_fifteen(row)
    latest_five_timestamp = int(state.last_five["timestamp"]) if state.last_five else None
    latest_fifteen_timestamp = int(state.last_fifteen["timestamp"]) if state.last_fifteen else None
    now_epoch = time.time()
    from core.time_utils import IST
    now_local = datetime.fromtimestamp(now_epoch, IST)
    in_regular_session = (
        now_local.weekday() < 5
        and (now_local.hour, now_local.minute) >= (9, 15)
        and (now_local.hour, now_local.minute) < (15, 30)
    )
    same_session_date = bool(
        latest_five_timestamp and latest_fifteen_timestamp
        and epoch_ist_date(latest_five_timestamp) == now_local.date()
        and epoch_ist_date(latest_fifteen_timestamp) == now_local.date()
    )
    five_age = (
        now_epoch - (latest_five_timestamp + 300)
        if latest_five_timestamp is not None else None
    )
    fifteen_age = (
        now_epoch - (latest_fifteen_timestamp + 900)
        if latest_fifteen_timestamp is not None else None
    )
    # EMA20 and per-bar RVOL remain diagnostic-only, not strategy gates.
    indicators_available = _required_indicators_available(state)
    readiness_reason = None
    if not indicators_available:
        readiness_reason = "INDICATOR_WARMUP_INCOMPLETE"
    elif not same_session_date:
        readiness_reason = "LATEST_CANDLES_NOT_FROM_CURRENT_IST_SESSION"
    elif not _session_prefix_complete(
        list(state.five_rows_by_timestamp.values()), 300, now_local.date(),
    ):
        readiness_reason = "LIVE_GENERATION_5M_CONTINUITY_INCOMPLETE"
    elif not _session_prefix_complete(
        list(state.fifteen_rows_by_timestamp.values()), 900, now_local.date(),
    ):
        readiness_reason = "LIVE_GENERATION_15M_CONTINUITY_INCOMPLETE"
    elif in_regular_session and (five_age is None or five_age < -2 or five_age > 900):
        readiness_reason = "LATEST_COMPLETED_5M_CANDLE_STALE"
    elif in_regular_session and (fifteen_age is None or fifteen_age < -2 or fifteen_age > 1800):
        readiness_reason = "LATEST_COMPLETED_15M_CANDLE_STALE"
    ready = readiness_reason is None

    # Per-indicator diagnostics are observational only; calculations and
    # readiness thresholds remain unchanged.
    five_rows = [state.five_rows_by_timestamp[key]
                 for key in sorted(state.five_rows_by_timestamp)]
    latest_five = five_rows[-1] if five_rows else None
    previous_twenty = five_rows[-21:-1] if len(five_rows) >= 21 else []
    baseline_volume = (
        sum((Decimal(str(row["volume"])) for row in previous_twenty), Decimal(0))
        / Decimal(len(previous_twenty)) if previous_twenty else Decimal(0)
    )
    current_volume = Decimal(str(latest_five["volume"])) if latest_five else None
    session_rows = [row for row in five_rows
                    if epoch_ist_date(row["timestamp"]) == state.session_day]
    indicator_diagnostics = {
        "ema20": {
            "status": "AVAILABLE" if state.ema20 is not None else "UNAVAILABLE",
            "reason": None if state.ema20 is not None else "INSUFFICIENT_CLOSE_HISTORY",
            "available_bars": len(five_rows), "required_bars": 20,
        },
        "atr14": {
            "status": "AVAILABLE" if state.atr14 is not None else "UNAVAILABLE",
            "reason": None if state.atr14 is not None else "INSUFFICIENT_TRUE_RANGE_HISTORY",
            "available_bars": len(five_rows), "required_bars": 14,
        },
        "vwap": {
            "status": "AVAILABLE" if state.vwap is not None else "UNAVAILABLE",
            "reason": None if state.vwap is not None else "ZERO_SESSION_VOLUME",
            "session_volume": _decimal_text(state.session_volume),
            "session_bars": len(session_rows),
            "session_nonzero_volume_bars": sum(
                Decimal(str(row["volume"])) > 0 for row in session_rows
            ),
        },
        "relative_volume20": {
            "status": "AVAILABLE" if state.relative_volume20 is not None else "UNAVAILABLE",
            "reason": None if state.relative_volume20 is not None else (
                "INSUFFICIENT_PREVIOUS_20_BARS" if len(previous_twenty) < 20
                else "ZERO_PREVIOUS_20_BAR_AVERAGE_VOLUME"
            ),
            "current_volume": _decimal_text(current_volume),
            "baseline_bars": len(previous_twenty),
            "baseline_average_volume": _decimal_text(baseline_volume),
        },
        "adx14": {
            "status": "AVAILABLE" if state.adx14 is not None else "UNAVAILABLE",
            "reason": None if state.adx14 is not None else "INSUFFICIENT_15M_DIRECTIONAL_HISTORY",
            "available_bars": state.fifteen_count, "required_bars": 28,
        },
    }
    return {
        "symbol": symbol, "status": "READY" if ready else "WARMING",
        "indicator_diagnostics": indicator_diagnostics,
        "readiness_reason": readiness_reason,
        "generation": payload["generation"], "feed_generation": incoming_feed_generation,
        "history_seed_status": "READY",
        "history_seed_error": None,
        "five_minute_count": state.five_count,
        "fifteen_minute_count": state.fifteen_count,
        "latest_5m_timestamp": latest_five_timestamp,
        "latest_15m_timestamp": latest_fifteen_timestamp,
        "ema20": _decimal_text(state.ema20),
        "atr14": _decimal_text(state.atr14),
        "vwap": _decimal_text(state.vwap),
        "relative_volume20": _decimal_text(state.relative_volume20),
        "adx14": _decimal_text(state.adx14),
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False, "live_orders_enabled": False,
    }


def _calculate(payload):
    """Serialize per-symbol mutations and rebuild from all published live rows."""
    symbol = str(payload["symbol"])
    with _LOCK:
        latest_payload = _LATEST_PAYLOADS.get(symbol)
    if latest_payload is not None:
        if int(latest_payload.get("feed_generation") or 0) != int(payload.get("feed_generation") or 0):
            # The publisher's retained payload is authoritative when a newer
            # reconnect generation arrived while this older queue item waited.
            payload = latest_payload
        else:
            payload = _merge_payloads(latest_payload, payload)
    with _symbol_lock(symbol):
        return _calculate_unlocked(payload)


def _worker():
    with _LOCK:
        _STATE.update(status="RUNNING", last_error=None)
    while not _STOP.is_set():
        # Drain the publisher handoff on this worker. The producer (the candle
        # builder) never waits for _LOCK, per-symbol locks, history reads, or
        # indicator calculations.
        try:
            published_payload = _PUBLISH_QUEUE.get_nowait()
        except queue.Empty:
            published_payload = None
        if published_payload is not None:
            try:
                ingest_started = time.monotonic()
                _record_published_updates(published_payload)
                symbol_key = str(published_payload["symbol"])
                with _LOCK:
                    _LATEST_PAYLOADS[symbol_key] = _merge_payloads(
                        _LATEST_PAYLOADS.get(symbol_key), published_payload,
                    )
                _enqueue_payload(published_payload)
                ingest_ms = round((time.monotonic() - ingest_started) * 1000, 3)
                with _LOCK:
                    _STATE["last_publish_ingest_duration_ms"] = ingest_ms
                    _STATE["publish_queue_depth"] = _PUBLISH_QUEUE.qsize()
                    _STATE["max_publish_queue_depth"] = max(
                        float(_STATE.get("max_publish_queue_depth") or 0),
                        float(_PUBLISH_QUEUE.qsize()),
                    )
            except Exception as exc:
                with _LOCK:
                    _STATE["failed_symbols"] += 1
                    _STATE["last_error"] = (
                        f"PUBLISH_INGEST_{type(exc).__name__}: {str(exc)[:160]}"
                    )
            finally:
                _PUBLISH_QUEUE.task_done()

        # Do not begin a potentially expensive full-history indicator rebuild
        # while completed-candle publications are waiting. The builder only
        # enqueues these snapshots; this worker drains them independently.
        if not _PUBLISH_QUEUE.empty():
            continue

        try:
            symbol = _QUEUE.get(timeout=0.0 if published_payload is not None else 0.25)
        except queue.Empty:
            # Retry any snapshots retained after queue saturation. This makes
            # overflow recoverable even if that symbol receives no new tick.
            with _LOCK:
                for pending_symbol in tuple(_PENDING_PAYLOADS):
                    if pending_symbol in _QUEUED_SYMBOLS:
                        continue
                    if time.monotonic() < _RETRY_NOT_BEFORE.get(pending_symbol, 0):
                        continue
                    try:
                        _QUEUE.put_nowait(pending_symbol)
                    except queue.Full:
                        break
                    _QUEUED_SYMBOLS.add(pending_symbol)
            continue
        payload = None
        try:
            with _LOCK:
                payload = _PENDING_PAYLOADS.pop(symbol, None)
                _RETRY_NOT_BEFORE.pop(symbol, None)
                _QUEUED_SYMBOLS.discard(symbol)
                if payload is not None:
                    _PROCESSING_SYMBOLS.add(symbol)
            if payload is None:
                continue
            with _LOCK:
                previous = _STATE["symbols"].get(symbol) or {}
            if int(payload.get("generation") or 0) < int(previous.get("generation") or 0):
                continue
            calculation_started = time.monotonic()
            result = _calculate(payload)
            calculation_ms = round((time.monotonic() - calculation_started) * 1000, 3)
            with _LOCK:
                _STATE["last_calculation_duration_ms"] = calculation_ms
                _STATE["max_calculation_duration_ms"] = max(
                    float(_STATE.get("max_calculation_duration_ms") or 0),
                    calculation_ms,
                )
                _STATE["publish_queue_depth"] = _PUBLISH_QUEUE.qsize()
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
                if payload is not None:
                    latest_payload = _LATEST_PAYLOADS.get(symbol) or payload
                    _PENDING_PAYLOADS[symbol] = _merge_payloads(
                        _PENDING_PAYLOADS.get(symbol), latest_payload,
                    )
                    _RETRY_NOT_BEFORE[symbol] = time.monotonic() + 2.0
            _set_symbol(
                payload.get("symbol", "UNKNOWN"), status="ERROR",
                last_error=f"{type(exc).__name__}: {str(exc)[:200]}",
                generation=payload.get("generation"),
                adx14=None, ema20=None, atr14=None, vwap=None,
                relative_volume20=None,
            )
        finally:
            with _LOCK:
                _PROCESSING_SYMBOLS.discard(symbol)
            _QUEUE.task_done()
            # Yield the GIL after each symbol calculation so socket/message
            # and candle workers receive prompt scheduling opportunities.
            time.sleep(0)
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
        # Preserve this process's accumulated canonical completed rows across
        # worker restarts. The worker will rebuild its indicator state from them.
        _QUEUED_SYMBOLS.clear()
        _PROCESSING_SYMBOLS.clear()
        _RETRY_NOT_BEFORE.clear()
        _SYMBOL_LOCKS.clear()
        _STATE.update(
            status="STARTING", published=0, processed=0, dropped=0,
            failed_symbols=0, last_error=None, last_processed_at=None, symbols={},
            last_calculation_duration_ms=None, max_calculation_duration_ms=0.0,
            last_publish_ingest_duration_ms=None, max_publish_queue_depth=0,
            publish_queue_depth=_PUBLISH_QUEUE.qsize(),
        )
        while True:
            try:
                _QUEUE.get_nowait()
                _QUEUE.task_done()
            except queue.Empty:
                break
        for symbol, latest in tuple(_LATEST_PAYLOADS.items()):
            _PENDING_PAYLOADS[symbol] = _merge_payloads(
                _PENDING_PAYLOADS.get(symbol), latest,
            )
        for symbol in tuple(_PENDING_PAYLOADS):
            try:
                _QUEUE.put_nowait(symbol)
            except queue.Full:
                break
            _QUEUED_SYMBOLS.add(symbol)
        _THREAD = threading.Thread(
            target=_worker, name="TradingPartnerRollingIndicatorWorker", daemon=True,
        )
        _THREAD.start()
    return snapshot()


def stop_rolling_indicator_worker():
    _STOP.set()
    with _LOCK:
        thread = _THREAD
    if thread and thread.is_alive():
        thread.join(timeout=2.0)
    alive = bool(thread and thread.is_alive())
    with _LOCK:
        _STATE["status"] = "STOPPING" if alive else "STOPPED"
    return snapshot()
