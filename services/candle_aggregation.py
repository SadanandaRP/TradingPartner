"""Event-driven 5m/15m candle aggregation isolated from the FYERS socket path.

Completed 1m rows are handed off as detached events. One dedicated worker
maintains sequential per-symbol accumulators, publishes 5m asynchronously,
waits until the 5m row is committed to Candle Store, then builds 15m from that
canonical committed row. No tick, socket, or 1m construction code lives here.
"""
from __future__ import annotations

import logging
import queue
import threading
import time
from collections import OrderedDict
from copy import deepcopy

_logger = logging.getLogger("tradingpartner.candle_aggregation")
_QUEUE = queue.Queue(maxsize=16384)
_STOP = threading.Event()
_LOCK = threading.RLock()
_SUBMIT_LOCK = threading.Lock()
_OVERFLOW_EVENT = threading.Event()
_THREAD = None
_SYMBOLS: tuple[str, ...] = ()
_GENERATION = 0
_LATE_1M_REVISION_GRACE_SECONDS = 16.0  # 15s socket acceptance window + worker scheduling margin
_SEEN_1M: dict[str, OrderedDict[int, tuple]] = {}
_FIVE_STATE: dict[str, dict] = {}
_FIFTEEN_STATE: dict[str, dict] = {}
_SCHEDULED: set[tuple[str, int]] = set()
_SCHEDULED_FINGERPRINTS: dict[tuple[str, int], tuple] = {}
_PENDING_5M_PUBLICATIONS: dict[tuple[str, int], dict] = {}
_WAITING_5M_COMMIT: dict[tuple[str, int], dict] = {}
_PENDING_15M_PUBLICATIONS: dict[tuple[str, int], dict] = {}
_WAITING_15M_COMMIT: dict[tuple[str, int], dict] = {}
_LAST_RECONCILE_REVISION: dict[str, int] = {}
_LAST_5M_TIMESTAMP: dict[str, int] = {}
_LAST_15M_TIMESTAMP: dict[str, int] = {}
_LAST_5M_POLL_REVISION: dict[str, int] = {}
_LAST_15M_POLL_REVISION: dict[str, int] = {}
_ON_OUTPUT = None
_STATE = {
    "status": "STOPPED", "worker_alive": False, "feed_generation": 0,
    "dequeued_1m": 0, "processed_1m": 0, "built_5m": 0, "built_15m": 0,
    "blocked_5m": 0, "blocked_15m": 0, "duplicate_1m": 0,
    "conflicting_1m": 0, "revised_1m": 0, "queue_overflows": 0, "reconciled_1m": 0,
    "queue_depth": 0, "pending_5m_publications": 0,
    "waiting_5m_commit": 0, "pending_15m_publications": 0, "waiting_15m_commit": 0,
    "last_input_at": None, "last_5m_at": None, "last_15m_at": None,
    "last_error": None, "last_blocker": None, "overflow_latched": False, "symbols": {},
}


def _floor(stamp: int, interval: int) -> int:
    """Return the exchange-aligned interval start; aggregation itself is sequential."""
    return int(stamp) - (int(stamp) % int(interval))


def _source_fingerprint(row: dict) -> tuple:
    return tuple(str(row.get(key)) for key in (
        "timestamp", "open", "high", "low", "close", "volume", "ticks",
        "complete", "minute_coverage_valid", "timestamp_source",
        "timestamp_sources", "volume_baseline_valid", "volume_integrity_invalidated",
        "volume_baseline_reason", "volume_source", "completion_reason",
    ))


def _empty_window() -> dict:
    return {"start": None, "expected_next": None, "rows": [], "volume_state": None}


def _symbol_status(symbol: str) -> dict:
    return _STATE["symbols"].setdefault(symbol, {
        "last_1m_timestamp": None, "last_5m_timestamp": None,
        "last_15m_timestamp": None, "five_minute_status": "WAITING",
        "fifteen_minute_status": "WAITING", "last_blocker": None,
        "five_minute_last_blocker": None, "fifteen_minute_last_blocker": None,
    })


def start_worker(symbols, feed_generation: int, *, on_output=None) -> dict:
    """Start or re-fence the single aggregation worker for a feed generation."""
    global _THREAD, _SYMBOLS, _GENERATION, _ON_OUTPUT
    normalized = tuple(dict.fromkeys(str(symbol) for symbol in symbols))
    generation = int(feed_generation or 0)
    _ON_OUTPUT = on_output
    with _LOCK:
        changed = generation != _GENERATION or normalized != _SYMBOLS
        if changed:
            _GENERATION = generation
            _SYMBOLS = normalized
            _SEEN_1M.clear()
            _FIVE_STATE.clear()
            _FIFTEEN_STATE.clear()
            with _SUBMIT_LOCK:
                _SCHEDULED.clear()
                _SCHEDULED_FINGERPRINTS.clear()
            _OVERFLOW_EVENT.clear()
            _PENDING_5M_PUBLICATIONS.clear()
            _WAITING_5M_COMMIT.clear()
            _PENDING_15M_PUBLICATIONS.clear()
            _WAITING_15M_COMMIT.clear()
            _LAST_RECONCILE_REVISION.clear()
            _LAST_5M_TIMESTAMP.clear()
            _LAST_15M_TIMESTAMP.clear()
            _LAST_5M_POLL_REVISION.clear()
            _LAST_15M_POLL_REVISION.clear()
            _STATE.update(
                status="STARTING", worker_alive=False, feed_generation=generation,
                dequeued_1m=0, processed_1m=0, built_5m=0, built_15m=0,
                blocked_5m=0, blocked_15m=0, duplicate_1m=0,
                conflicting_1m=0, revised_1m=0, queue_overflows=0, reconciled_1m=0,
                queue_depth=0, pending_5m_publications=0,
                waiting_5m_commit=0, pending_15m_publications=0, waiting_15m_commit=0,
                last_input_at=None, last_5m_at=None, last_15m_at=None,
                last_error=None, last_blocker=None, overflow_latched=False,
                symbols={symbol: {
                    "last_1m_timestamp": None, "last_5m_timestamp": None,
                    "last_15m_timestamp": None, "five_minute_status": "WAITING",
                    "fifteen_minute_status": "WAITING", "last_blocker": None,
                    "five_minute_last_blocker": None, "fifteen_minute_last_blocker": None,
                } for symbol in normalized},
            )
            while True:
                try:
                    _QUEUE.get_nowait()
                    _QUEUE.task_done()
                except queue.Empty:
                    break
        _STOP.clear()
        if _THREAD is None or not _THREAD.is_alive():
            _THREAD = threading.Thread(
                target=_worker, name="TradingPartnerFyersEventDrivenCandleAggregator",
                daemon=True,
            )
            _THREAD.start()
        _STATE.update(status="RUNNING", worker_alive=True, feed_generation=generation)
        return snapshot()


def stop_worker(timeout: float = 0.25) -> dict:
    _STOP.set()
    thread = _THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=max(0.0, float(timeout)))
    alive = bool(thread is not None and thread.is_alive())
    acquired = _LOCK.acquire(timeout=0.05)
    if not acquired:
        return {"status": "STOPPING", "worker_alive": alive}
    try:
        _STATE["worker_alive"] = alive
        _STATE["status"] = "STOPPING" if alive else "STOPPED"
        return snapshot()
    finally:
        _LOCK.release()


def submit_completed_1m(
    symbol: str, row: dict, *, feed_generation: int, volume_state=None,
) -> bool:
    """Submit a detached, completed 1m event without waiting for the worker."""
    if not isinstance(row, dict):
        return False
    try:
        stamp = int(row["timestamp"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    if not symbol or stamp <= 0:
        return False
    payload = {
        "symbol": str(symbol), "row": deepcopy(row),
        "volume_state": deepcopy(volume_state or row.get("five_minute_volume_observation") or {}),
        "feed_generation": int(feed_generation or 0),
        "submitted_at": time.time(),
    }
    key = (str(symbol), stamp)
    fingerprint = _source_fingerprint(payload["row"])
    if payload["feed_generation"] != _GENERATION:
        return False
    # The producer never waits for the aggregator's state lock or a store lock.
    # If this tiny dedupe lock is momentarily busy, Candle Store revision
    # reconciliation will recover the already-submitted 1m row.
    if not _SUBMIT_LOCK.acquire(blocking=False):
        _OVERFLOW_EVENT.set()
        return False
    try:
        if key in _SCHEDULED:
            # Keep at most one queued event per symbol/minute. If the builder
            # has a newer revision, let this enqueue finish and retry the latest
            # row on the next finalizer pass rather than flooding the queue.
            return _SCHEDULED_FINGERPRINTS.get(key) == fingerprint
        _SCHEDULED.add(key)
        _SCHEDULED_FINGERPRINTS[key] = fingerprint
        try:
            _QUEUE.put_nowait(payload)
            return True
        except queue.Full:
            if _SCHEDULED_FINGERPRINTS.get(key) == fingerprint:
                _SCHEDULED.discard(key)
                _SCHEDULED_FINGERPRINTS.pop(key, None)
            _OVERFLOW_EVENT.set()
            return False
    finally:
        _SUBMIT_LOCK.release()


def _set_waiting(symbol: str, timeframe: int, reason: str) -> None:
    """Record an expected exchange-boundary wait without counting it as a failure."""
    with _LOCK:
        status = _symbol_status(symbol)
        status["last_blocker"] = reason
        status["five_minute_status" if timeframe == 5 else "fifteen_minute_status"] = "WAITING"
        status["five_minute_last_blocker" if timeframe == 5 else "fifteen_minute_last_blocker"] = reason
        _STATE["last_blocker"] = f"{symbol}:{timeframe}m:{reason}"


def _set_blocker(symbol: str, timeframe: int, reason: str) -> None:
    with _LOCK:
        status = _symbol_status(symbol)
        status["last_blocker"] = reason
        status["five_minute_status" if timeframe == 5 else "fifteen_minute_status"] = "BLOCKED"
        status["five_minute_last_blocker" if timeframe == 5 else "fifteen_minute_last_blocker"] = reason
        _STATE["last_blocker"] = f"{symbol}:{timeframe}m:{reason}"
        _STATE["blocked_5m" if timeframe == 5 else "blocked_15m"] += 1


def _valid_ohlcv(row: dict) -> bool:
    try:
        op, high, low, close = [float(row[key]) for key in ("open", "high", "low", "close")]
        volume = float(row.get("volume") or 0)
        return (
            all(value > 0 and value < float("inf") for value in (op, high, low, close))
            and volume >= 0 and volume < float("inf")
            and high >= max(op, close, low) and low <= min(op, close, high)
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _start_window(state: dict, start: int, first_stamp: int, step: int, volume_state=None) -> None:
    state.update(start=int(start), expected_next=int(first_stamp), rows=[], volume_state=deepcopy(volume_state or {}))


def _aggregate_5m(symbol: str, state: dict, feed_generation: int) -> dict | None:
    rows = list(state["rows"])
    if len(rows) != 5:
        return None
    start = int(state["start"])
    expected = [start + offset * 60 for offset in range(5)]
    actual = [int(row["timestamp"]) for row in rows]
    if actual != expected or not all(
        row.get("complete") is True
        and row.get("minute_coverage_valid") is True
        and row.get("source") == "FYERS_SOCKET_1M"
        and int(row.get("feed_generation") or 0) == int(feed_generation)
        for row in rows
    ):
        return None
    if not all(_valid_ohlcv(row) for row in rows):
        return None
    index_symbol = symbol.endswith("NIFTY50-INDEX") or symbol.endswith("INDIAVIX-INDEX")
    observed = [
        row for row in rows
        if isinstance(row.get("ticks"), int) and not isinstance(row.get("ticks"), bool)
        and int(row.get("ticks") or 0) > 0
    ]
    all_socket_observed = len(observed) == 5
    volume_state = dict(state.get("volume_state") or {})
    state_bucket = volume_state.get("bucket_timestamp")
    baseline_valid = bool(
        not index_symbol and all_socket_observed
        and volume_state and int(state_bucket or 0) == start
        and volume_state.get("baseline_valid") is True
        and volume_state.get("integrity_invalidated") is not True
    )
    invalidated = volume_state.get("integrity_invalidated") is True
    volumes = [int(row.get("volume") or 0) for row in rows]
    aggregate_volume = (
        sum(volumes) if index_symbol
        else int(volume_state.get("volume") or 0)
    )
    timestamp_sources = sorted({
        str(source)
        for row in rows
        for source in (
            row.get("timestamp_sources")
            if isinstance(row.get("timestamp_sources"), (list, tuple)) and row.get("timestamp_sources")
            else [row.get("timestamp_source", "DERIVED_FROM_1M")]
        )
        if source
    })
    diagnostics = [{
        "timestamp": int(row["timestamp"]), "source": row.get("source"),
        "update_count": int(row.get("update_count", row.get("ticks")) or 0),
        "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
        "volume_baseline_valid": row.get("volume_baseline_valid") is True,
        "volume_baseline_reason": row.get("volume_baseline_reason"),
        "volume_observation_diagnostic": dict(row.get("volume_observation_diagnostic") or {}),
        "volume_integrity_invalidated": row.get("volume_integrity_invalidated") is True,
        "volume_source": row.get("volume_source"),
        "timestamp_source": row.get("timestamp_source"),
    } for row in rows]
    return {
        "timestamp": start, "open": float(rows[0]["open"]),
        "high": max(float(row["high"]) for row in rows),
        "low": min(float(row["low"]) for row in rows),
        "close": float(rows[-1]["close"]), "volume": aggregate_volume,
        "ticks": sum(int(row.get("ticks") or 0) for row in rows),
        "update_count": sum(int(row.get("update_count", row.get("ticks")) or 0) for row in rows),
        "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
        "complete": True, "contiguous_from_previous": (
            _LAST_5M_TIMESTAMP.get(symbol) is None
            or start == int(_LAST_5M_TIMESTAMP[symbol]) + 300
        ),
        "volume_baseline_valid": baseline_valid,
        "volume_integrity_invalidated": invalidated,
        "volume_baseline_reason": (
            str(volume_state.get("reason") or "FIVE_MINUTE_VOLUME_EVIDENCE_MISSING")
            if not index_symbol and not baseline_valid
            else "NOT_APPLICABLE_INDEX" if index_symbol else "VALIDATED"
        ),
        "volume_observation_diagnostic": volume_state,
        "volume_source": (
            "NOT_APPLICABLE_INDEX_NO_VOLUME" if index_symbol
            else "FYERS_CUMULATIVE_5M_VOLUME_VERIFIED" if baseline_valid
            else "FYERS_CUMULATIVE_5M_VOLUME_INVALIDATED" if invalidated
            else "FYERS_CUMULATIVE_5M_VOLUME_PARTIAL"
        ),
        "timestamp_source": timestamp_sources[0] if len(timestamp_sources) == 1 else "MIXED_1M_TIMESTAMP_SOURCES",
        "timestamp_sources": timestamp_sources,
        "source": "LOCAL_1M_AGGREGATION", "source_timeframe": "1m",
        "constituent_count": 5, "expected_constituent_count": 5,
        "socket_observed_constituent_count": len(observed),
        "history_constituent_count": 0,
        "all_constituents_socket_observed": all_socket_observed,
        "constituent_diagnostics": diagnostics,
        "feed_generation": int(feed_generation),
    }


def _aggregate_15m(symbol: str, state: dict, feed_generation: int) -> dict | None:
    rows = list(state["rows"])
    if len(rows) != 3:
        return None
    start = int(state["start"])
    expected = [start, start + 300, start + 600]
    actual = [int(row["timestamp"]) for row in rows]
    if actual != expected or not all(
        row.get("complete") is True
        and row.get("store_ingest_source") == "FYERS_SOCKET_CANDLE_BUILDER"
        and int(row.get("feed_generation") or 0) == int(feed_generation)
        and row.get("all_constituents_socket_observed") is True
        for row in rows
    ):
        return None
    if not all(_valid_ohlcv(row) for row in rows):
        return None
    index_symbol = symbol.endswith("NIFTY50-INDEX") or symbol.endswith("INDIAVIX-INDEX")
    timestamp_sources = sorted({
        str(source)
        for row in rows
        for source in (
            row.get("timestamp_sources")
            if isinstance(row.get("timestamp_sources"), (list, tuple)) and row.get("timestamp_sources")
            else [row.get("timestamp_source", "DERIVED_FROM_5M")]
        )
        if source
    })
    socket_count = sum(int(row.get("socket_observed_constituent_count") or 0) for row in rows)
    history_count = sum(int(row.get("history_constituent_count") or 0) for row in rows)
    baseline_valid = bool(
        not index_symbol and all(
            row.get("volume_baseline_valid") is True
            and row.get("volume_integrity_invalidated") is not True for row in rows
        )
    )
    invalidated = any(row.get("volume_integrity_invalidated") is True for row in rows)
    return {
        "timestamp": start, "open": float(rows[0]["open"]),
        "high": max(float(row["high"]) for row in rows),
        "low": min(float(row["low"]) for row in rows),
        "close": float(rows[-1]["close"]),
        "volume": sum(int(row.get("volume") or 0) for row in rows),
        "ticks": sum(int(row.get("ticks") or 0) for row in rows),
        "update_count": sum(int(row.get("update_count", row.get("ticks")) or 0) for row in rows),
        "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
        "complete": True, "contiguous_from_previous": (
            _LAST_15M_TIMESTAMP.get(symbol) is None
            or start == int(_LAST_15M_TIMESTAMP[symbol]) + 900
        ),
        "volume_baseline_valid": baseline_valid,
        "volume_integrity_invalidated": invalidated,
        "volume_source": (
            "NOT_APPLICABLE_INDEX_NO_VOLUME" if index_symbol
            else "DERIVED_FROM_VALIDATED_5M" if baseline_valid
            else "DERIVED_FROM_5M_BASELINE_UNVERIFIED"
        ),
        "timestamp_source": timestamp_sources[0] if len(timestamp_sources) == 1 else "MIXED_5M_TIMESTAMP_SOURCES",
        "timestamp_sources": timestamp_sources,
        "source": "LOCAL_5M_AGGREGATION", "source_timeframe": "5m",
        "constituent_count": 3, "expected_constituent_count": 3,
        "socket_observed_constituent_count": socket_count,
        "history_constituent_count": history_count,
        "all_constituents_socket_observed": all(row.get("all_constituents_socket_observed") is True for row in rows),
        "constituent_diagnostics": [
            diagnostic for row in rows for diagnostic in (row.get("constituent_diagnostics") or [])
        ],
        "feed_generation": int(feed_generation),
    }


def _queue_publication(symbol: str, minutes: int, row: dict, generation: int) -> bool:
    from services.candle_store import publish_completed_from_builder
    accepted = publish_completed_from_builder(
        symbol, minutes, (row,), feed_generation=generation,
    )
    return bool(accepted)


def _process_1m(payload: dict) -> None:
    with _LOCK:
        _process_1m_locked(payload)


def _process_1m_locked(payload: dict) -> None:
    symbol = payload["symbol"]
    row = payload["row"]
    generation = int(payload["feed_generation"])
    stamp = int(row["timestamp"])
    if generation != _GENERATION:
        return
    if (
        stamp % 60 or row.get("source") != "FYERS_SOCKET_1M"
        or int(row.get("feed_generation") or 0) != generation
        or row.get("complete") is not True
        or row.get("minute_coverage_valid") is not True
        or not _valid_ohlcv(row)
    ):
        _set_blocker(symbol, 5, "INVALID_OR_UNCONFIRMED_1M_EVENT")
        return
    fingerprint = _source_fingerprint(row)
    seen = _SEEN_1M.setdefault(symbol, OrderedDict())
    previous = seen.get(stamp)
    if previous is not None:
        if previous != fingerprint:
            # The socket builder may legitimately enrich the latest completed
            # minute with a late-arriving trade inside its documented 15s
            # acceptance window. Replace only the active window's final row;
            # never rewrite an earlier constituent or an already-published 5m.
            interval_start = _floor(stamp, 300)
            active = _FIVE_STATE.get(symbol)
            active_rows = (active or {}).get("rows") or []
            is_active_tail_revision = bool(
                active
                and active.get("start") == interval_start
                and active_rows
                and int(active_rows[-1].get("timestamp") or 0) == stamp
                and int((active or {}).get("expected_next") or 0) == stamp + 60
                and time.time() < interval_start + 300 + _LATE_1M_REVISION_GRACE_SECONDS
            )
            if is_active_tail_revision:
                active_rows[-1] = row
                active["volume_state"] = deepcopy(payload.get("volume_state") or {})
                seen[stamp] = fingerprint
                with _LOCK:
                    _STATE["revised_1m"] += 1
                    status = _symbol_status(symbol)
                    status["last_1m_timestamp"] = max(int(status.get("last_1m_timestamp") or 0), stamp)
                    status["five_minute_last_blocker"] = (
                        "WAITING_FOR_5M_CLOSE_AND_LATE_TICK_GRACE"
                        if len(active_rows) == 5 else None
                    )
                    status["five_minute_status"] = (
                        "WAITING_FOR_LATE_TICK_GRACE"
                        if len(active_rows) == 5 else f"BUILDING_{len(active_rows)}_OF_5"
                    )
                    status["last_blocker"] = status["five_minute_last_blocker"]
                return
            _set_blocker(symbol, 5, "CONFLICTING_COMPLETED_1M_REVISION")
            with _LOCK:
                _STATE["conflicting_1m"] += 1
            return
        with _LOCK:
            _STATE["duplicate_1m"] += 1
            status = _symbol_status(symbol)
            status["last_1m_timestamp"] = max(int(status.get("last_1m_timestamp") or 0), stamp)
        return
    seen[stamp] = fingerprint
    while len(seen) > 3000:
        seen.popitem(last=False)
    with _LOCK:
        _STATE["processed_1m"] += 1
        _STATE["last_input_at"] = time.time()
        _symbol_status(symbol)["last_1m_timestamp"] = stamp
        _symbol_status(symbol)["five_minute_last_blocker"] = None

    interval_start = _floor(stamp, 300)
    state = _FIVE_STATE.setdefault(symbol, _empty_window())
    if state["start"] != interval_start:
        if stamp != interval_start:
            _FIVE_STATE[symbol] = _empty_window()
            _set_waiting(symbol, 5, "WAITING_FOR_FIRST_MINUTE_OF_5M_INTERVAL")
            return
        _start_window(state, interval_start, stamp, 60, payload.get("volume_state"))
    elif stamp != int(state["expected_next"]):
        _FIVE_STATE[symbol] = _empty_window()
        _set_blocker(symbol, 5, "MISSING_OR_OUT_OF_ORDER_1M_CONSTITUENT")
        return
    state["rows"].append(row)
    state["expected_next"] = stamp + 60
    if payload.get("volume_state"):
        state["volume_state"] = deepcopy(payload["volume_state"])
    with _LOCK:
        symbol_status = _symbol_status(symbol)
        symbol_status["five_minute_status"] = f"BUILDING_{len(state['rows'])}_OF_5"
        symbol_status["last_blocker"] = None
        symbol_status["five_minute_last_blocker"] = None
    if len(state["rows"]) < 5:
        return
    with _LOCK:
        worker_status = _symbol_status(symbol)
        worker_status["last_five_minute_bucket_timestamp"] = interval_start
        worker_status["last_five_minute_source_rows"] = [dict(item) for item in state["rows"]]
    if time.time() < interval_start + 300 + _LATE_1M_REVISION_GRACE_SECONDS:
        # Keep the full constituent set until the interval closes and the
        # socket's 15s late-trade acceptance window has expired.
        _set_waiting(symbol, 5, "WAITING_FOR_5M_CLOSE_AND_LATE_TICK_GRACE")
        return
    output = _aggregate_5m(symbol, state, generation)
    _FIVE_STATE[symbol] = _empty_window()
    if output is None:
        _set_blocker(symbol, 5, "INVALID_5M_CONSTITUENT_SET")
        return
    key = (symbol, interval_start)
    _PENDING_5M_PUBLICATIONS[key] = {
        "row": output, "generation": generation, "last_submit_at": 0.0,
    }
    _submit_pending_5m(key)


def _finalize_due_windows() -> None:
    """Retry complete 5m/15m constituent windows once their exchange bucket closes.

    A close-boundary race must not discard an otherwise valid constituent set.
    This worker-only retry does not touch the socket, tick path, or 1m builder.
    """
    now_epoch = time.time()
    with _LOCK:
        for symbol, state in tuple(_FIVE_STATE.items()):
            if len(state.get("rows") or []) != 5 or state.get("start") is None:
                continue
            start = int(state["start"])
            if now_epoch < start + 300 + _LATE_1M_REVISION_GRACE_SECONDS:
                continue
            output = _aggregate_5m(symbol, state, _GENERATION)
            _FIVE_STATE[symbol] = _empty_window()
            if output is None:
                _set_blocker(symbol, 5, "INVALID_5M_CONSTITUENT_SET")
                continue
            key = (symbol, start)
            _PENDING_5M_PUBLICATIONS[key] = {
                "row": output, "generation": _GENERATION, "last_submit_at": 0.0,
            }
            _submit_pending_5m(key)

        for symbol, state in tuple(_FIFTEEN_STATE.items()):
            if len(state.get("rows") or []) != 3 or state.get("start") is None:
                continue
            start = int(state["start"])
            if now_epoch < start + 900:
                continue
            output = _aggregate_15m(symbol, state, _GENERATION)
            _FIFTEEN_STATE[symbol] = _empty_window()
            if output is None:
                _set_blocker(symbol, 15, "INVALID_15M_CONSTITUENT_SET")
                continue
            key = (symbol, start)
            _PENDING_15M_PUBLICATIONS[key] = {
                "row": output, "generation": _GENERATION, "last_submit_at": 0.0,
            }
            _submit_pending_15m(key)


def _notify_output(symbol: str, minutes: int, stamp: int) -> None:
    callback = _ON_OUTPUT
    if callback is not None:
        try:
            callback(symbol, minutes, stamp)
        except Exception:
            _logger.exception("Candle aggregation output notification failed.")


def _submit_pending_5m(key) -> None:
    pending = _PENDING_5M_PUBLICATIONS.get(key)
    if not pending:
        return
    now = time.monotonic()
    if now - float(pending.get("last_submit_at") or 0) < 0.5:
        return
    pending["last_submit_at"] = now
    try:
        if _queue_publication(key[0], 5, pending["row"], pending["generation"]):
            _WAITING_5M_COMMIT[key] = pending
            _LAST_5M_POLL_REVISION.pop(key[0], None)
            _PENDING_5M_PUBLICATIONS.pop(key, None)
            with _LOCK:
                status = _symbol_status(key[0])
                status["five_minute_status"] = "QUEUED_WAITING_FOR_STORE_COMMIT"
                status["five_minute_last_blocker"] = None
        else:
            with _LOCK:
                _STATE["last_error"] = "CANDLE_STORE_5M_PUBLICATION_NOT_ACCEPTED"
                _STATE["status"] = "DEGRADED"
    except Exception as exc:
        with _LOCK:
            _STATE["last_error"] = f"5M_PUBLICATION_{type(exc).__name__}"
            _STATE["status"] = "DEGRADED"
        _logger.exception("5m Candle Store publication failed for %s.", key[0])


def _process_committed_5m(symbol: str, row: dict, generation: int) -> None:
    with _LOCK:
        _process_committed_5m_locked(symbol, row, generation)


def _process_committed_5m_locked(symbol: str, row: dict, generation: int) -> None:
    stamp = int(row["timestamp"])
    if generation != _GENERATION:
        return
    interval_start = _floor(stamp, 900)
    state = _FIFTEEN_STATE.setdefault(symbol, _empty_window())
    if state["start"] != interval_start:
        if stamp != interval_start:
            _FIFTEEN_STATE[symbol] = _empty_window()
            _set_waiting(symbol, 15, "WAITING_FOR_FIRST_5M_OF_15M_INTERVAL")
            return
        _start_window(state, interval_start, stamp, 300)
    elif stamp != int(state["expected_next"]):
        _FIFTEEN_STATE[symbol] = _empty_window()
        _set_blocker(symbol, 15, "MISSING_OR_OUT_OF_ORDER_5M_CONSTITUENT")
        return
    state["rows"].append(row)
    state["expected_next"] = stamp + 300
    with _LOCK:
        _symbol_status(symbol)["fifteen_minute_status"] = f"BUILDING_{len(state['rows'])}_OF_3"
        _symbol_status(symbol)["fifteen_minute_last_blocker"] = None
    if len(state["rows"]) < 3:
        return
    if time.time() < interval_start + 900:
        # Keep the three committed 5m rows until the exchange interval closes.
        _set_waiting(symbol, 15, "WAITING_FOR_15M_INTERVAL_CLOSE")
        return
    output = _aggregate_15m(symbol, state, generation)
    _FIFTEEN_STATE[symbol] = _empty_window()
    if output is None:
        _set_blocker(symbol, 15, "INVALID_15M_CONSTITUENT_SET")
        return
    key = (symbol, interval_start)
    _PENDING_15M_PUBLICATIONS[key] = {
        "row": output, "generation": generation, "last_submit_at": 0.0,
    }
    _submit_pending_15m(key)


def _submit_pending_15m(key) -> None:
    pending = _PENDING_15M_PUBLICATIONS.get(key)
    if not pending:
        return
    now = time.monotonic()
    if now - float(pending.get("last_submit_at") or 0) < 0.5:
        return
    pending["last_submit_at"] = now
    try:
        if _queue_publication(key[0], 15, pending["row"], pending["generation"]):
            _WAITING_15M_COMMIT[key] = pending
            _LAST_15M_POLL_REVISION.pop(key[0], None)
            _PENDING_15M_PUBLICATIONS.pop(key, None)
            with _LOCK:
                _symbol_status(key[0])["fifteen_minute_status"] = "QUEUED_WAITING_FOR_STORE_COMMIT"
                _symbol_status(key[0])["fifteen_minute_last_blocker"] = None
        else:
            with _LOCK:
                _STATE["last_error"] = "CANDLE_STORE_15M_PUBLICATION_NOT_ACCEPTED"
                _STATE["status"] = "DEGRADED"
    except Exception as exc:
        with _LOCK:
            _STATE["last_error"] = f"15M_PUBLICATION_{type(exc).__name__}"
            _STATE["status"] = "DEGRADED"
        _logger.exception("15m Candle Store publication failed for %s.", key[0])


def _poll_committed_5m() -> None:
    with _LOCK:
        _poll_committed_5m_locked()


def _poll_committed_5m_locked() -> None:
    if not _WAITING_5M_COMMIT:
        return
    from services.candle_store import read_candles, read_revision
    by_symbol = {}
    for symbol, _stamp in tuple(_WAITING_5M_COMMIT):
        by_symbol.setdefault(symbol, set()).add(_stamp)
    for symbol, stamps in by_symbol.items():
        revision = read_revision(symbol)
        if _LAST_5M_POLL_REVISION.get(symbol) != revision:
            rows = read_candles(symbol, 5, completed_only=True, limit=100)
            _LAST_5M_POLL_REVISION[symbol] = revision
            stored = {
                int(row["timestamp"]): row for row in rows
                if row.get("store_ingest_source") == "FYERS_SOCKET_CANDLE_BUILDER"
                and int(row.get("feed_generation") or 0) == _GENERATION
            }
        else:
            stored = {}
        for stamp in sorted(stamps):
            key = (symbol, stamp)
            if stamp not in stored:
                pending = _WAITING_5M_COMMIT.get(key) or {}
                if time.monotonic() - float(pending.get("last_submit_at") or 0) > 3.0:
                    _WAITING_5M_COMMIT.pop(key, None)
                    _PENDING_5M_PUBLICATIONS[key] = pending
                continue
            pending = _WAITING_5M_COMMIT.pop(key, None)
            if pending:
                with _LOCK:
                    _STATE["built_5m"] += 1
                    _STATE["last_5m_at"] = time.time()
                    status = _symbol_status(symbol)
                    status["last_5m_timestamp"] = stamp
                    status["five_minute_status"] = "COMMITTED"
                    status["five_minute_last_blocker"] = None
                    _LAST_5M_TIMESTAMP[symbol] = stamp
                _notify_output(symbol, 5, stamp)
                _process_committed_5m(symbol, stored[stamp], _GENERATION)


def _poll_committed_15m() -> None:
    with _LOCK:
        _poll_committed_15m_locked()


def _poll_committed_15m_locked() -> None:
    if not _WAITING_15M_COMMIT:
        return
    from services.candle_store import read_candles, read_revision
    by_symbol = {}
    for symbol, _stamp in tuple(_WAITING_15M_COMMIT):
        by_symbol.setdefault(symbol, set()).add(_stamp)
    for symbol, stamps in by_symbol.items():
        revision = read_revision(symbol)
        if _LAST_15M_POLL_REVISION.get(symbol) != revision:
            rows = read_candles(symbol, 15, completed_only=True, limit=100)
            _LAST_15M_POLL_REVISION[symbol] = revision
            stored = {
                int(row["timestamp"]): row for row in rows
                if row.get("store_ingest_source") == "FYERS_SOCKET_CANDLE_BUILDER"
                and int(row.get("feed_generation") or 0) == _GENERATION
            }
        else:
            stored = {}
        for stamp in sorted(stamps):
            key = (symbol, stamp)
            if stamp not in stored:
                pending = _WAITING_15M_COMMIT.get(key) or {}
                if time.monotonic() - float(pending.get("last_submit_at") or 0) > 3.0:
                    _WAITING_15M_COMMIT.pop(key, None)
                    _PENDING_15M_PUBLICATIONS[key] = pending
                continue
            pending = _WAITING_15M_COMMIT.pop(key, None)
            if pending:
                with _LOCK:
                    _STATE["built_15m"] += 1
                    _STATE["last_15m_at"] = time.time()
                    status = _symbol_status(symbol)
                    status["last_15m_timestamp"] = stamp
                    status["fifteen_minute_status"] = "COMMITTED"
                    _LAST_15M_TIMESTAMP[symbol] = stamp
                    status["last_blocker"] = None
                    status["fifteen_minute_last_blocker"] = None
                    _STATE["last_blocker"] = None
                _notify_output(symbol, 15, stamp)


def _retry_publications() -> None:
    with _LOCK:
        _retry_publications_locked()


def _retry_publications_locked() -> None:
    for key in tuple(_PENDING_5M_PUBLICATIONS):
        _submit_pending_5m(key)
    for key in tuple(_PENDING_15M_PUBLICATIONS):
        _submit_pending_15m(key)


def _reconcile_from_store() -> None:
    with _LOCK:
        _reconcile_from_store_locked()


def _reconcile_from_store_locked() -> None:
    """Recover missed queue events and worker restarts from this feed generation."""
    from services.candle_store import read_candles, read_revision
    for symbol in _SYMBOLS:
        revision = read_revision(symbol)
        if _LAST_RECONCILE_REVISION.get(symbol) == revision:
            continue
        rows = read_candles(symbol, 1, completed_only=True, limit=500)
        _LAST_RECONCILE_REVISION[symbol] = revision
        for row in sorted(rows, key=lambda item: int(item.get("timestamp") or 0)):
            if (
                row.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
                or int(row.get("feed_generation") or 0) != _GENERATION
            ):
                continue
            stamp = int(row["timestamp"])
            key = (symbol, stamp)
            if stamp in _SEEN_1M.get(symbol, {}):
                continue
            payload = {
                "symbol": symbol, "row": row,
                "volume_state": dict(row.get("five_minute_volume_observation") or {}),
                "feed_generation": _GENERATION, "submitted_at": time.time(),
            }
            if not _SUBMIT_LOCK.acquire(blocking=False):
                _LAST_RECONCILE_REVISION.pop(symbol, None)
                _OVERFLOW_EVENT.set()
                continue
            try:
                if key in _SCHEDULED:
                    continue
                _SCHEDULED.add(key)
                _SCHEDULED_FINGERPRINTS[key] = _source_fingerprint(row)
                try:
                    _QUEUE.put_nowait(payload)
                    _STATE["reconciled_1m"] += 1
                except queue.Full:
                    _SCHEDULED.discard(key)
                    _SCHEDULED_FINGERPRINTS.pop(key, None)
                    _LAST_RECONCILE_REVISION.pop(symbol, None)
                    _OVERFLOW_EVENT.set()
            finally:
                _SUBMIT_LOCK.release()


def _worker() -> None:
    with _LOCK:
        _STATE.update(status="RUNNING", worker_alive=True)
    next_reconcile = 0.0
    next_store_poll = 0.0
    while not _STOP.is_set():
        payload = None
        try:
            payload = _QUEUE.get(timeout=0.1)
        except queue.Empty:
            pass
        if payload is not None:
            key = (payload["symbol"], int(payload["row"]["timestamp"]))
            with _SUBMIT_LOCK:
                _SCHEDULED.discard(key)
                _SCHEDULED_FINGERPRINTS.pop(key, None)
            try:
                # Finalize any prior bucket whose close boundary has passed
                # before the next bucket's first event can replace its state.
                _finalize_due_windows()
                with _LOCK:
                    _STATE["dequeued_1m"] += 1
                _process_1m(payload)
            except Exception as exc:
                with _LOCK:
                    symbol = payload.get("symbol")
                    stamp = int((payload.get("row") or {}).get("timestamp") or 0)
                    if symbol and stamp:
                        bucket = _floor(stamp, 300)
                        seen = _SEEN_1M.get(symbol, {})
                        for seen_stamp in tuple(seen):
                            if _floor(seen_stamp, 300) == bucket:
                                seen.pop(seen_stamp, None)
                        _FIVE_STATE[symbol] = _empty_window()
                        _LAST_RECONCILE_REVISION.pop(symbol, None)
                    _STATE["last_error"] = f"AGGREGATION_{type(exc).__name__}"
                    _STATE["status"] = "DEGRADED"
                next_reconcile = 0.0
                _logger.exception("Event-driven candle aggregation failed.")
            finally:
                _QUEUE.task_done()
        try:
            _finalize_due_windows()
            _retry_publications()
            if time.monotonic() >= next_store_poll:
                _poll_committed_5m()
                _poll_committed_15m()
                next_store_poll = time.monotonic() + 0.25
            if time.monotonic() >= next_reconcile:
                _reconcile_from_store()
                next_reconcile = time.monotonic() + 1.0
        except Exception as exc:
            with _LOCK:
                _STATE["last_error"] = f"AGGREGATION_RECOVERY_{type(exc).__name__}"
                _STATE["status"] = "DEGRADED"
            _logger.exception("Candle aggregation recovery pass failed.")
        if _OVERFLOW_EVENT.is_set():
            _OVERFLOW_EVENT.clear()
            with _LOCK:
                _STATE["queue_overflows"] += 1
                _STATE["overflow_latched"] = True
                _STATE["last_error"] = "AGGREGATION_EVENT_HANDOFF_OVERFLOW"
                _STATE["status"] = "DEGRADED"
        with _LOCK:
            _STATE["queue_depth"] = _QUEUE.qsize()
            _STATE["pending_5m_publications"] = len(_PENDING_5M_PUBLICATIONS)
            _STATE["waiting_5m_commit"] = len(_WAITING_5M_COMMIT)
            _STATE["pending_15m_publications"] = len(_PENDING_15M_PUBLICATIONS)
            _STATE["waiting_15m_commit"] = len(_WAITING_15M_COMMIT)
            _STATE["worker_alive"] = True
            if not _STATE.get("last_error"):
                _STATE["status"] = "RUNNING"
    with _LOCK:
        _STATE.update(status="STOPPED", worker_alive=False)


def snapshot() -> dict:
    with _LOCK:
        return {
            **_STATE,
            "symbols": {
                key: {
                    **dict(value),
                    # Expose the exact 1m constituents already accepted by the
                    # sequential 5m worker. Diagnostics must not substitute
                    # Candle Store visibility for worker acceptance.
                    "five_minute_bucket_timestamp": (
                        _FIVE_STATE.get(key, {}).get("start")
                        if _FIVE_STATE.get(key, {}).get("rows")
                        else value.get("last_five_minute_bucket_timestamp")
                    ),
                    "five_minute_expected_next": (
                        _FIVE_STATE.get(key, {}).get("expected_next")
                    ),
                    "five_minute_source_rows": [
                        dict(row) for row in (
                            _FIVE_STATE.get(key, {}).get("rows")
                            or value.get("last_five_minute_source_rows") or []
                        )
                    ],
                }
                for key, value in _STATE["symbols"].items()
            },
            "queue_depth": _QUEUE.qsize(),
            "pending_5m_publications": len(_PENDING_5M_PUBLICATIONS),
            "waiting_5m_commit": len(_WAITING_5M_COMMIT),
            "pending_15m_publications": len(_PENDING_15M_PUBLICATIONS),
            "waiting_15m_commit": len(_WAITING_15M_COMMIT),
            "worker_alive": bool(_THREAD is not None and _THREAD.is_alive()),
            "mode": "EVENT_DRIVEN_SEQUENTIAL",
            "five_minute_source": "COMPLETED_1M_EVENTS",
            "fifteen_minute_source": "COMMITTED_COMPLETED_5M_CANDLE_STORE_ROWS",
            "store_lock_in_construction_path": False,
        }
