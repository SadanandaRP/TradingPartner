"""Canonical completed-candle store.

Only the protected candle-builder publication hook may write to this service.
Every consumer receives detached copies through read-only query functions.
The store worker owns mutation, indexing, deduplication and correction handling;
publication from the candle builder is bounded and non-blocking.
"""
from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
import logging
import queue
import threading
import time
from typing import Iterable

_logger = logging.getLogger("tradingpartner.candle_store")
_TIMEFRAMES = (1, 5, 15)
_MAX_ROWS_PER_SERIES = 1200
_PUBLISH_QUEUE = queue.Queue(maxsize=8192)
_STOP = threading.Event()
_THREAD = None
_LOCK = threading.RLock()
_ROWS: dict[tuple[str, int], OrderedDict[int, dict]] = {}
_SERIES_GENERATIONS: dict[tuple[str, int], int] = {}
_STATE = {
    "status": "STOPPED",
    "worker_alive": False,
    "published_batches": 0,
    "published_rows": 0,
    "inserted_rows": 0,
    "corrected_rows": 0,
    "duplicate_rows": 0,
    "rejected_rows": 0,
    "processed_batches": 0,
    "queue_drops": 0,
    "queue_depth": 0,
    "last_publish_at": None,
    "last_processed_at": None,
    "last_error": None,
    "overflow_latched": False,
    "overflow_since": None,
}


def start_worker() -> dict:
    """Start the single store writer. Safe to call repeatedly."""
    global _THREAD
    with _LOCK:
        if _THREAD is not None and _THREAD.is_alive():
            _STATE["worker_alive"] = True
            return _state_copy_unlocked()
        _STOP.clear()
        _THREAD = threading.Thread(
            target=_writer_worker, name="candle-store-writer", daemon=True,
        )
        _THREAD.start()
        _STATE.update(status="RUNNING", worker_alive=True, last_error=None)
        return _state_copy_unlocked()


def stop_worker(timeout: float = 2.0) -> dict:
    """Stop the store writer without blocking the caller indefinitely."""
    _STOP.set()
    thread = _THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=max(0.0, float(timeout)))
    with _LOCK:
        _STATE["worker_alive"] = bool(thread is not None and thread.is_alive())
        _STATE["status"] = "STOPPED" if not _STATE["worker_alive"] else "STOPPING"
        return _state_copy_unlocked()


def publish_completed_from_builder(
    symbol: str, timeframe_minutes: int, rows: Iterable[dict], *,
    feed_generation: int = 0,
) -> bool:
    """Non-blocking producer boundary; call only after candle construction.

    This is intentionally the only write-facing API. It accepts detached,
    completed rows and never reads or locks the socket's candle cache.
    """
    if _STOP.is_set() or timeframe_minutes not in _TIMEFRAMES:
        return False
    now = time.time()
    detached = []
    rejected = 0
    for source in rows or ():
        if not isinstance(source, dict):
            rejected += 1
            continue
        try:
            stamp = int(source["timestamp"])
            if (source.get("complete") is not True
                    or stamp + timeframe_minutes * 60 > now):
                continue
            row = deepcopy(source)
            row["timestamp"] = stamp
            detached.append(row)
        except (KeyError, TypeError, ValueError, OverflowError):
            rejected += 1
    if not detached:
        if rejected:
            with _LOCK:
                _STATE["rejected_rows"] += rejected
        return True
    payload = (
        str(symbol), int(timeframe_minutes), tuple(detached),
        int(feed_generation or 0), now, rejected,
    )
    try:
        _PUBLISH_QUEUE.put_nowait(payload)
    except queue.Full:
        with _LOCK:
            _STATE["queue_drops"] += len(detached)
            _STATE["overflow_latched"] = True
            _STATE["overflow_since"] = _STATE["overflow_since"] or now
            _STATE["status"] = "DEGRADED"
            _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
        return False
    with _LOCK:
        _STATE["published_batches"] += 1
        _STATE["published_rows"] += len(detached)
        _STATE["rejected_rows"] += rejected
        _STATE["last_publish_at"] = now
        _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
    return True


def _writer_worker() -> None:
    while not _STOP.is_set():
        try:
            payload = _PUBLISH_QUEUE.get(timeout=0.25)
        except queue.Empty:
            with _LOCK:
                _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
                _STATE["worker_alive"] = True
            continue
        try:
            symbol, minutes, rows, feed_generation, published_at, rejected = payload
            key = (symbol, minutes)
            inserted = corrected = duplicates = 0
            with _LOCK:
                series = _ROWS.setdefault(key, OrderedDict())
                for row in rows:
                    stamp = int(row["timestamp"])
                    previous = series.get(stamp)
                    if previous is None:
                        inserted += 1
                    elif previous == row:
                        duplicates += 1
                        continue
                    else:
                        corrected += 1
                    series[stamp] = row
                    _SERIES_GENERATIONS[key] = max(
                        int(_SERIES_GENERATIONS.get(key, 0)),
                        int(feed_generation),
                    )
                # Keep chronological ordering and bounded memory per series.
                if series:
                    ordered = sorted(series.items(), key=lambda item: item[0])
                    if len(ordered) > _MAX_ROWS_PER_SERIES:
                        ordered = ordered[-_MAX_ROWS_PER_SERIES:]
                    _ROWS[key] = OrderedDict(ordered)
                _STATE["inserted_rows"] += inserted
                _STATE["corrected_rows"] += corrected
                _STATE["duplicate_rows"] += duplicates
                _STATE["rejected_rows"] += rejected
                _STATE["processed_batches"] += 1
                _STATE["last_processed_at"] = time.time()
                _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
                _STATE["worker_alive"] = True
                if not _STATE["overflow_latched"]:
                    _STATE["status"] = "RUNNING"
        except Exception as exc:
            with _LOCK:
                _STATE["last_error"] = type(exc).__name__
                _STATE["status"] = "DEGRADED"
            _logger.exception("Candle Store writer failed.")
        finally:
            _PUBLISH_QUEUE.task_done()


def read_candles(
    symbol: str, timeframe_minutes: int, *, completed_only: bool = True,
    now_epoch: float | None = None, limit: int | None = None,
) -> list[dict]:
    """Read a detached, chronologically ordered candle series."""
    if timeframe_minutes not in _TIMEFRAMES:
        raise ValueError("Candle Store supports only 1m, 5m and 15m series.")
    now = time.time() if now_epoch is None else float(now_epoch)
    with _LOCK:
        rows = list(_ROWS.get((str(symbol), timeframe_minutes), {}).values())
        generation = int(_SERIES_GENERATIONS.get((str(symbol), timeframe_minutes), 0))
        copied = deepcopy(rows)
    if completed_only:
        copied = [
            row for row in copied
            if row.get("complete") is True
            and int(row.get("timestamp", 0)) + timeframe_minutes * 60 <= now
        ]
    copied.sort(key=lambda row: int(row["timestamp"]))
    if limit is not None:
        copied = copied[-max(0, int(limit)):]
    return copied


def read_bundle(symbol: str, *, now_epoch: float | None = None) -> dict:
    """Read a detached, consistent 1m/5m/15m bundle for one symbol."""
    now = time.time() if now_epoch is None else float(now_epoch)
    with _LOCK:
        result = {}
        for minutes in _TIMEFRAMES:
            rows = deepcopy(list(_ROWS.get((str(symbol), minutes), {}).values()))
            rows.sort(key=lambda row: int(row["timestamp"]))
            result[f"{minutes}m"] = [
                row for row in rows
                if row.get("complete") is True
                and int(row.get("timestamp", 0)) + minutes * 60 <= now
            ]
            result[f"{minutes}m_forming"] = [
                row for row in rows
                if int(row.get("timestamp", 0)) + minutes * 60 > now
            ]
            result[f"{minutes}m_generation"] = int(
                _SERIES_GENERATIONS.get((str(symbol), minutes), 0)
            )
        result["store_status"] = _STATE["status"]
        result["overflow_latched"] = _STATE["overflow_latched"]
    return result


def diagnostics(*, expected_symbols: Iterable[str] = (), now_epoch: float | None = None) -> dict:
    """Read-only store health and per-symbol candle coverage summary."""
    now = time.time() if now_epoch is None else float(now_epoch)
    expected = list(dict.fromkeys(str(symbol) for symbol in expected_symbols))
    with _LOCK:
        series_copy = {
            key: deepcopy(list(rows.values())) for key, rows in _ROWS.items()
        }
        state = _state_copy_unlocked()
    per_symbol = {}
    for symbol in expected or sorted({key[0] for key in series_copy}):
        frames = {}
        for minutes in _TIMEFRAMES:
            rows = series_copy.get((symbol, minutes), [])
            completed = [
                row for row in rows
                if row.get("complete") is True
                and int(row.get("timestamp", 0)) + minutes * 60 <= now
            ]
            latest = max(completed, key=lambda row: int(row["timestamp"])) if completed else None
            frames[f"{minutes}m"] = {
                "stored_rows": len(rows),
                "completed_rows": len(completed),
                "latest_completed_timestamp": latest.get("timestamp") if latest else None,
                "latest_completed_age_seconds": (
                    round(now - (int(latest["timestamp"]) + minutes * 60), 3)
                    if latest else None
                ),
                "source": latest.get("source") if latest else None,
            }
        per_symbol[symbol] = frames
    status = "DEGRADED" if state["overflow_latched"] or state["last_error"] else state["status"]
    return {
        **state,
        "status": status,
        "symbols_expected": len(expected),
        "symbols_with_1m": sum(1 for row in per_symbol.values() if row["1m"]["completed_rows"]),
        "symbols_with_5m": sum(1 for row in per_symbol.values() if row["5m"]["completed_rows"]),
        "symbols_with_15m": sum(1 for row in per_symbol.values() if row["15m"]["completed_rows"]),
        "per_symbol": per_symbol,
        "read_only": True,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _state_copy_unlocked() -> dict:
    return {
        **_STATE,
        "queue_depth": _PUBLISH_QUEUE.qsize(),
        "worker_alive": bool(_THREAD is not None and _THREAD.is_alive()),
        "read_only": True,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }
