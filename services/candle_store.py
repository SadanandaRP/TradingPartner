"""Canonical completed-candle store.

The store is the only downstream candle read model. Mutations are serialized by
its private writer thread. Producers have two bounded non-blocking publication
APIs (live builder and validated FYERS history); every consumer receives
detached read-only copies. Socket callbacks and candle construction never wait
for the store lock or writer.
"""
from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
import logging
import math
import queue
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Iterable

_logger = logging.getLogger("tradingpartner.candle_store")
_IST = ZoneInfo("Asia/Kolkata")
_TIMEFRAMES = (1, 5, 15)
_MAX_ROWS_PER_SERIES = 3000
_PUBLISH_QUEUE = queue.Queue(maxsize=8192)
_STOP = threading.Event()
_THREAD = None
_LOCK = threading.RLock()
_QUEUE_OVERFLOW_EVENT = threading.Event()
_ROWS: dict[tuple[str, int], OrderedDict[int, dict]] = {}
_QUALITY_COUNTS: dict[tuple[str, int], dict] = {}
_SERIES_GENERATIONS: dict[tuple[str, int], int] = {}
_SYMBOL_FEED_GENERATIONS: dict[str, int] = {}
_SYMBOL_REVISIONS: dict[str, int] = {}
# Immutable publication receipts are assigned without a producer-side lock.
# The writer acknowledges the same batch token after its store transaction.
_PUBLICATION_SUBMITTED: dict[tuple[str, int, str], dict] = {}
_PUBLICATION_PROCESSED: dict[tuple[str, int, str], dict] = {}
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
    "last_ingest_source": None,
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
            target=_writer_worker, name="TradingPartnerCandleStoreWriter",
            daemon=True,
        )
        _THREAD.start()
        _STATE.update(status="RUNNING", worker_alive=True, last_error=None)
        return _state_copy_unlocked()


def stop_worker(timeout: float = 2.0) -> dict:
    """Stop the store writer after producers have been stopped."""
    _STOP.set()
    thread = _THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=max(0.0, float(timeout)))
    with _LOCK:
        _STATE["worker_alive"] = bool(thread is not None and thread.is_alive())
        _STATE["status"] = "STOPPING" if _STATE["worker_alive"] else "STOPPED"
        return _state_copy_unlocked()


def publish_completed_from_builder(
    symbol: str, timeframe_minutes: int, rows: Iterable[dict], *,
    feed_generation: int = 0, replace_buckets: Iterable[int] = (),
) -> bool:
    """Publish detached-by-contract completed live-builder rows without waiting.

    The caller must not mutate a row after publication. The store writer makes
    its own copy. This function never acquires a store or socket lock.
    """
    return _publish(
        symbol, timeframe_minutes, rows, feed_generation=feed_generation,
        source="FYERS_SOCKET_CANDLE_BUILDER",
        replace_buckets=replace_buckets,
    )


def publish_completed_from_history(
    symbol: str, timeframe_minutes: int, rows: Iterable[dict], *,
    feed_generation: int = 0,
) -> bool:
    """Queue validated provider history as a separately-provenanced source.

    This is the only history-ingestion API. History can warm indicators but
    cannot be represented as a socket observation or satisfy live readiness.
    """
    if timeframe_minutes not in (5, 15):
        return False
    # History is not on the live producer path, so validate its full rows before
    # accepting the asynchronous batch. The writer repeats validation at commit.
    now = time.time()
    validated_rows = []
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        validated = _valid_row(
            row, timeframe_minutes, now, "FYERS_HISTORY_BOOTSTRAP",
        )
        if validated is not None:
            validated_rows.append(validated)
    if not validated_rows:
        return False
    return _publish(
        symbol, timeframe_minutes, validated_rows, feed_generation=feed_generation,
        source="FYERS_HISTORY_BOOTSTRAP",
    )


def _publish(
    symbol: str, timeframe_minutes: int, rows: Iterable[dict], *,
    feed_generation: int, source: str, replace_buckets: Iterable[int] = (),
) -> bool:
    if timeframe_minutes not in _TIMEFRAMES:
        return False
    if _STOP.is_set() or _THREAD is None or not _THREAD.is_alive():
        if source == "FYERS_SOCKET_CANDLE_BUILDER":
            attempted = tuple(row for row in (rows or ()) if isinstance(row, dict))
            attempted_stamps = []
            for row in attempted:
                try:
                    attempted_stamps.append(int(row["timestamp"]))
                except (KeyError, TypeError, ValueError, OverflowError):
                    continue
            attempted_at = time.time()
            receipt_key = (str(symbol), int(timeframe_minutes), source)
            _PUBLICATION_SUBMITTED[receipt_key] = {
                "publication_id": f"{symbol}:{timeframe_minutes}:{time.time_ns()}",
                "source": source, "feed_generation": int(feed_generation or 0),
                "submitted_at": attempted_at,
                "latest_output_timestamp": max(attempted_stamps, default=None),
                "row_count": len(attempted), "status": "STORE_NOT_RUNNING",
            }
        return False
    now = time.time()
    accepted = []
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        try:
            stamp = int(row["timestamp"])
            if stamp > 0 and stamp % (timeframe_minutes * 60) == 0:
                if source == "FYERS_HISTORY_BOOTSTRAP" or (
                    row.get("complete") is True
                    and stamp + timeframe_minutes * 60 <= now
                ):
                    accepted.append(dict(row))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    try:
        replacements = tuple(int(stamp) for stamp in (replace_buckets or ()))
    except (TypeError, ValueError, OverflowError):
        replacements = ()
    if not accepted and not replacements:
        return True
    symbol_key = str(symbol)
    timeframe = int(timeframe_minutes)
    latest_timestamp = max(
        (int(row["timestamp"]) for row in accepted), default=None,
    )
    publication_id = f"{symbol_key}:{timeframe}:{int(feed_generation or 0)}:{time.time_ns()}"
    receipt = {
        "publication_id": publication_id,
        "source": source,
        "feed_generation": int(feed_generation or 0),
        "submitted_at": now,
        "latest_output_timestamp": latest_timestamp,
        "row_count": len(accepted),
        "status": "QUEUED",
    }
    # Keep the receipt immutable and update it by one dictionary assignment.
    # No store lock, socket lock, or blocking operation is used by producers.
    for row in accepted:
        row["store_publication_id"] = publication_id
        row["store_published_at"] = now
    receipt_key = (symbol_key, timeframe, source)
    _PUBLICATION_SUBMITTED[receipt_key] = receipt
    payload = (
        symbol_key, timeframe, tuple(accepted),
        int(feed_generation or 0), now, source, replacements, publication_id,
    )
    try:
        _PUBLISH_QUEUE.put_nowait(payload)
        return True
    except queue.Full:
        if _PUBLICATION_SUBMITTED.get(receipt_key, {}).get("publication_id") == publication_id:
            _PUBLICATION_SUBMITTED[receipt_key] = {
                **receipt, "status": "QUEUE_REJECTED",
            }
        # Event.set is independent of the store lock. A dropped batch remains a
        # permanent readiness blocker until the feed is rebuilt/reconciled.
        _QUEUE_OVERFLOW_EVENT.set()
        return False


def _price_is_valid(row: dict) -> bool:
    try:
        raw_prices = [row[field] for field in ("open", "high", "low", "close")]
        if any(isinstance(value, bool) for value in raw_prices):
            return False
        op, high, low, close = [float(value) for value in raw_prices]
        return (
            all(math.isfinite(value) for value in (op, high, low, close))
            and min(op, high, low, close) > 0
            and high >= max(op, close, low)
            and low <= min(op, close, high)
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _same_candle_payload(left: dict, right: dict) -> bool:
    """Compare candle content without treating publication receipts as corrections."""
    receipt_fields = {
        "store_publication_id", "store_published_at", "store_ingested_at",
    }
    return (
        {key: value for key, value in left.items() if key not in receipt_fields}
        == {key: value for key, value in right.items() if key not in receipt_fields}
    )


def _valid_row(source_row: dict, minutes: int, now: float, source: str):
    try:
        raw_stamp = source_row["timestamp"]
        raw_values = [source_row[key] for key in
                      ("open", "high", "low", "close", "volume")]
        if (isinstance(raw_stamp, bool)
                or any(isinstance(value, bool) for value in raw_values)):
            return None
        numeric_stamp = float(raw_stamp)
        if not math.isfinite(numeric_stamp) or not numeric_stamp.is_integer():
            return None
        stamp = int(numeric_stamp)
        values = [float(value) for value in raw_values]
        op, high, low, close, volume = values
        if (stamp <= 0 or stamp % (minutes * 60)
                or stamp + minutes * 60 > now
                or not all(math.isfinite(value) for value in values)
                or min(op, high, low, close) <= 0 or volume < 0
                or not volume.is_integer()
                or high < max(op, close, low) or low > min(op, close, high)):
            return None
        if source == "FYERS_SOCKET_CANDLE_BUILDER":
            if (source_row.get("complete") is not True
                    or stamp + minutes * 60 > now):
                return None
        row = deepcopy(source_row)
        row["timestamp"] = stamp
        row["complete"] = True
        row["store_ingest_source"] = source
        if source == "FYERS_HISTORY_BOOTSTRAP":
            row["source"] = "FYERS_HISTORY_BOOTSTRAP"
            row["strategy_source"] = "FYERS_HISTORY_BOOTSTRAP"
            row["all_constituents_socket_observed"] = False
        return row
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _writer_worker() -> None:
    with _LOCK:
        _STATE.update(status="RUNNING", worker_alive=True)
    while not _STOP.is_set() or not _PUBLISH_QUEUE.empty():
        if _QUEUE_OVERFLOW_EVENT.is_set():
            with _LOCK:
                _STATE["queue_drops"] += 1
                _STATE["overflow_latched"] = True
                _STATE["overflow_since"] = _STATE["overflow_since"] or time.time()
                _STATE["status"] = "DEGRADED"
                _QUEUE_OVERFLOW_EVENT.clear()
        try:
            payload = _PUBLISH_QUEUE.get(timeout=0.25)
        except queue.Empty:
            with _LOCK:
                _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
                _STATE["worker_alive"] = True
            continue
        try:
            symbol, minutes, rows, feed_generation, published_at, source, replacements, publication_id = payload
            key = (symbol, minutes)
            inserted = corrected = duplicates = rejected = 0
            now = time.time()
            valid_rows = []
            for source_row in rows:
                row = _valid_row(source_row, minutes, now, source)
                if row is None:
                    rejected += 1
                else:
                    row["store_ingested_at"] = now
                    valid_rows.append(row)
            with _LOCK:
                series = _ROWS.setdefault(key, OrderedDict())
                # A newer live-feed generation invalidates all old same-session
                # socket rows for this symbol across 1m/5m/15m in one writer
                # transaction, while preserving historical warm-up rows.
                previous_generation = int(_SYMBOL_FEED_GENERATIONS.get(symbol, 0))
                stale_socket_generation = (
                    source == "FYERS_SOCKET_CANDLE_BUILDER"
                    and int(feed_generation) < previous_generation
                )
                if stale_socket_generation:
                    # A delayed publication from a disconnected socket must
                    # never mutate the active generation's canonical series.
                    # Reject both rows and bucket replacements atomically.
                    rejected += len(valid_rows)
                    valid_rows = []
                    replacements = ()
                if (source == "FYERS_SOCKET_CANDLE_BUILDER"
                        and int(feed_generation) > previous_generation):
                    today = datetime.fromtimestamp(now, _IST).date()
                    for series_key, existing_rows in tuple(_ROWS.items()):
                        if series_key[0] != symbol:
                            continue
                        _ROWS[series_key] = OrderedDict(
                            (stamp, existing_row)
                            for stamp, existing_row in existing_rows.items()
                            if not (
                                existing_row.get("store_ingest_source") == "FYERS_SOCKET_CANDLE_BUILDER"
                                and datetime.fromtimestamp(int(stamp), _IST).date() == today
                            )
                        )
                        retained_rows = _ROWS[series_key]
                        valid_prices = sum(
                            1 for retained_row in retained_rows.values()
                            if _price_is_valid(retained_row)
                        )
                        _QUALITY_COUNTS[series_key] = {
                            "VALID": valid_prices,
                            "INVALID": max(0, len(retained_rows) - valid_prices),
                        }
                    series = _ROWS.setdefault(key, OrderedDict())
                    _SYMBOL_FEED_GENERATIONS[symbol] = int(feed_generation)
                # A builder rebuild replaces only the affected buckets. History
                # can never erase or overwrite a socket-built row.
                for stamp in replacements:
                    previous = series.get(stamp)
                    if previous is not None and previous.get("store_ingest_source") == "FYERS_SOCKET_CANDLE_BUILDER":
                        series.pop(stamp, None)
                for row in valid_rows:
                    stamp = int(row["timestamp"])
                    previous = series.get(stamp)
                    if previous is not None:
                        previous_source = previous.get("store_ingest_source")
                        if (source == "FYERS_HISTORY_BOOTSTRAP"
                                and previous_source == "FYERS_SOCKET_CANDLE_BUILDER"):
                            duplicates += 1
                            continue
                        if _same_candle_payload(previous, row):
                            # Refresh only receipt metadata; unchanged OHLCV and
                            # construction evidence remains a duplicate, not a correction.
                            for field in (
                                "store_publication_id", "store_published_at",
                                "store_ingested_at",
                            ):
                                previous[field] = row.get(field)
                            duplicates += 1
                            continue
                        corrected += 1
                    else:
                        inserted += 1
                    series[stamp] = row
                if series:
                    ordered = sorted(series.items(), key=lambda item: item[0])
                    _ROWS[key] = OrderedDict(ordered[-_MAX_ROWS_PER_SERIES:])
                    series = _ROWS[key]
                valid_prices = sum(1 for row in series.values() if _price_is_valid(row))
                _QUALITY_COUNTS[key] = {
                    "VALID": valid_prices,
                    "INVALID": max(0, len(series) - valid_prices),
                }
                _SERIES_GENERATIONS[key] = max(
                    int(_SERIES_GENERATIONS.get(key, 0)), int(feed_generation),
                )
                _SYMBOL_REVISIONS[symbol] = int(_SYMBOL_REVISIONS.get(symbol, 0)) + 1
                _STATE["published_batches"] += 1
                _STATE["published_rows"] += len(rows)
                _STATE["inserted_rows"] += inserted
                _STATE["corrected_rows"] += corrected
                _STATE["duplicate_rows"] += duplicates
                _STATE["rejected_rows"] += rejected
                _STATE["processed_batches"] += 1
                _STATE["last_publish_at"] = published_at
                _STATE["last_processed_at"] = now
                _STATE["last_ingest_source"] = source
                _STATE["queue_depth"] = _PUBLISH_QUEUE.qsize()
                receipt_key = (symbol, minutes, source)
                submitted = _PUBLICATION_SUBMITTED.get(receipt_key) or {}
                stored_output_timestamp = max(
                    (
                        int(row["timestamp"])
                        for row in valid_rows
                        if (series.get(int(row["timestamp"])) or {}).get("store_ingest_source") == source
                    ),
                    default=None,
                )
                if submitted.get("publication_id") == publication_id:
                    if stale_socket_generation:
                        receipt_status = "STALE_GENERATION"
                    elif rejected and not (inserted or corrected or duplicates or replacements):
                        receipt_status = "REJECTED"
                    elif rejected:
                        receipt_status = "PARTIAL"
                    else:
                        receipt_status = "STORED"
                    _PUBLICATION_PROCESSED[receipt_key] = {
                        **submitted,
                        "status": receipt_status,
                        "processed_at": now,
                        "stored_output_timestamp": stored_output_timestamp,
                        "inserted_rows": inserted,
                        "corrected_rows": corrected, "duplicate_rows": duplicates,
                        "rejected_rows": rejected,
                    }
                _STATE["worker_alive"] = True
                if not _STATE["overflow_latched"] and not _STATE["last_error"]:
                    _STATE["status"] = "RUNNING"
        except Exception as exc:
            with _LOCK:
                _STATE["last_error"] = type(exc).__name__
                _STATE["status"] = "DEGRADED"
            _logger.exception("Candle Store writer failed.")
        finally:
            _PUBLISH_QUEUE.task_done()
    with _LOCK:
        _STATE["worker_alive"] = False
        _STATE["status"] = "STOPPED"


def read_candles(
    symbol: str, timeframe_minutes: int, *, completed_only: bool = True,
    now_epoch: float | None = None, limit: int | None = None,
) -> list[dict]:
    """Read a detached, chronologically ordered candle series (read-only)."""
    if timeframe_minutes not in _TIMEFRAMES:
        raise ValueError("Candle Store supports only 1m, 5m and 15m series.")
    now = time.time() if now_epoch is None else float(now_epoch)
    with _LOCK:
        stored = list(_ROWS.get((str(symbol), timeframe_minutes), {}).values())
        if limit is not None:
            count = max(0, int(limit))
            stored = stored[-count:] if count else []
        copied = deepcopy(stored)
    if completed_only:
        copied = [
            row for row in copied
            if row.get("complete") is True
            and int(row.get("timestamp", 0)) + timeframe_minutes * 60 <= now
        ]
    copied.sort(key=lambda row: int(row["timestamp"]))
    return copied


def read_bundle(
    symbol: str, *, now_epoch: float | None = None,
    timeframes: Iterable[int] = _TIMEFRAMES,
) -> dict:
    """Read one detached, consistent completed bundle for selected timeframes."""
    selected = tuple(dict.fromkeys(int(value) for value in timeframes))
    if not selected or any(value not in _TIMEFRAMES for value in selected):
        raise ValueError("Candle Store bundles support only 1m, 5m and 15m series.")
    now = time.time() if now_epoch is None else float(now_epoch)
    with _LOCK:
        result = {}
        for minutes in selected:
            rows = deepcopy(list(_ROWS.get((str(symbol), minutes), {}).values()))
            rows.sort(key=lambda row: int(row["timestamp"]))
            result[f"{minutes}m"] = [
                row for row in rows
                if row.get("complete") is True
                and int(row.get("timestamp", 0)) + minutes * 60 <= now
            ]
            result[f"{minutes}m_forming"] = []
            result[f"{minutes}m_generation"] = int(
                _SERIES_GENERATIONS.get((str(symbol), minutes), 0)
            )
        result["store_status"] = _STATE["status"]
        result["store_worker_alive"] = bool(_THREAD is not None and _THREAD.is_alive())
        result["store_queue_depth"] = _PUBLISH_QUEUE.qsize()
        result["store_last_error"] = _STATE["last_error"]
        result["overflow_latched"] = bool(_STATE["overflow_latched"])
        result["store_revision"] = int(_SYMBOL_REVISIONS.get(str(symbol), 0))
        # The writer advances this only when it accepts a newer live socket
        # feed generation for this symbol. Consumers can reject otherwise
        # internally-consistent candles left over from an older connection.
        result["active_feed_generation"] = int(_SYMBOL_FEED_GENERATIONS.get(str(symbol), 0))
    return result


def known_symbols() -> list[str]:
    """Return symbols currently represented in the store (read-only)."""
    with _LOCK:
        return sorted({symbol for symbol, _minutes in _ROWS})


def read_revision(symbol: str) -> int:
    """Return the current per-symbol revision without copying candle rows."""
    with _LOCK:
        return int(_SYMBOL_REVISIONS.get(str(symbol), 0))


def health() -> dict:
    """Return lightweight read-only writer health without candle-row copies."""
    with _LOCK:
        return _state_copy_unlocked()


def publication_status(
    symbol: str, timeframe_minutes: int,
    source: str = "FYERS_HISTORY_BOOTSTRAP",
) -> dict:
    """Return the latest submitted/committed receipt for one publication stream."""
    key = (str(symbol), int(timeframe_minutes), str(source))
    with _LOCK:
        submitted = dict(_PUBLICATION_SUBMITTED.get(key) or {})
        processed = dict(_PUBLICATION_PROCESSED.get(key) or {})
    publication_id = submitted.get("publication_id")
    if not publication_id:
        return {"status": "NOT_SUBMITTED", "submitted": None, "processed": None}
    if processed.get("publication_id") != publication_id:
        processed = {}
    return {
        "status": processed.get("status") or submitted.get("status") or "QUEUED",
        "submitted": submitted,
        "processed": processed or None,
        "publication_id": publication_id,
    }


def diagnostics(*, expected_symbols: Iterable[str] = (), now_epoch: float | None = None) -> dict:
    """Read-only store health, provenance, coverage and latest-candle diagnostics."""
    now = time.time() if now_epoch is None else float(now_epoch)
    expected = list(dict.fromkeys(str(symbol) for symbol in expected_symbols))
    with _LOCK:
        state = _state_copy_unlocked()
        symbols = expected or sorted({key[0] for key in _ROWS})
        per_symbol = {}
        today = datetime.fromtimestamp(now, _IST).date()
        for symbol in symbols:
            frames = {}
            for minutes in _TIMEFRAMES:
                series = _ROWS.get((symbol, minutes), OrderedDict())
                rows = series.values()
                # All rows enter through the writer as completed, closed candles.
                # Keep diagnostics allocation-light while holding the writer lock.
                latest = next((
                    series[stamp] for stamp in reversed(series)
                    if series[stamp].get("complete") is True
                    and int(series[stamp].get("timestamp", 0)) + minutes * 60 <= now
                ), None)
                completed_count = 0
                socket_count = 0
                history_count = 0
                socket_latest = None
                socket_earliest = None
                history_latest = None
                history_current_count = 0
                history_current_latest = None
                for row in rows:
                    if (
                        row.get("complete") is not True
                        or int(row.get("timestamp", 0)) + minutes * 60 > now
                    ):
                        continue
                    completed_count += 1
                    source = row.get("store_ingest_source")
                    if source == "FYERS_SOCKET_CANDLE_BUILDER":
                        socket_count += 1
                        socket_latest = row
                        # Boundary audit compares bootstrap history with the
                        # current NSE session's live construction, not stale socket
                        # rows retained from earlier sessions.
                        row_date = datetime.fromtimestamp(int(row.get("timestamp", 0)), _IST).date()
                        if row_date == today and (
                            socket_earliest is None
                            or int(row.get("timestamp", 0)) < int(socket_earliest.get("timestamp", 0))
                        ):
                            socket_earliest = row
                    elif source == "FYERS_HISTORY_BOOTSTRAP":
                        history_count += 1
                        history_latest = row
                        if datetime.fromtimestamp(int(row["timestamp"]), _IST).date() == today:
                            history_current_count += 1
                            history_current_latest = row
                price_counts = dict(_QUALITY_COUNTS.get((symbol, minutes)) or {"VALID": 0, "INVALID": 0})
                frames[f"{minutes}m"] = {
                    "feed_generation": int(_SERIES_GENERATIONS.get((symbol, minutes), 0)),
                    "stored_rows": len(series),
                    "completed_candles": completed_count,
                    "price_quality_counts": price_counts,
                    "latest_row": deepcopy(latest) if latest else None,
                    "publication_status": {
                        "submitted": deepcopy(_PUBLICATION_SUBMITTED.get((symbol, minutes, "FYERS_SOCKET_CANDLE_BUILDER"))),
                        "processed": deepcopy(_PUBLICATION_PROCESSED.get((symbol, minutes, "FYERS_SOCKET_CANDLE_BUILDER"))),
                    },
                    "socket_latest_row": deepcopy(socket_latest) if socket_latest else None,
                    "socket_completed_candles": socket_count,
                    "history_completed_candles": history_count,
                    "latest_completed_timestamp": latest.get("timestamp") if latest else None,
                    "latest_completed_age_seconds": (
                        round(now - (int(latest["timestamp"]) + minutes * 60), 3)
                        if latest else None
                    ),
                    "latest_source": latest.get("source") if latest else None,
                    "latest_ingest_source": latest.get("store_ingest_source") if latest else None,
                    "all_constituents_socket_observed": bool(
                        latest and latest.get("all_constituents_socket_observed") is True
                    ),
                    "latest_quality": deepcopy(latest.get("quality")) if latest else None,
                    "socket_earliest_completed_timestamp": socket_earliest.get("timestamp") if socket_earliest else None,
                    "socket_latest_completed_timestamp": socket_latest.get("timestamp") if socket_latest else None,
                    "socket_latest_completed_age_seconds": (
                        round(now - (int(socket_latest["timestamp"]) + minutes * 60), 3)
                        if socket_latest else None
                    ),
                    "socket_latest_all_constituents_observed": bool(
                        socket_latest and (
                            socket_latest.get("all_constituents_socket_observed") is True
                            if minutes > 1 else socket_latest.get("source") == "FYERS_SOCKET_1M"
                            and int(socket_latest.get("ticks") or 0) > 0
                        )
                    ),
                    "socket_latest_constituents": deepcopy(
                        socket_latest.get("constituent_diagnostics") or []
                    ) if socket_latest else [],
                    "history_latest_completed_timestamp": history_latest.get("timestamp") if history_latest else None,
                    "history_latest_timestamp_source": history_latest.get("timestamp_source") if history_latest else None,
                    "history_latest_completed_age_seconds": (
                        round(now - (int(history_latest["timestamp"]) + minutes * 60), 3)
                        if history_latest else None
                    ),
                    "history_current_session_completed_candles": history_current_count,
                    "history_current_session_latest_timestamp": (
                        history_current_latest.get("timestamp") if history_current_latest else None
                    ),
                    "history_current_session_latest_age_seconds": (
                        round(now - (int(history_current_latest["timestamp"]) + minutes * 60), 3)
                        if history_current_latest else None
                    ),
                    "history_current_session_latest_constituent_count": (
                        int(history_current_latest.get("constituent_count") or 0)
                        if history_current_latest else 0
                    ),
                }
            per_symbol[symbol] = frames
    status = "DEGRADED" if state["overflow_latched"] or state["last_error"] else state["status"]
    return {
        **state,
        "status": status,
        "symbols_expected": len(expected),
        "symbols_with_1m": sum(1 for row in per_symbol.values() if row["1m"]["completed_candles"]),
        "symbols_with_5m": sum(1 for row in per_symbol.values() if row["5m"]["completed_candles"]),
        "symbols_with_15m": sum(1 for row in per_symbol.values() if row["15m"]["completed_candles"]),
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
