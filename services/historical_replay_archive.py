"""Permanent, replay-only archive of observed FYERS OHLCV candles.

This archive is deliberately separate from scanner caches, Candle Store,
Quote Snapshot Store, and all live market-data/execution paths. It stores
observations append-only: identical observations deduplicate, while conflicting
revisions remain side-by-side and are quarantined by readers.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import sqlite3
import time as clock
from contextlib import contextmanager
from pathlib import Path
from zoneinfo import ZoneInfo

from core.config import settings
from services.market_data import canonical_symbol

IST = ZoneInfo("Asia/Kolkata")
_TABLE = "historical_replay_archive_observations"
_FIELDS = ("open", "high", "low", "close", "volume")
_ARCHIVE_PATH = Path(settings.database_path).parent / "historical_replay_archive.sqlite3"


@contextmanager
def _connect():
    """Open the dedicated replay archive DB, never the shared live application DB."""
    _ARCHIVE_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(_ARCHIVE_PATH, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA busy_timeout=10000")
    try:
        yield db
    finally:
        db.close()


def _bounds(start_date, end_date):
    start = int(datetime.combine(start_date, time.min, tzinfo=IST).timestamp())
    end = int(datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=IST).timestamp())
    return start, end


def _normalized_observation(row):
    if not isinstance(row, dict):
        raise ValueError("ARCHIVE_ROW_NOT_OBJECT")
    stamp = int(row["timestamp"])
    values = [Decimal(str(row[field])) for field in _FIELDS]
    op, high, low, close, volume = values
    if not all(value.is_finite() for value in values):
        raise ValueError("ARCHIVE_NON_FINITE_OHLCV")
    if min(op, high, low, close) <= 0 or volume < 0 or volume != volume.to_integral_value():
        raise ValueError("ARCHIVE_INVALID_OHLCV")
    if high < max(op, close, low) or low > min(op, close, high):
        raise ValueError("ARCHIVE_INCONSISTENT_OHLC")
    canonical_values = [format(value.normalize(), "f") for value in values]
    fingerprint = sha256("|".join(canonical_values).encode("utf-8")).hexdigest()
    return {
        "timestamp": stamp,
        "values": canonical_values,
        "fingerprint": fingerprint,
    }


def _ensure_table(db):
    db.execute(
        f"CREATE TABLE IF NOT EXISTS {_TABLE} ("
        "symbol TEXT NOT NULL, resolution TEXT NOT NULL, timestamp INTEGER NOT NULL, "
        "ohlcv_hash TEXT NOT NULL, open TEXT NOT NULL, high TEXT NOT NULL, "
        "low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT NOT NULL, "
        "source TEXT NOT NULL, first_observed_at REAL NOT NULL, "
        f"PRIMARY KEY(symbol,resolution,timestamp,ohlcv_hash))"
    )
    db.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{_TABLE}_range "
        f"ON {_TABLE}(symbol,resolution,timestamp)"
    )


def read_archive_range(symbol, resolution, start_date, end_date):
    """Read only unambiguous observations and report every conflicting timestamp."""
    if resolution not in {"5", "D"}:
        raise ValueError("Replay archive supports only 5-minute and daily candles.")
    if end_date < start_date:
        raise ValueError("ARCHIVE_RANGE_END_PRECEDES_START")
    start_epoch, end_epoch = _bounds(start_date, end_date)
    with _connect() as db:
        _ensure_table(db)
        raw = [dict(row) for row in db.execute(
            f"SELECT timestamp,ohlcv_hash,open,high,low,close,volume FROM {_TABLE} "
            "WHERE symbol=? AND resolution=? AND timestamp>=? AND timestamp<? "
            "ORDER BY timestamp",
            (canonical_symbol(symbol), str(resolution), start_epoch, end_epoch),
        ).fetchall()]

    by_timestamp = {}
    for row in raw:
        by_timestamp.setdefault(int(row["timestamp"]), []).append(row)
    conflicts = sorted(
        stamp for stamp, observations in by_timestamp.items()
        if len({item["ohlcv_hash"] for item in observations}) > 1
    )
    candles = []
    for stamp, observations in by_timestamp.items():
        if stamp in conflicts:
            continue
        item = observations[0]
        candles.append({
            "timestamp": stamp,
            "open": item["open"], "high": item["high"], "low": item["low"],
            "close": item["close"], "volume": item["volume"],
        })
    return {
        "rows": sorted(candles, key=lambda item: item["timestamp"]),
        "conflicting_timestamps": conflicts,
        "observations": len(raw),
        "unique_timestamps": len(by_timestamp),
        "status": "CONFLICTS_PRESENT" if conflicts else ("HIT" if candles else "MISS"),
        "source": "HISTORICAL_REPLAY_LOCAL_ARCHIVE",
    }


def persist_archive_rows(symbol, resolution, rows, *, source="FYERS_HISTORY",
                         conflicting_observations=None):
    """Append provider observations without replacing or selecting revisions."""
    if resolution not in {"5", "D"}:
        raise ValueError("Replay archive supports only 5-minute and daily candles.")
    canonical = canonical_symbol(symbol)
    observed_at = clock.time()
    batch = []
    rejected = []
    for index, row in enumerate(rows or []):
        try:
            item = _normalized_observation(row)
            batch.append((
                canonical, str(resolution), item["timestamp"], item["fingerprint"],
                *item["values"], str(source)[:80], observed_at,
            ))
        except (KeyError, TypeError, ValueError, InvalidOperation, ArithmeticError, OverflowError) as exc:
            rejected.append({"row": index, "error": str(exc)[:120]})

    # Conflict samples preserve both provider revisions even when the upstream
    # replay validator correctly excluded their ambiguous timestamp.
    for sample in conflicting_observations or []:
        if not isinstance(sample, dict):
            continue
        stamp = sample.get("timestamp")
        for value_key in ("first_ohlcv", "conflicting_ohlcv", "recovery_ohlcv"):
            values = sample.get(value_key)
            if not isinstance(values, dict):
                continue
            candidate = {"timestamp": stamp, **values}
            try:
                item = _normalized_observation(candidate)
                batch.append((
                    canonical, str(resolution), item["timestamp"], item["fingerprint"],
                    *item["values"], str(source)[:80], observed_at,
                ))
            except (KeyError, TypeError, ValueError, InvalidOperation, ArithmeticError, OverflowError):
                rejected.append({"timestamp": stamp, "error": "INVALID_CONFLICT_OBSERVATION"})

    unique_batch = {}
    for record in batch:
        unique_batch[(record[2], record[3])] = record
    try:
        with _connect() as db:
            _ensure_table(db)
            db.execute("BEGIN IMMEDIATE")
            try:
                db.executemany(
                    f"INSERT OR IGNORE INTO {_TABLE} "
                    "(symbol,resolution,timestamp,ohlcv_hash,open,high,low,close,volume,source,first_observed_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    list(unique_batch.values()),
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
    except Exception as exc:
        raise RuntimeError(
            "HISTORICAL_REPLAY_ARCHIVE_WRITE_FAILED: "
            f"{type(exc).__name__}: {str(exc)[:180]}"
        ) from exc

    return {
        "status": "PERSISTED",
        "symbol": canonical,
        "resolution": str(resolution),
        "observations_submitted": len(unique_batch),
        "invalid_observations": rejected,
        "archive_table": _TABLE,
        "append_only": True,
    }


def persist_metadata_snapshot(kind, as_of_date, payload, *, source):
    """Persist exact non-candle inputs used by the historical strategy."""
    import json

    kind = str(kind).strip()[:80]
    as_of_date = str(as_of_date).strip()[:40]
    if not kind or not as_of_date:
        raise ValueError("ARCHIVE_METADATA_KIND_AND_DATE_REQUIRED")
    payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    payload_hash = sha256(payload_json.encode("utf-8")).hexdigest()
    with _connect() as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS historical_replay_archive_metadata ("
            "kind TEXT NOT NULL, as_of_date TEXT NOT NULL, payload_hash TEXT NOT NULL, "
            "payload_json TEXT NOT NULL, source TEXT NOT NULL, observed_at REAL NOT NULL, "
            "PRIMARY KEY(kind,as_of_date,payload_hash))"
        )
        db.execute(
            "INSERT OR IGNORE INTO historical_replay_archive_metadata "
            "(kind,as_of_date,payload_hash,payload_json,source,observed_at) "
            "VALUES(?,?,?,?,?,?)",
            (kind, as_of_date, payload_hash, payload_json, str(source)[:120], clock.time()),
        )
    return {
        "status": "PERSISTED",
        "kind": kind,
        "as_of_date": as_of_date,
        "payload_hash": payload_hash,
    }


def read_metadata_snapshot(kind, as_of_date):
    """Return the exact stored metadata snapshot for a session date, if present."""
    import json

    with _connect() as db:
        table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='historical_replay_archive_metadata'"
        ).fetchone()
        if not table:
            return None
        row = db.execute(
            "SELECT payload_json,source,payload_hash FROM historical_replay_archive_metadata "
            "WHERE kind=? AND as_of_date=? ORDER BY observed_at DESC LIMIT 1",
            (str(kind), str(as_of_date)),
        ).fetchone()
    if not row:
        return None
    try:
        payload = json.loads(row["payload_json"])
    except (TypeError, ValueError):
        return None
    return {
        "payload": payload,
        "source": row["source"],
        "payload_hash": row["payload_hash"],
    }


def archive_inventory(expected_series=()):
    """Summarise persisted candle series and identify required series not yet present."""
    with _connect() as db:
        _ensure_table(db)
        records = [dict(row) for row in db.execute(
            f"SELECT symbol,resolution,COUNT(*) AS observations,"
            "COUNT(DISTINCT timestamp) AS unique_timestamps,"
            "MIN(timestamp) AS first_timestamp,MAX(timestamp) AS last_timestamp "
            f"FROM {_TABLE} GROUP BY symbol,resolution ORDER BY resolution,symbol"
        ).fetchall()]
        conflict_rows = [dict(row) for row in db.execute(
            f"SELECT symbol,resolution,COUNT(*) AS conflicting_timestamps FROM ("
            f"SELECT symbol,resolution,timestamp FROM {_TABLE} "
            "GROUP BY symbol,resolution,timestamp HAVING COUNT(DISTINCT ohlcv_hash)>1"
            ") GROUP BY symbol,resolution"
        ).fetchall()]
    conflicts = {
        (item["symbol"], item["resolution"]): int(item["conflicting_timestamps"])
        for item in conflict_rows
    }
    for item in records:
        item["conflicting_timestamps"] = conflicts.get(
            (item["symbol"], item["resolution"]), 0
        )
    present = {(item["symbol"], item["resolution"]) for item in records}
    required = {
        (canonical_symbol(symbol), str(resolution))
        for symbol, resolution in (expected_series or [])
    }
    missing = sorted(required - present)
    return {
        "database_path": str(_ARCHIVE_PATH),
        "storage": "DEDICATED_SQLITE_APPEND_ONLY",
        "series_present": len(records),
        "required_series": len(required),
        "required_series_present": len(required - set(missing)),
        "missing_required_series": [
            {"symbol": symbol, "resolution": resolution}
            for symbol, resolution in missing
        ],
        "total_observations": sum(int(item["observations"]) for item in records),
        "total_conflicting_timestamps": sum(
            int(item["conflicting_timestamps"]) for item in records
        ),
        "series": records,
    }

