"""Persistent cache for the historical-only shared market-regime timeline.

The cache lives in the application's local SQLite database. It is keyed by a
content fingerprint of all regime inputs, the verified exchange calendar and
the explicit regime-policy signature. It never touches live scanner state.
"""
import hashlib
import json
import math
import time
from datetime import date, datetime, time as clock_time
from decimal import Decimal

from core.database import connect

CACHE_SCHEMA_VERSION = 1
# Bump this when the regime reconstruction algorithm changes in a way that is
# not already represented by the policy signature below.
CACHE_ALGORITHM_VERSION = "historical-market-regime-timeline-v1"
CACHE_MAX_ENTRIES = 16


def _normalize(value):
    if isinstance(value, dict):
        return {str(key): _normalize(item)
                for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))}
    if isinstance(value, (set, frozenset)):
        return sorted((_normalize(item) for item in value), key=str)
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    if isinstance(value, (datetime, date, clock_time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value


def _json(value):
    return json.dumps(
        _normalize(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        default=str, allow_nan=False,
    )


def _row_payload(row):
    if not isinstance(row, dict):
        return {"__raw__": str(row)}
    return {
        field: row.get(field)
        for field in ("timestamp", "open", "high", "low", "close", "volume")
    }


def _row_sort_key(row):
    payload = _row_payload(row)
    try:
        from core.time_utils import normalize_epoch_seconds
        return (0, normalize_epoch_seconds(payload["timestamp"]), _json(payload))
    except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
        return (1, 0, _json(payload))


def _update_collection(digest, label, collection):
    digest.update(label.encode("utf-8"))
    if isinstance(collection, dict):
        for symbol in sorted(collection, key=lambda value: str(value)):
            digest.update(_json(str(symbol)).encode("utf-8"))
            rows = sorted(list(collection[symbol] or []), key=_row_sort_key)
            digest.update(str(len(rows)).encode("ascii"))
            for row in rows:
                digest.update(_json(_row_payload(row)).encode("utf-8"))
                digest.update(b"\\n")
    else:
        rows = sorted(list(collection or []), key=_row_sort_key)
        digest.update(str(len(rows)).encode("ascii"))
        for row in rows:
            digest.update(_json(_row_payload(row)).encode("utf-8"))
            digest.update(b"\\n")


def build_regime_cache_key(
    candles_by_symbol, daily_by_symbol, index_5m, vix_5m, *,
    holidays, special_sessions, calendar_years, policy_signature,
):
    """Return a deterministic key; changed source rows/calendar/policy miss."""
    digest = hashlib.sha256()
    digest.update(_json({
        "cache_schema": CACHE_SCHEMA_VERSION,
        "algorithm": CACHE_ALGORITHM_VERSION,
        "calendar_years": sorted(int(year) for year in (calendar_years or [])),
        "holidays": sorted(str(day) for day in (holidays or [])),
        "special_sessions": special_sessions or {},
        "policy": policy_signature or {},
    }).encode("utf-8"))
    _update_collection(digest, "STOCK_5M", candles_by_symbol or {})
    _update_collection(digest, "STOCK_DAILY", daily_by_symbol or {})
    _update_collection(digest, "NIFTY_5M", index_5m or [])
    _update_collection(digest, "VIX_5M", vix_5m or [])
    return digest.hexdigest()


def _ensure_table(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS historical_regime_timeline_cache (
            cache_key TEXT PRIMARY KEY,
            schema_version INTEGER NOT NULL,
            payload_json TEXT NOT NULL,
            timeline_rows INTEGER NOT NULL,
            created_at_epoch REAL NOT NULL,
            last_used_epoch REAL NOT NULL
        )
    """)


def load_regime_timeline(cache_key):
    """Load a verified cache payload, or return None on miss/corruption."""
    try:
        with connect() as db:
            _ensure_table(db)
            row = db.execute(
                "SELECT schema_version, payload_json FROM historical_regime_timeline_cache "
                "WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if row is None:
                return None
            if int(row["schema_version"]) != CACHE_SCHEMA_VERSION:
                db.execute(
                    "DELETE FROM historical_regime_timeline_cache WHERE cache_key = ?",
                    (cache_key,),
                )
                return None
            try:
                payload = json.loads(row["payload_json"])
                timeline_payload = payload["timeline"]
                diagnostics = payload["diagnostics"]
                if not isinstance(timeline_payload, dict) or not isinstance(diagnostics, dict):
                    raise ValueError("INVALID_CACHE_PAYLOAD_SHAPE")
                timeline = {int(timestamp): value for timestamp, value in timeline_payload.items()}
                if (len(timeline) != int(row["timeline_rows"])
                        or any(not isinstance(value, dict) for value in timeline.values())):
                    raise ValueError("INVALID_CACHE_TIMELINE_SHAPE")
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                db.execute(
                    "DELETE FROM historical_regime_timeline_cache WHERE cache_key = ?",
                    (cache_key,),
                )
                return None
            db.execute(
                "UPDATE historical_regime_timeline_cache SET last_used_epoch = ? WHERE cache_key = ?",
                (time.time(), cache_key),
            )
            return {"timeline": timeline, "diagnostics": diagnostics}
    except Exception:
        # A cache failure must never make historical research unavailable.
        return None


def save_regime_timeline(cache_key, timeline, diagnostics):
    """Persist a completed timeline atomically; cache errors remain non-fatal."""
    try:
        payload = _json({
            "timeline": {str(timestamp): row for timestamp, row in timeline.items()},
            "diagnostics": diagnostics,
        })
        now = time.time()
        with connect() as db:
            _ensure_table(db)
            db.execute(
                """
                INSERT INTO historical_regime_timeline_cache
                    (cache_key, schema_version, payload_json, timeline_rows,
                     created_at_epoch, last_used_epoch)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    schema_version = excluded.schema_version,
                    payload_json = excluded.payload_json,
                    timeline_rows = excluded.timeline_rows,
                    created_at_epoch = excluded.created_at_epoch,
                    last_used_epoch = excluded.last_used_epoch
                """,
                (cache_key, CACHE_SCHEMA_VERSION, payload, len(timeline), now, now),
            )
            db.execute(
                """
                DELETE FROM historical_regime_timeline_cache
                WHERE cache_key NOT IN (
                    SELECT cache_key FROM historical_regime_timeline_cache
                    ORDER BY last_used_epoch DESC LIMIT ?
                )
                """,
                (CACHE_MAX_ENTRIES,),
            )
        return True
    except Exception:
        # Persistence is an optimization, never a prerequisite for replay.
        return False
