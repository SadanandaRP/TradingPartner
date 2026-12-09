"""Durable daily audit ledger for every FYERS REST request attempt."""
from __future__ import annotations
from collections import defaultdict
from datetime import datetime
from threading import Lock
from zoneinfo import ZoneInfo
from core.database import connect

_LOCK = Lock()
_IST = ZoneInfo("Asia/Kolkata")

def _ensure_table(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS fyers_rest_request_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            requested_at_utc TEXT NOT NULL,
            trading_date_ist TEXT NOT NULL,
            category TEXT NOT NULL,
            outcome TEXT NOT NULL DEFAULT 'ATTEMPTED'
        )
    """)
    db.execute("CREATE INDEX IF NOT EXISTS idx_fyers_rest_events_date ON fyers_rest_request_events(trading_date_ist, category)")

def record_request(category: str, outcome: str = "ATTEMPTED") -> int | None:
    """Persist one actual REST dispatch attempt; each retry is a separate event."""
    normalized = str(category or "other").strip().lower()[:40] or "other"
    status = str(outcome or "ATTEMPTED").strip().upper()[:24] or "ATTEMPTED"
    now = datetime.now(_IST)
    with _LOCK:
        try:
            with connect() as db:
                _ensure_table(db)
                cursor = db.execute(
                    "INSERT INTO fyers_rest_request_events (requested_at_utc, trading_date_ist, category, outcome) VALUES (?, ?, ?, ?)",
                    (now.astimezone(ZoneInfo("UTC")).isoformat(), now.date().isoformat(), normalized, status),
                )
                return cursor.lastrowid
        except Exception:
            # Telemetry must never interrupt read-only market-data requests.
            return None

def record_outcome(request_id: int | None, outcome: str) -> None:
    """Attach the terminal result to the exact dispatch event (safe under concurrency)."""
    if request_id is None:
        return
    status = str(outcome or "ERROR").strip().upper()[:24] or "ERROR"
    try:
        with _LOCK:
            with connect() as db:
                _ensure_table(db)
                db.execute("UPDATE fyers_rest_request_events SET outcome=? WHERE id=?", (status, int(request_id)))
    except Exception:
        return

def record_cache_hit(category: str) -> None:
    # Cache hits are not REST calls and are deliberately excluded from totals.
    return None

def snapshot() -> dict:
    today = datetime.now(_IST).date().isoformat()
    result = {
        "period": "TRADING_DAY_IST", "date_ist": today,
        "rest_requests": 0, "successful_requests": 0, "failed_requests": 0,
        "rate_limit_responses": 0, "retry_requests": 0,
        "history_requests": 0, "quotes_requests": 0, "depth_requests": 0,
        "other_requests": 0, "by_endpoint": {},
        "note": "Persisted REST dispatch attempts for this IST date, including retries. WebSocket messages and cache hits are excluded.",
    }
    try:
        with connect() as db:
            _ensure_table(db)
            rows = db.execute(
                "SELECT category, outcome, COUNT(*) FROM fyers_rest_request_events WHERE trading_date_ist = ? GROUP BY category, outcome",
                (today,),
            ).fetchall()
        endpoints = defaultdict(int)
        for category, outcome, total in rows:
            count = int(total)
            endpoints[str(category)] += count
            result["rest_requests"] += count
            result[f"{category}_requests"] = result.get(f"{category}_requests", 0) + count
            status = str(outcome).upper()
            if status in {"SUCCESS", "SUCCEEDED", "200", "201"}:
                result["successful_requests"] += count
            elif status in {"RATE_LIMITED", "429", "-360"}:
                result["rate_limit_responses"] += count
                result["failed_requests"] += count
            elif status.startswith("RETRY"):
                result["retry_requests"] += count
                result["failed_requests"] += count
            elif status in {"FAILED", "ERROR"}:
                result["failed_requests"] += count
        result["by_endpoint"] = dict(sorted(endpoints.items()))
        result["storage_status"] = "AVAILABLE"
    except Exception:
        result["storage_status"] = "UNAVAILABLE"
        result["note"] += " Persistent ledger could not be read; displayed totals are not authoritative."
    return result
