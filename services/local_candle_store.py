"""Durable store for validated, observed FYERS socket candles only.

Only completed bars are stored. No provider history or synthetic bars enter this
store. A session-date filter is applied on restore and the scanner retains its
independent freshness and volume-baseline gates.
"""
from __future__ import annotations

from datetime import datetime, timezone
import math
import os
from pathlib import Path
import sqlite3
import threading
from zoneinfo import ZoneInfo
from core.database import ClosingSQLiteConnection

_IST = ZoneInfo("Asia/Kolkata")
_LOCK = threading.RLock()
_DEFAULT_PATH = Path("data") / "local_socket_candles.sqlite3"

def _path() -> Path:
    configured = os.getenv("TRADINGPARTNER_CANDLE_DB", "").strip()
    return Path(configured).expanduser() if configured else _DEFAULT_PATH


def _connect():
    path = _path()
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(path), timeout=2.0, factory=ClosingSQLiteConnection)
    connection.execute("""
        CREATE TABLE IF NOT EXISTS socket_candles (
            symbol TEXT NOT NULL, minutes INTEGER NOT NULL, timestamp INTEGER NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
            volume INTEGER NOT NULL, ticks INTEGER NOT NULL,
            volume_baseline_valid INTEGER NOT NULL, volume_integrity_invalidated INTEGER NOT NULL,
            contiguous_from_previous INTEGER NOT NULL, volume_source TEXT NOT NULL,
            timestamp_source TEXT NOT NULL, session_date TEXT NOT NULL,
            PRIMARY KEY(symbol, minutes, timestamp)
        )
    """)
    connection.execute("CREATE INDEX IF NOT EXISTS idx_socket_candles_session ON socket_candles(session_date)")
    return connection


def save_completed_candles(symbol: str, rows) -> int:
    """Upsert validated completed bars; failures never interrupt live feed."""
    if not isinstance(symbol, str) or not symbol.strip() or not isinstance(rows, (list, tuple)):
        return 0
    today = datetime.now(_IST).date().isoformat()
    values = []
    for item in rows:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        minutes, bar = item
        if minutes not in (1, 5, 15) or not isinstance(bar, dict):
            continue
        try:
            stamp = int(bar["timestamp"])
            op, high, low, close = (float(bar[k]) for k in ("open", "high", "low", "close"))
            volume, ticks = int(bar["volume"]), int(bar["ticks"])
            local = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST)
            if (stamp <= 0 or stamp % (minutes * 60) or stamp + minutes * 60 > datetime.now(timezone.utc).timestamp()
                    or local.date().isoformat() != today or local.weekday() >= 5
                    or (local.hour, local.minute) < (9, 15) or (local.hour, local.minute) >= (15, 30)
                    or not all(math.isfinite(v) for v in (op, high, low, close))
                    or min(op, high, low, close) <= 0 or high < max(op, close, low)
                    or low > min(op, close, high) or volume < 0 or ticks < 1):
                continue
            baseline = bool(bar.get("volume_baseline_valid"))
            invalidated = bool(bar.get("volume_integrity_invalidated"))
            source = str(bar.get("volume_source") or "")
            # An invalidated cumulative-volume interval can never also claim
            # a valid baseline, regardless of symbol or storage provenance.
            if invalidated and baseline:
                continue
            if symbol not in ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX") and not baseline:
                continue
            values.append((symbol, minutes, stamp, op, high, low, close, volume, ticks,
                           int(baseline), int(invalidated),
                           int(bool(bar.get("contiguous_from_previous"))), source,
                           str(bar.get("timestamp_source") or ""), today))
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    if not values:
        return 0
    try:
        with _LOCK, _connect() as connection:
            connection.executemany("""
                INSERT INTO socket_candles VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(symbol, minutes, timestamp) DO UPDATE SET
                    open=excluded.open, high=excluded.high, low=excluded.low,
                    close=excluded.close, volume=excluded.volume, ticks=excluded.ticks,
                    volume_baseline_valid=excluded.volume_baseline_valid,
                    volume_integrity_invalidated=excluded.volume_integrity_invalidated,
                    contiguous_from_previous=excluded.contiguous_from_previous,
                    volume_source=excluded.volume_source,
                    timestamp_source=excluded.timestamp_source
            """, values)
            connection.execute("DELETE FROM socket_candles WHERE session_date <> ?", (today,))
        return len(values)
    except (OSError, sqlite3.Error):
        return 0


def load_session_candles(*, now_epoch: float | None = None) -> dict:
    """Load only today's completed, valid rows; malformed storage fails closed."""
    now = datetime.now(timezone.utc).timestamp() if now_epoch is None else float(now_epoch)
    today = datetime.fromtimestamp(now, timezone.utc).astimezone(_IST).date().isoformat()
    restored = {}
    from services.market_data import WATCHLIST
    allowed_symbols = set(WATCHLIST.values()) | {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}
    try:
        with _LOCK, _connect() as connection:
            rows = connection.execute("""
                SELECT symbol, minutes, timestamp, open, high, low, close, volume, ticks,
                       volume_baseline_valid, volume_integrity_invalidated,
                       contiguous_from_previous, volume_source, timestamp_source
                FROM socket_candles WHERE session_date = ?
                ORDER BY symbol, minutes, timestamp
            """, (today,)).fetchall()
        for row in rows:
            symbol, minutes, stamp, op, high, low, close, volume, ticks, baseline, invalidated, contiguous, volume_source, timestamp_source = row
            local = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST)
            if symbol not in allowed_symbols:
                continue
            if minutes not in (1, 5, 15) or stamp + minutes * 60 > now or local.date().isoformat() != today:
                continue
            if not all(math.isfinite(float(v)) for v in (op, high, low, close)):
                continue
            if min(op, high, low, close) <= 0 or high < max(op, close, low) or low > min(op, close, high) or volume < 0 or ticks < 1:
                continue
            is_index = symbol in ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX")
            if (bool(invalidated) and bool(baseline)) or (not is_index and not baseline):
                continue
            bar = {
                "timestamp": int(stamp), "open": float(op), "high": float(high),
                "low": float(low), "close": float(close), "volume": int(volume),
                "ticks": int(ticks), "complete": True,
                "volume_baseline_valid": bool(baseline) if not is_index else False,
                "volume_integrity_invalidated": bool(invalidated),
                "contiguous_from_previous": bool(contiguous),
                "volume_source": str(volume_source),
                "timestamp_source": str(timestamp_source),
                "source": "FYERS_SOCKET_PERSISTED",
            }
            restored.setdefault((symbol, minutes), {})[int(stamp)] = bar
    except (OSError, sqlite3.Error, ValueError, TypeError):
        return {}
    return restored
