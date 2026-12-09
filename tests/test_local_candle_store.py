"""Durable local socket-candle persistence regression tests."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import pytest

from services import local_candle_store as store

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def _freeze_store_clock_at_regular_session(monkeypatch):
    """Keep session-store tests deterministic even when CI runs after midnight IST."""
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            current = datetime.now(IST).replace(
                hour=10, minute=0, second=0, microsecond=0
            )
            return current if tz is None else current.astimezone(tz)

    monkeypatch.setattr(store, "datetime", FrozenDateTime)


def _today_completed_stamp():
    now = datetime.now(IST)
    # First regular-session 5-minute candle; always safely completed during
    # normal post-open CI runs. Skip persistence assertions on weekends.
    assert now.weekday() < 5
    return int(datetime(now.year, now.month, now.day, 9, 15, tzinfo=IST).timestamp())


def test_completed_observed_equity_candle_survives_store_reload(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(tmp_path / "candles.sqlite3"))
    stamp = _today_completed_stamp()
    bar = {
        "timestamp": stamp, "open": 100.0, "high": 102.0, "low": 99.0,
        "close": 101.0, "volume": 250, "ticks": 4, "complete": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
        "contiguous_from_previous": True, "volume_source": "FYERS_CUMULATIVE_DELTA",
        "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
    }

    assert store.save_completed_candles("NSE:RELIANCE-EQ", [(5, bar)]) == 1
    # A fresh load models a process restart; only persisted, observed bars return.
    restored = store.load_session_candles()
    row = restored[("NSE:RELIANCE-EQ", 5)][stamp]
    assert row["source"] == "FYERS_SOCKET_PERSISTED"
    assert row["complete"] is True
    assert row["volume_baseline_valid"] is True
    assert row["volume"] == 250
    assert row["ticks"] == 4


def test_store_rejects_partial_equity_baseline_and_invalid_ohlc(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(tmp_path / "candles.sqlite3"))
    stamp = _today_completed_stamp()
    partial = {
        "timestamp": stamp, "open": 100, "high": 101, "low": 99, "close": 100,
        "volume": 25, "ticks": 1, "volume_baseline_valid": False,
        "volume_source": "FYERS_LAST_TRADE_QTY_PARTIAL",
    }
    invalid = {**partial, "volume_baseline_valid": True, "high": 98}
    assert store.save_completed_candles("NSE:RELIANCE-EQ", [(5, partial), (5, invalid)]) == 0
    assert store.load_session_candles() == {}


def test_store_keeps_index_ohlc_without_claiming_volume_baseline(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(tmp_path / "candles.sqlite3"))
    stamp = _today_completed_stamp()
    bar = {
        "timestamp": stamp, "open": 26000, "high": 26010, "low": 25990,
        "close": 26005, "volume": 0, "ticks": 2,
        "volume_baseline_valid": False, "volume_source": "NOT_APPLICABLE_INDEX_NO_VOLUME",
        "timestamp_source": "EXCHANGE_FEED_TIME",
    }
    assert store.save_completed_candles("NSE:NIFTY50-INDEX", [(5, bar)]) == 1
    restored = store.load_session_candles()
    row = restored[("NSE:NIFTY50-INDEX", 5)][stamp]
    assert row["complete"] is True
    assert row["volume_baseline_valid"] is False


def test_store_ignores_corrupt_sqlite_file(tmp_path, monkeypatch):
    path = tmp_path / "corrupt.sqlite3"
    path.write_bytes(b"not a sqlite database")
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(path))
    assert store.load_session_candles() == {}
    assert store.save_completed_candles("NSE:RELIANCE-EQ", []) == 0


def test_store_rejects_invalidated_bar_that_claims_valid_baseline(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(tmp_path / "candles.sqlite3"))
    stamp = _today_completed_stamp()
    contradictory = {
        "timestamp": stamp, "open": 100, "high": 102, "low": 99, "close": 101,
        "volume": 250, "ticks": 4, "complete": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": True,
        "volume_source": "CUMULATIVE_VOLUME_RESET",
        "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
    }
    assert store.save_completed_candles("NSE:RELIANCE-EQ", [(5, contradictory)]) == 0
    assert store.load_session_candles() == {}


def test_store_restore_rejects_contradictory_persisted_integrity_flags(tmp_path, monkeypatch):
    import sqlite3

    path = tmp_path / "candles.sqlite3"
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(path))
    stamp = _today_completed_stamp()
    valid = {
        "timestamp": stamp, "open": 100, "high": 102, "low": 99, "close": 101,
        "volume": 250, "ticks": 4, "complete": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
        "contiguous_from_previous": True, "volume_source": "FYERS_CUMULATIVE_DELTA",
        "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
    }
    assert store.save_completed_candles("NSE:RELIANCE-EQ", [(5, valid)]) == 1
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE socket_candles SET volume_integrity_invalidated=1 "
            "WHERE symbol=? AND minutes=5 AND timestamp=?",
            ("NSE:RELIANCE-EQ", stamp),
        )
    assert store.load_session_candles() == {}
