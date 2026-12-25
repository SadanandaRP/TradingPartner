from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import threading
import time
from types import SimpleNamespace

import pytest
import core.database as database
from core.database import initialize_database
from services.market_data import MarketDataUnavailable

import services.fyers_history as history


IST = ZoneInfo("Asia/Kolkata")


def _current_session_candle():
    now = int(datetime.now(IST).timestamp())
    stamp = (now // 300) * 300 - 300
    return [stamp, 100, 102, 99, 101, 5000]


def test_intraday_history_disk_cache_round_trip(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    today = datetime.now(IST).date()
    key = ("NSE:RELIANCE-EQ", "5", 20, today.isoformat())
    start = today - timedelta(days=40)
    end = today
    row = _current_session_candle()
    candles = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]

    history._write_daily_disk_cache(key, candles)

    restored = history._read_daily_disk_cache(key, start, end)
    assert restored == candles


def test_intraday_disk_cache_rejects_misaligned_candle(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    today = datetime.now(IST).date()
    key = ("NSE:RELIANCE-EQ", "5", 20, today.isoformat())
    start = today - timedelta(days=40)
    row = _current_session_candle()
    bad = [{
        "timestamp": row[0] + 1, "open": "100", "high": "102",
        "low": "99", "close": "101", "volume": "5000",
    }]

    history._write_daily_disk_cache(key, bad)

    assert history._read_daily_disk_cache(key, start, today) is None


def test_concurrent_same_key_history_requests_are_single_flight(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    with history._CACHE_LOCK:
        history._CACHE.clear()
        history._CACHE_KEY_LOCKS.clear()

    row = _current_session_candle()
    calls = []
    calls_lock = threading.Lock()

    class FakeClient:
        def history(self, payload):
            with calls_lock:
                calls.append(payload)
            time.sleep(0.05)
            return {"s": "ok", "candles": [row]}

    fake_client = FakeClient()
    def fake_rest_call(method, payload, **kwargs):
        callback = kwargs.get("dispatch_timestamp_callback")
        if callback is not None:
            callback(time.time())
        return getattr(fake_client, method)(payload)

    monkeypatch.setattr(history, "run_fyers_rest_call", fake_rest_call)

    def request():
        return history.fetch_history("RELIANCE", "5", 20)

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(lambda _: request(), range(5)))

    assert len(calls) == 1
    assert all(result == results[0] for result in results)


def test_fetch_history_reuses_persisted_intraday_cache_without_rest(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    today = datetime.now(IST).date()
    key = ("NSE:RELIANCE-EQ", "5", 20, today.isoformat())
    row = _current_session_candle()
    cached = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]
    history._write_daily_disk_cache(key, cached)
    with history._CACHE_LOCK:
        history._CACHE.clear()

    def unexpected_rest_call():
        raise AssertionError("Persisted intraday cache should prevent a FYERS REST call.")

    monkeypatch.setattr(history, "run_fyers_rest_call", lambda *args, **kwargs: unexpected_rest_call())

    assert history.fetch_history("RELIANCE", "5", 20) == cached
def test_intraday_disk_cache_reuses_prior_date_history_window(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    end = datetime.now(IST).date() - timedelta(days=16)
    start = end - timedelta(days=16)
    key = ("NSE:RELIANCE-EQ", "5", 20, end.isoformat())
    stamp = int(datetime.combine(end, datetime.min.time(), tzinfo=IST).timestamp())
    stamp -= stamp % 300
    candles = [{
        "timestamp": stamp, "open": "100", "high": "102",
        "low": "99", "close": "101", "volume": "5000",
    }]

    history._write_daily_disk_cache(key, candles)

    assert history._read_daily_disk_cache(key, start, end) == candles


def test_history_cache_persists_validated_rows_in_sqlite(monkeypatch, tmp_path):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "history-cache.db")),
    )
    initialize_database()
    today = datetime.now(IST).date()
    row = _current_session_candle()
    candles = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]

    history.persist_history_cache("RELIANCE", "5", 20, today, candles)

    restored = history._read_database_history_cache(
        ("NSE:RELIANCE-EQ", "5", 20, today.isoformat()),
        today - timedelta(days=40), today,
    )
    assert restored == candles


def test_cache_only_history_miss_fails_without_dispatching_rest(monkeypatch):
    with history._CACHE_LOCK:
        history._CACHE.clear()
    monkeypatch.setattr(history, "_cached_history", lambda *args, **kwargs: None)

    def forbidden_rest(*args, **kwargs):
        raise AssertionError("Cache-only scanner history must never dispatch FYERS REST.")

    monkeypatch.setattr(history, "run_fyers_rest_call", forbidden_rest)

    with pytest.raises(MarketDataUnavailable, match="PRELOADED_HISTORY_UNAVAILABLE"):
        history.fetch_history("RELIANCE", "5", 20, require_cached=True)


def test_history_cache_reads_canonical_rows_when_exact_window_key_is_missing(monkeypatch, tmp_path):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "canonical-history-cache.db")),
    )
    initialize_database()
    today = datetime.now(IST).date()
    row = _current_session_candle()
    candles = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]
    history.persist_history_cache("RELIANCE", "5", 20, today, candles)
    with database.connect() as db:
        db.execute(
            "DELETE FROM scanner_history_cache WHERE symbol=? AND resolution=? AND days=? AND end_date=?",
            ("NSE:RELIANCE-EQ", "5", 20, today.isoformat()),
        )

    restored = history._read_database_history_cache(
        ("NSE:RELIANCE-EQ", "5", 21, today.isoformat()),
        today - timedelta(days=42), today,
    )
    assert restored == candles



def test_startup_reset_clears_only_market_history_and_preserves_durable_records(monkeypatch, tmp_path):
    from types import SimpleNamespace

    db_path = tmp_path / "startup-reset.db"
    cache_dir = tmp_path / "fyers_history_cache"
    cache_dir.mkdir()
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(db_path)),
    )
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", cache_dir)
    initialize_database()

    today = datetime.now(IST).date()
    row = _current_session_candle()
    candles = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]
    history.persist_history_cache("RELIANCE", "5", 20, today, candles)
    (cache_dir / "old-history.json").write_text('{"old":true}', encoding="utf-8")
    (cache_dir / "stale.json.tmp").write_text("partial", encoding="utf-8")

    with database.connect() as db:
        db.execute(
            "INSERT INTO app_state(key,value) VALUES('automatic_research_scans_today','3')"
        )
        db.execute(
            "INSERT INTO positions(position_id,symbol,status) VALUES('paper-1','RELIANCE','OPEN')"
        )
        db.execute(
            "INSERT INTO journal(event_id,event_type,payload,previous_hash,entry_hash,created_at) "
            "VALUES('event-1','TEST','{}','prev','hash','2026-12-16T00:00:00+00:00')"
        )

    with history._CACHE_LOCK:
        history._CACHE[("NSE:RELIANCE-EQ", "5", 20, today.isoformat())] = (time.monotonic(), candles)
        history._HISTORY_DIAGNOSTICS[("NSE:RELIANCE-EQ", "5", 20, today.isoformat())] = {"source": "OLD"}
        history._SESSION_PREFIX_DIAGNOSTICS[("NSE:RELIANCE-EQ", "5", today.isoformat())] = {"status": "OLD"}

    result = history.reset_history_cache_for_new_process()

    assert result["status"] == "CLEARED"
    assert result["disk_cache_files_removed"] == 2
    assert list(cache_dir.iterdir()) == []
    with database.connect() as db:
        assert db.execute("SELECT COUNT(*) FROM scanner_history_cache").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM scanner_history_candles").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM positions").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0] == 1
        assert db.execute(
            "SELECT value FROM app_state WHERE key='automatic_research_scans_today'"
        ).fetchone()[0] == "3"
    with history._CACHE_LOCK:
        assert history._CACHE == {}
        assert history._HISTORY_DIAGNOSTICS == {}
        assert history._SESSION_PREFIX_DIAGNOSTICS == {}


def test_research_cache_validator_refetches_partial_history_window(monkeypatch, tmp_path):
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    today = datetime.now(IST).date()
    key = ("NSE:RELIANCE-EQ", "5", 20, today.isoformat())
    row = _current_session_candle()
    cached = [{
        "timestamp": row[0], "open": str(row[1]), "high": str(row[2]),
        "low": str(row[3]), "close": str(row[4]), "volume": str(row[5]),
    }]
    history._write_daily_disk_cache(key, cached)
    with history._CACHE_LOCK:
        history._CACHE.clear()
        history._CACHE_KEY_LOCKS.clear()

    older = [row[0] - 300, 99, 101, 98, 100, 4500]
    calls = []

    def fake_rest_call(method, payload, **kwargs):
        calls.append(payload)
        callback = kwargs.get("dispatch_timestamp_callback")
        if callback is not None:
            callback(time.time())
        return {"s": "ok", "candles": [older, row]}

    monkeypatch.setattr(history, "run_fyers_rest_call", fake_rest_call)
    result = history.fetch_history(
        "RELIANCE", "5", 20,
        cache_validator=lambda rows: len(rows) >= 2,
    )

    assert len(calls) == 1
    assert len(result) == 2


def test_history_cancellation_check_prevents_rest_dispatch(monkeypatch):
    dispatched = []

    def cancel():
        raise RuntimeError("RESEARCH_WINDOW_CLOSED")

    def guarded_rest_call(method, payload, **kwargs):
        kwargs["cancel_check"]()
        dispatched.append(payload)
        raise AssertionError("A cancelled historical request must not dispatch.")

    monkeypatch.setattr(history, "run_fyers_rest_call", guarded_rest_call)

    with pytest.raises(RuntimeError, match="RESEARCH_WINDOW_CLOSED"):
        history.fetch_history(
            "RELIANCE", "5", 20, use_cache=False, cancel_check=cancel,
        )

    assert dispatched == []
