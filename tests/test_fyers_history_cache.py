from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import threading
import time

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

    monkeypatch.setattr(history, "get_fyers_client", lambda: FakeClient())
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: None)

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

    monkeypatch.setattr(history, "get_fyers_client", unexpected_rest_call)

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
