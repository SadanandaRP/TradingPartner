from datetime import date,datetime
from zoneinfo import ZoneInfo
import pytest
import services.fyers_history as history
from services.market_data import MarketDataUnavailable

IST=ZoneInfo("Asia/Kolkata")
TS=int(datetime(2026,12,4,9,15,tzinfo=IST).timestamp())


@pytest.fixture(autouse=True)
def isolate_history_cache(monkeypatch, tmp_path):
    """Keep persistent history-cache files isolated between test invocations.

    The paper-readiness workflow runs pytest after the standalone test stage in
    the same checkout. Without a per-test directory, the first run's disk cache
    changes the source and REST-call expectations of the second run.
    """
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path / "fyers_history_cache")
    history._CACHE.clear()
    history._HISTORY_DIAGNOSTICS.clear()
    history._SESSION_PREFIX_DIAGNOSTICS.clear()
    history._GAP_RECOVERY_ATTEMPTS.clear()
    yield
    history._CACHE.clear()
    history._HISTORY_DIAGNOSTICS.clear()
    history._SESSION_PREFIX_DIAGNOSTICS.clear()
    history._GAP_RECOVERY_ATTEMPTS.clear()

class FakeFyers:
    def __init__(self,candles):self.candles=candles
    def history(self,payload):return {"s":"ok","candles":self.candles}




def test_history_supports_one_minute_resolution_and_validates_minute_alignment(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 16, tzinfo=IST).timestamp())
    client = FakeFyers([[stamp, "100", "102", "99", "101", "125"]])
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    rows = history.fetch_history(
        "NSE:ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4)
    )
    assert rows[0]["timestamp"] == stamp
    assert rows[0]["volume"] == "125"
    assert history.history_diagnostics(
        "NSE:ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4)
    )["source"] == "FYERS_REST"


def test_one_minute_history_rejects_non_minute_aligned_timestamp(monkeypatch):
    monkeypatch.setattr(
        history, "get_fyers_client",
        lambda: FakeFyers([[TS + 1, "100", "102", "99", "101", "100"]]),
    )
    with pytest.raises(MarketDataUnavailable, match="aligned"):
        history.fetch_history("NSE:BAD-ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4))


def test_history_normalizes_milliseconds_and_validates_ohlcv(monkeypatch):
    fake_client = FakeFyers([[TS*1000,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    rows=history.fetch_history("NSE:TIMEFIX-EQ","5",1,end_date=date(2026,12,4))
    assert rows[0]["timestamp"]==TS
    assert rows[0]["volume"]=="1000"

def test_history_rejects_invalid_ohlc_and_unaligned_intraday_timestamp(monkeypatch):
    fake_client = FakeFyers([[TS,"100","99","98","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(MarketDataUnavailable,match="OHLCV"):
        history.fetch_history("NSE:BADOHLC-EQ","5",1,end_date=date(2026,12,4))
    fake_client = FakeFyers([[TS+1,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(MarketDataUnavailable,match="aligned"):
        history.fetch_history("NSE:BADALIGN-EQ","5",1,end_date=date(2026,12,4))

def test_history_collapses_identical_duplicate_bars_but_rejects_conflicts(monkeypatch):
    row=[TS,"100","102","99","101","1000"]
    fake_client = FakeFyers([row,row])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    rows=history.fetch_history("NSE:DUPBAR-EQ","5",1,end_date=date(2026,12,4))
    assert len(rows)==1
    assert rows[0]["timestamp"]==TS
    diagnostics=history.history_diagnostics("NSE:DUPBAR-EQ","5",1,end_date=date(2026,12,4))
    assert diagnostics["source"]=="FYERS_REST"
    assert diagnostics["provider_rows"]==2
    assert diagnostics["unique_candles"]==1
    assert diagnostics["duplicate_rows_collapsed"]==1

    conflicting=[TS,"100","103","99","102","1000"]
    fake_client = FakeFyers([row,conflicting])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(MarketDataUnavailable,match="Conflicting FYERS candle rows"):
        history.fetch_history("NSE:CONFLICTBAR-EQ","5",1,end_date=date(2026,12,4))

    class NoCandles:
        def history(self,payload):return {"s":"ok","candles":None}
    fake_client = NoCandles()
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(MarketDataUnavailable,match="candle list"):
        history.fetch_history("NSE:NOCANDLE-EQ","5",1,end_date=date(2026,12,4))

def test_history_rejects_future_candles(monkeypatch):
    from datetime import timedelta
    today=datetime.now(IST).date()
    future=datetime(today.year,today.month,today.day,9,15,tzinfo=IST)+timedelta(days=1)
    ts=int(future.timestamp())
    fake_client = FakeFyers([[ts,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(MarketDataUnavailable,match="invalid timestamp"):
        history.fetch_history("NSE:FUTUREBAR-EQ","5",1,end_date=today)


def test_intraday_history_cache_is_reused_for_the_session(monkeypatch):
    class CountingFyers:
        def __init__(self):
            self.calls = 0
        def history(self, payload):
            self.calls += 1
            return {"s": "ok", "candles": [[TS, "100", "102", "99", "101", "1000"]]}

    client = CountingFyers()
    clock = {"now": 100.0}
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: None)
    monkeypatch.setattr(history.time, "monotonic", lambda: clock["now"])
    history._CACHE.clear()

    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert client.calls == 1

    clock["now"] += 3600
    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert client.calls == 1


def test_intraday_history_waits_for_shared_rest_slot(monkeypatch):
    calls = []
    fake_client = FakeFyers([[TS, "100", "102", "99", "101", "1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: calls.append(kwargs))
    history._CACHE.clear()
    history.fetch_history("NSE:WAITFORBUDGET-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert calls == [{"max_wait_seconds": 1.5}]


def test_strategy_history_keeps_price_valid_socket_bar_when_volume_is_unverified(monkeypatch):
    now = datetime(2026, 12, 8, 10, 1, tzinfo=IST)
    stamp = int(datetime(2026, 12, 8, 9, 55, tzinfo=IST).timestamp())
    local_bar = {
        "timestamp": stamp, "open": 100, "high": 102, "low": 99,
        "close": 101, "volume": 500, "complete": True, "ticks": 5,
        "all_constituents_socket_observed": True,
        "volume_baseline_valid": False,
        "volume_integrity_invalidated": True,
        "source": "LOCAL_1M_AGGREGATION",
    }
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [])
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [local_bar])

    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 1, now=now)

    assert [row["timestamp"] for row in rows] == [stamp]
    assert rows[0]["close"] == "101"
    assert rows[0]["volume"] == "500"


def test_historical_only_rest_sample_does_not_enter_socket_builder_lock(monkeypatch):
    from services import fyers_data_socket as socket
    import services.market_sample_store as samples

    called = []
    monkeypatch.setattr(socket, "record_history_bootstrap",
                        lambda *args, **kwargs: called.append("socket-bootstrap"))
    monkeypatch.setattr(samples, "capture_history_sample",
                        lambda *args, **kwargs: {"sample_id": None, "stored": False})
    historical = [{
        "timestamp": TS, "open": "100", "high": "102",
        "low": "99", "close": "101", "volume": "1000",
    }]

    history._capture_history_sample(
        "NSE:RELIANCE-EQ", "5", historical,
        source="FYERS_REST_HISTORICAL", requested_days=23,
    )

    assert called == []


def test_socket_only_strategy_history_uses_rest_only_before_current_session(monkeypatch):
    from datetime import timedelta
    from services import fyers_data_socket as socket

    now = datetime(2026, 12, 8, 10, 1, tzinfo=IST)
    prior_stamp = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    live_stamp = int(datetime(2026, 12, 8, 9, 55, tzinfo=IST).timestamp())
    rest_calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        rest_calls.append((resolution, kwargs["end_date"]))
        return [{
            "timestamp": prior_stamp, "open": "99", "high": "102",
            "low": "98", "close": "101", "volume": "1000",
        }]

    live_bar = {
        "timestamp": live_stamp, "open": 101, "high": 103, "low": 100,
        "close": 102, "volume": 500, "complete": True, "ticks": 3,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
    }
    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [live_bar])

    rows = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23, now=now,
        socket_only_current_session=True,
    )

    assert rest_calls
    assert all(end_date < now.date() for _resolution, end_date in rest_calls)
    assert [row["timestamp"] for row in rows] == [prior_stamp, live_stamp]
    assert rows[-1]["source"] == "LOCAL_1M_AGGREGATION"
    assert rows[-1]["strategy_source"] == "CANONICAL_FYERS_WEBSOCKET"


def test_socket_only_strategy_history_fails_closed_without_live_socket_candles(monkeypatch):
    from services import fyers_data_socket as socket

    now = datetime(2026, 12, 8, 10, 1, tzinfo=IST)
    prior_stamp = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(kwargs["end_date"])
        return [{
            "timestamp": prior_stamp, "open": "99", "high": "102",
            "low": "98", "close": "101", "volume": "1000",
        }]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    with pytest.raises(MarketDataUnavailable, match="CANONICAL_SOCKET_UNAVAILABLE"):
        history.fetch_strategy_history(
            "NSE:RELIANCE-EQ", "5", 23, now=now,
            socket_only_current_session=True,
        )

    assert calls
    assert all(end_date < now.date() for end_date in calls)


def test_socket_only_strategy_history_rejects_stale_local_session_candles(monkeypatch):
    from services import fyers_data_socket as socket

    now = datetime(2026, 12, 8, 10, 10, tzinfo=IST)
    prior_stamp = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    stale_stamp = int(datetime(2026, 12, 8, 9, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [{
        "timestamp": prior_stamp, "open": "99", "high": "102",
        "low": "98", "close": "101", "volume": "1000",
    }])
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [{
        "timestamp": stale_stamp, "open": 100, "high": 102, "low": 99,
        "close": 101, "volume": 100, "complete": True, "ticks": 1,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
    }])

    with pytest.raises(MarketDataUnavailable, match="CURRENT_SESSION_CANDLES_STALE"):
        history.fetch_strategy_history(
            "NSE:RELIANCE-EQ", "5", 23, now=now,
            socket_only_current_session=True,
        )


def test_strategy_history_uses_quota_aware_wait(monkeypatch):
    calls = []
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    fresh = {"timestamp": int(datetime(2026, 12, 8, 9, 55, tzinfo=IST).timestamp()),
             "open": "100", "high": "102", "low": "99", "close": "101", "volume": "1000"}
    monkeypatch.setattr(history, "fetch_history",
                        lambda *args, **kwargs: calls.append(kwargs) or [fresh])
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    history.fetch_strategy_history("NSE:NIFTY50-INDEX", "5", 20, now=now)
    expected_call = {"use_cache": True, "budget_wait_seconds": 1.5,
                     "cache_ttl_seconds": 45.0, "end_date": now.date()}
    # The index's current-session prefix is incomplete, so strategy history
    # performs the initial read plus one bounded tail refresh.
    assert calls == [expected_call, expected_call]


def test_index_intraday_history_cache_expires_quickly_but_equity_cache_is_session_long(monkeypatch):
    class CountingFyers:
        def __init__(self): self.calls = 0
        def history(self, payload):
            self.calls += 1
            return {"s": "ok", "candles": [[TS, "100", "102", "99", "101", "1000"]]}
    client = CountingFyers()
    clock = {"now": 100.0}
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: None)
    monkeypatch.setattr(history.time, "monotonic", lambda: clock["now"])
    history._CACHE.clear()
    history.fetch_history("NSE:NIFTY50-INDEX", "5", 1, end_date=date(2026, 12, 4), cache_ttl_seconds=45)
    clock["now"] += 46
    history.fetch_history("NSE:NIFTY50-INDEX", "5", 1, end_date=date(2026, 12, 4), cache_ttl_seconds=45)
    assert client.calls == 2
    history._CACHE.clear()
    history.fetch_history("NSE:RELIANCE-EQ", "5", 1, end_date=date(2026, 12, 4))
    clock["now"] += 3600
    history.fetch_history("NSE:RELIANCE-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert client.calls == 3


def test_daily_history_cache_persists_across_process_memory_reset(monkeypatch, tmp_path):
    today = datetime.now(IST).date()
    ts = int(datetime(today.year, today.month, today.day, 9, 15, tzinfo=IST).timestamp()) - 86400
    # Use a valid, prior-session-aligned daily timestamp; the strategy performs
    # the authoritative NSE previous-session check after this adapter returns.
    class CountingFyers:
        def __init__(self): self.calls = 0
        def history(self, payload):
            self.calls += 1
            return {"s": "ok", "candles": [[ts, "100", "102", "99", "101", "1000"]]}
    client = CountingFyers()
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: None)
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    history._CACHE.clear()
    first = history.fetch_history("NSE:PERSIST-EQ", "D", 35, end_date=today)
    assert first and client.calls == 1
    history._CACHE.clear()
    second = history.fetch_history("NSE:PERSIST-EQ", "D", 35, end_date=today)
    assert second == first
    assert client.calls == 1


def test_daily_disk_cache_rejects_corrupt_or_wrong_session_file(monkeypatch, tmp_path):
    today = datetime.now(IST).date()
    key = ("NSE:CACHE-EQ", "D", 35, today.isoformat())
    monkeypatch.setattr(history, "_DAILY_DISK_CACHE_DIR", tmp_path)
    path = history._daily_cache_path(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"key":["NSE:CACHE-EQ","D",35,"2026-01-01"],"saved_date":"2026-01-01","candles":[]}', encoding="utf-8")
    assert history._read_daily_disk_cache(key, today.replace(day=max(1,today.day-1)), today) is None


def test_strategy_history_uses_short_wait_for_intraday_and_long_wait_for_daily(monkeypatch):
    calls = []
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(kwargs)
        if resolution == "5":
            stamp = int(datetime(kwargs["end_date"].year, kwargs["end_date"].month,
                                 kwargs["end_date"].day, 9, 55, tzinfo=IST).timestamp())
            return [{"timestamp": stamp, "open": "100", "high": "102",
                     "low": "99", "close": "101", "volume": "1000"}]
        if resolution == "15":
            stamp = int(datetime(kwargs["end_date"].year, kwargs["end_date"].month,
                                 kwargs["end_date"].day, 9, 45, tzinfo=IST).timestamp())
            return [{"timestamp": stamp, "open": "100", "high": "102",
                     "low": "99", "close": "101", "volume": "1000"}]
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 20, now=now)
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "15", 30, now=now)
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "D", 35, now=now)
    assert len(calls) == 5  # 3 bounded 5m windows, one 15m request, one daily request
    assert [call["budget_wait_seconds"] for call in calls] == [1.5] * 5
    assert calls[0]["end_date"] == now.date()
    assert calls[1]["end_date"] < calls[0]["end_date"]
    assert calls[2]["end_date"] < calls[1]["end_date"]
    assert calls[3]["end_date"] == now.date()
    assert calls[4]["end_date"] == now.date()


def test_strategy_history_uses_latest_completed_5m_socket_bar_through_scanner_freshness_window(monkeypatch):
    from datetime import timezone
    from services import fyers_data_socket as socket
    now = datetime(2026, 12, 7, 13, 46, 59, tzinfo=IST)
    previous = int(datetime(2026, 12, 4, 9, 15, tzinfo=IST).timestamp())
    current = int(datetime(2026, 12, 7, 13, 40, tzinfo=IST).timestamp())
    historical = [{"timestamp": previous, "open": "100", "high": "102",
                   "low": "99", "close": "101", "volume": "1000"}]
    live_bar = {"timestamp": current, "open": 110, "high": 112, "low": 109,
                "close": 111, "volume": 500, "complete": True,
                "volume_baseline_valid": True, "ticks": 3,
                "all_constituents_socket_observed": True}
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: historical)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [live_bar])
    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 20, now=now)
    assert rows[-1]["timestamp"] == current
    assert rows[-1]["close"] == "111"
    # At 13:46:59 the 13:40–13:45 completed bar is 119s old:
    # valid under the existing 360s scanner gate, not the old 60s overlay gate.


def test_scanner_5m_history_is_loaded_in_two_bounded_windows(monkeypatch):
    from datetime import datetime
    calls = []
    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs["end_date"]))
        hour, minute = (9, 55) if not calls[:-1] else (9, 15)
        stamp = int(datetime(kwargs["end_date"].year, kwargs["end_date"].month,
                             kwargs["end_date"].day, hour, minute, tzinfo=IST).timestamp())
        return [{"timestamp": stamp, "open": "100", "high": "102",
                 "low": "99", "close": "101", "volume": "1000"}]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 16, now=now)

    assert len(calls) == 2
    assert [call[2] for call in calls] == [8, 8]
    assert calls[0][3] == date(2026, 12, 8)
    assert calls[1][3] < calls[0][3]
    # The current-session provider row is not an equity live-session fallback
    # when the socket is unavailable; only the prior-session row is retained.
    assert len(rows) == 1
    assert rows == sorted(rows, key=lambda row: row["timestamp"])


def test_scanner_history_windows_are_contiguous_and_non_overlapping(monkeypatch):
    from datetime import datetime
    requested = []
    def fake_fetch(symbol, resolution, days, **kwargs):
        end = kwargs["end_date"]
        start = end - __import__("datetime").timedelta(days=days * 2)
        requested.append((start, end))
        hour, minute = (9, 55) if len(requested) == 1 else (9, 15)
        return [{"timestamp": int(datetime(end.year, end.month, end.day,
                    hour, minute, tzinfo=IST).timestamp()),
                 "open": "100", "high": "102", "low": "99",
                 "close": "101", "volume": "1000"}]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 16,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )
    assert len(requested) == 2
    newer, older = requested
    assert older[1] == newer[0] - __import__("datetime").timedelta(days=1)


def test_stale_socket_session_uses_short_fresh_provider_tail(monkeypatch):
    from datetime import datetime
    import services.fyers_data_socket as socket

    now = datetime(2026, 12, 8, 9, 47, tzinfo=IST)
    old_day = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    fresh_today = int(datetime(2026, 12, 8, 9, 40, tzinfo=IST).timestamp())
    historical = {"timestamp": old_day, "open": "100", "high": "102",
                  "low": "99", "close": "101", "volume": "1000"}
    fresh = {"timestamp": fresh_today, "open": "101", "high": "103",
             "low": "100", "close": "102", "volume": "1200"}
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs.get("cache_ttl_seconds")))
        return [historical] if days == 1 else [fresh]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *a, **k: [])
    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 1, now=now)

    # Equity live-session candles are local-only. A fresh provider tail is
    # deliberately not substituted when the socket has no validated local bar.
    assert calls == [(1, None)]
    assert rows[-1]["timestamp"] == old_day
    assert rows[-1]["close"] == "101"



def test_strategy_history_preserves_provider_opening_prefix_and_overlays_socket_bars(monkeypatch):
    from datetime import datetime
    from services import fyers_data_socket as socket

    now = datetime(2026, 12, 8, 9, 42, tzinfo=IST)
    def stamp(hour, minute):
        return int(datetime(2026, 12, 8, hour, minute, tzinfo=IST).timestamp())

    prior = {"timestamp": int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp()),
             "open": "99", "high": "101", "low": "98", "close": "100", "volume": "900"}
    provider_session = [
        {"timestamp": stamp(9, 15), "open": "100", "high": "101", "low": "99", "close": "100", "volume": "100"},
        {"timestamp": stamp(9, 20), "open": "100", "high": "102", "low": "99", "close": "101", "volume": "120"},
        {"timestamp": stamp(9, 25), "open": "101", "high": "103", "low": "100", "close": "102", "volume": "130"},
        {"timestamp": stamp(9, 30), "open": "102", "high": "104", "low": "101", "close": "103", "volume": "140"},
    ]
    local_bars = [
        {"timestamp": stamp(9, 30), "open": 102, "high": 105, "low": 101,
         "close": 104, "volume": 50, "complete": True,
         "volume_baseline_valid": True, "ticks": 2,
         "all_constituents_socket_observed": True},
        {"timestamp": stamp(9, 35), "open": 104, "high": 106, "low": 103,
         "close": 105, "volume": 60, "complete": True,
         "volume_baseline_valid": True, "ticks": 3,
         "all_constituents_socket_observed": True},
    ]

    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [prior] + provider_session)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: local_bars)

    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 1, now=now)
    by_time = {row["timestamp"]: row for row in rows}

    assert [by_time[stamp(h, m)]["close"] for h, m in
            [(9, 15), (9, 20), (9, 25), (9, 30), (9, 35)]] == [
                "100", "101", "102", "104", "105"
            ]
    assert len(rows) == 6



def test_stale_socket_refresh_preserves_cached_current_session_opening_prefix(monkeypatch):
    from datetime import datetime
    import services.fyers_data_socket as socket

    now = datetime(2026, 12, 8, 9, 47, tzinfo=IST)
    def stamp(hour, minute):
        return int(datetime(2026, 12, 8, hour, minute, tzinfo=IST).timestamp())

    prior = {"timestamp": int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp()),
             "open": "99", "high": "101", "low": "98", "close": "100", "volume": "900"}
    cached_opening = [
        {"timestamp": stamp(9, 15), "open": "100", "high": "101", "low": "99", "close": "100", "volume": "100"},
        {"timestamp": stamp(9, 20), "open": "100", "high": "102", "low": "99", "close": "101", "volume": "120"},
    ]
    fresh_tail = [
        {"timestamp": stamp(9, 35), "open": "101", "high": "103", "low": "100", "close": "102", "volume": "150"},
        {"timestamp": stamp(9, 40), "open": "102", "high": "104", "low": "101", "close": "103", "volume": "170"},
    ]
    calls = []
    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs.get("cache_ttl_seconds")))
        return [prior] + cached_opening if days == 1 else fresh_tail

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *a, **k: [])

    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 1, now=now)
    by_time = {row["timestamp"]: row for row in rows}

    # No provider refresh or provider live-session overlay is allowed for an
    # equity when there is no fresh validated local socket candle.
    assert calls == [(1, None)]
    assert [row["timestamp"] for row in rows] == [prior["timestamp"]]



def test_strategy_history_accepts_fresh_index_socket_bars_without_volume_baseline(monkeypatch):
    from datetime import datetime
    from services import fyers_data_socket as socket
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    prior = {"timestamp": int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp()),
             "open": "99", "high": "101", "low": "98", "close": "100", "volume": "900"}
    live = {"timestamp": int(datetime(2026, 12, 8, 9, 55, tzinfo=IST).timestamp()),
            "open": 100, "high": 102, "low": 99, "close": 101,
            "volume": 0, "complete": True, "volume_baseline_valid": False,
            "volume_source": "NOT_APPLICABLE_INDEX_NO_VOLUME",
            "timestamp_source": "SOCKET_RECEIVE_TIME", "ticks": 2,
            "all_constituents_socket_observed": True}
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [prior])
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [live])
    rows = history.fetch_strategy_history("NSE:NIFTY50-INDEX", "5", 20, now=now)
    assert rows[-1]["timestamp"] == live["timestamp"]
    assert rows[-1]["close"] == "101"

def test_strategy_history_daily_resolution_is_provider_only_when_socket_connected(monkeypatch):
    from datetime import datetime
    from services import fyers_data_socket as socket

    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    daily = [{"timestamp": int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp()),
              "open": "100", "high": "102", "low": "99", "close": "101", "volume": "1000"}]
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: daily)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False
    })
    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "D", 35, now=now)
    assert rows == daily


def test_session_prefix_diagnostics_report_complete_and_missing_opening_bars():
    from datetime import timedelta
    start=datetime(2026,12,4,9,15,tzinfo=IST)
    complete=[
        {"timestamp":int((start+timedelta(minutes=5*i)).timestamp()),
         "open":"100","high":"102","low":"99","close":"101","volume":"100"}
        for i in range(3)
    ]
    moment=start+timedelta(minutes=15,seconds=5)
    history._record_session_prefix_diagnostic(
        "NSE:RELIANCE-EQ","5",complete,start.date(),moment)
    valid=history.session_prefix_diagnostics(start.date())
    assert len(valid)==1
    assert valid[0]["status"]=="VALID"
    assert valid[0]["starts_at_09_15"] is True
    assert valid[0]["observed_completed_bars"]==3
    assert valid[0]["expected_bars_through_latest"]==3
    assert valid[0]["missing_bars_through_latest"]==0

    incomplete=[complete[0],complete[2]]
    history._record_session_prefix_diagnostic(
        "NSE:HDFCBANK-EQ","5",incomplete,start.date(),moment)
    rows={row["symbol"]:row for row in history.session_prefix_diagnostics(start.date())}
    assert rows["NSE:HDFCBANK-EQ"]["status"]=="INCOMPLETE"
    assert rows["NSE:HDFCBANK-EQ"]["missing_bars_through_latest"]==1



def test_strategy_history_excludes_forming_provider_intraday_bar(monkeypatch):
    import services.fyers_data_socket as socket
    now=datetime(2026,12,8,10,2,tzinfo=IST)
    previous={"timestamp":int(datetime(2026,12,7,15,20,tzinfo=IST).timestamp()),"open":"99","high":"101","low":"98","close":"100","volume":"900"}
    completed={"timestamp":int(datetime(2026,12,8,9,55,tzinfo=IST).timestamp()),"open":"100","high":"102","low":"99","close":"101","volume":"1000"}
    forming={"timestamp":int(datetime(2026,12,8,10,0,tzinfo=IST).timestamp()),"open":"101","high":"103","low":"100","close":"102","volume":"1100"}
    monkeypatch.setattr(history,"fetch_history",lambda *args,**kwargs:[previous,completed,forming])
    monkeypatch.setattr(socket,"snapshot",lambda:{"connected":False,"recovery_required":False,"reconnect_gap_detected":False})
    monkeypatch.setattr(socket,"candle_snapshot",lambda *args,**kwargs:[])
    rows=history.fetch_strategy_history("NSE:RELIANCE-EQ","5",1,now=now)
    stamps=[row["timestamp"] for row in rows]
    assert previous["timestamp"] in stamps
    # Neither completed nor forming provider bars are live-session equity
    # strategy inputs; current-session equity bars must come from local 1m.
    assert completed["timestamp"] not in stamps
    assert forming["timestamp"] not in stamps



def test_confirmed_5m_gap_triggers_one_bounded_1m_backfill_and_rebuild(monkeypatch):
    from services import fyers_data_socket as socket

    symbol = "NSE:RELIANCE-EQ"
    session = datetime(2026, 12, 8, 9, 15, tzinfo=IST)
    base = int(session.timestamp())
    now = session.replace(minute=21)
    now_epoch = int(now.timestamp())

    with socket._LOCK:
        for timeframe in (1, 5, 15):
            socket._candles.pop((symbol, timeframe), None)
            socket._history_candles.pop((symbol, timeframe), None)
    monkeypatch.setattr(socket.time, "time", lambda: now_epoch)

    # Four observed 1m bars leave one constituent missing from the provider-
    # confirmed 09:15 5m bucket.
    with socket._LOCK:
        socket._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100 + offset, "high": 101 + offset,
                "low": 99 + offset, "close": 100.5 + offset,
                "volume": 10, "ticks": 1, "complete": False,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
                "source": "FYERS_SOCKET_1M",
            }
            for offset in (0, 1, 3, 4)
        }
    socket._rebuild_derived_candles(symbol)
    incomplete = socket.candle_snapshot(symbol, 5, completed_only=False)
    assert incomplete[0]["complete"] is False

    provider_5m = [{
        "timestamp": base, "open": "100", "high": "105",
        "low": "99", "close": "104.5", "volume": "50",
    }]
    calls = []

    def fake_fetch(fetch_symbol, resolution, days, **kwargs):
        calls.append((fetch_symbol, resolution, days, kwargs))
        one_minute_rows = [{
            "timestamp": base + offset * 60,
            "open": 100 + offset, "high": 101 + offset,
            "low": 99 + offset, "close": 100.5 + offset,
            "volume": 10,
        } for offset in range(5)]
        # Mirror fetch_history's existing _capture_history_sample behaviour.
        socket.record_history_bootstrap(
            fetch_symbol, 1, one_minute_rows, replace_existing=True
        )
        return one_minute_rows

    monkeypatch.setattr(history, "fetch_history", fake_fetch)

    recovered = history._recover_confirmed_1m_gaps(
        symbol, provider_5m, now.date(), now,
        budget_wait_seconds=1.5,
    )

    assert recovered is True
    assert len(calls) == 1
    assert calls[0][1:3] == ("1", 2)
    assert calls[0][3]["use_cache"] is False
    rebuilt = socket.candle_snapshot(symbol, 5, completed_only=False)
    assert rebuilt[0]["complete"] is True
    assert rebuilt[0]["constituent_count"] == 5
    # REST recovery restores OHLCV completeness, but does not invent live
    # tick/volume-baseline evidence for the recovered constituent.
    assert rebuilt[0]["volume_baseline_valid"] is False

    assert history._recover_confirmed_1m_gaps(
        symbol, provider_5m, now.date(), now,
        budget_wait_seconds=1.5,
    ) is False
    assert len(calls) == 1

    with socket._LOCK:
        for timeframe in (1, 5, 15):
            socket._candles.pop((symbol, timeframe), None)
            socket._history_candles.pop((symbol, timeframe), None)
