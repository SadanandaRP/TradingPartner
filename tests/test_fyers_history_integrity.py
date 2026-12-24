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


def _dispatching_fake_rest(client):
    def fake_rest(method, payload, **kwargs):
        callback = kwargs.get("dispatch_timestamp_callback")
        if callback is not None:
            callback(time.time())
        return getattr(client, method)(payload)
    return fake_rest


def test_history_supports_one_minute_resolution_and_validates_minute_alignment(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 16, tzinfo=IST).timestamp())
    client = FakeFyers([[stamp, "100", "102", "99", "101", "125"]])
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    rows = history.fetch_history(
        "NSE:ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4)
    )
    assert rows[0]["timestamp"] == stamp
    assert rows[0]["volume"] == "125"
    assert history.history_diagnostics(
        "NSE:ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4)
    )["source"] == "FYERS_REST"


def test_one_minute_history_rejects_non_minute_aligned_timestamp(monkeypatch):
    fake_client = FakeFyers([[TS + 1, "100", "102", "99", "101", "100"]])
    monkeypatch.setattr(
        history, "run_fyers_rest_call",
        _dispatching_fake_rest(fake_client),
    )
    with pytest.raises(MarketDataUnavailable, match="aligned"):
        history.fetch_history("NSE:BAD-ONE-MINUTE-EQ", "1", 2, end_date=date(2026, 12, 4))


def test_history_normalizes_milliseconds_and_validates_ohlcv(monkeypatch):
    fake_client = FakeFyers([[TS*1000,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    rows=history.fetch_history("NSE:TIMEFIX-EQ","5",1,end_date=date(2026,12,4))
    assert rows[0]["timestamp"]==TS
    assert rows[0]["volume"]=="1000"

def test_history_rejects_invalid_ohlc_and_unaligned_intraday_timestamp(monkeypatch):
    fake_client = FakeFyers([[TS,"100","99","98","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    with pytest.raises(MarketDataUnavailable,match="OHLCV"):
        history.fetch_history("NSE:BADOHLC-EQ","5",1,end_date=date(2026,12,4))
    fake_client = FakeFyers([[TS+1,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    with pytest.raises(MarketDataUnavailable,match="aligned"):
        history.fetch_history("NSE:BADALIGN-EQ","5",1,end_date=date(2026,12,4))

def test_history_collapses_identical_duplicate_bars_but_rejects_conflicts(monkeypatch):
    row=[TS,"100","102","99","101","1000"]
    fake_client = FakeFyers([row,row])
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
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
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    with pytest.raises(MarketDataUnavailable,match="Conflicting FYERS candle rows"):
        history.fetch_history("NSE:CONFLICTBAR-EQ","5",1,end_date=date(2026,12,4))

    class NoCandles:
        def history(self,payload):return {"s":"ok","candles":None}
    fake_client = NoCandles()
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    with pytest.raises(MarketDataUnavailable,match="candle list"):
        history.fetch_history("NSE:NOCANDLE-EQ","5",1,end_date=date(2026,12,4))

def test_history_rejects_future_candles(monkeypatch):
    from datetime import timedelta
    today=datetime.now(IST).date()
    future=datetime(today.year,today.month,today.day,9,15,tzinfo=IST)+timedelta(days=1)
    ts=int(future.timestamp())
    fake_client = FakeFyers([[ts,"100","102","99","101","1000"]])
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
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
    monkeypatch.setattr(history, "_read_daily_disk_cache", lambda *args, **kwargs: None)
    monkeypatch.setattr(history, "_read_database_history_cache", lambda *args, **kwargs: None)
    clock = {"now": 100.0}
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
    monkeypatch.setattr(history.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(history, "_read_daily_disk_cache", lambda *args, **kwargs: None)
    monkeypatch.setattr(history, "_read_database_history_cache", lambda *args, **kwargs: None)
    history._CACHE.clear()

    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert client.calls == 1

    clock["now"] += 3600
    history.fetch_history("NSE:CACHEEXPIRY-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert client.calls == 1


def test_intraday_history_passes_wait_budget_to_shared_rest_scheduler(monkeypatch):
    calls = []
    fake_client = FakeFyers([[TS, "100", "102", "99", "101", "1000"]])
    def fake_rest(method, *args, **kwargs):
        calls.append(kwargs.get("rate_limit_wait_seconds"))
        callback = kwargs.get("dispatch_timestamp_callback")
        if callback is not None:
            callback(time.time())
        return getattr(fake_client, method)(args[0])
    monkeypatch.setattr(history, "run_fyers_rest_call", fake_rest)
    history._CACHE.clear()
    history.fetch_history("NSE:WAITFORBUDGET-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert calls == [1.5]


def test_strategy_history_uses_quota_aware_wait(monkeypatch):
    calls = []
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    fresh = {"timestamp": int(datetime(2026, 12, 8, 9, 55, tzinfo=IST).timestamp()),
             "open": "100", "high": "102", "low": "99", "close": "101", "volume": "1000"}
    monkeypatch.setattr(history, "fetch_history",
                        lambda *args, **kwargs: calls.append(kwargs) or [fresh])
    import services.fyers_data_socket as socket
    from services import candle_store
    monkeypatch.setattr(socket, "connection_snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(candle_store, "read_candles", lambda *args, **kwargs: [])
    history.fetch_strategy_history("NSE:NIFTY50-INDEX", "5", 20, now=now)
    # Index freshness may request one bounded provider tail. Intraday bootstrap
    # is not independently dispatched by the scanner's history reader.
    assert len(calls) == 1
    assert calls[0]["use_cache"] is True
    assert calls[0]["budget_wait_seconds"] == 1.5
    assert calls[0]["cache_ttl_seconds"] == 45.0
    assert calls[0]["end_date"] == now.date()
    assert calls[0]["require_cached"] is False


def test_index_intraday_history_cache_expires_quickly_but_equity_cache_is_session_long(monkeypatch):
    class CountingFyers:
        def __init__(self): self.calls = 0
        def history(self, payload):
            self.calls += 1
            return {"s": "ok", "candles": [[TS, "100", "102", "99", "101", "1000"]]}
    client = CountingFyers()
    clock = {"now": 100.0}
    fake_client = client
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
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
    monkeypatch.setattr(history, "run_fyers_rest_call", _dispatching_fake_rest(fake_client))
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


def test_strategy_history_uses_candle_store_for_intraday_and_configured_daily_wait(monkeypatch):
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
    from services import candle_store
    monkeypatch.setattr(socket, "connection_snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    monkeypatch.setattr(candle_store, "read_candles", lambda *args, **kwargs: [])
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 20, now=now)
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "15", 30, now=now)
    history.fetch_strategy_history("NSE:RELIANCE-EQ", "D", 35, now=now)
    assert len(calls) == 1
    assert calls[0]["budget_wait_seconds"] == 1.5
    assert calls[0]["end_date"] == now.date()


def test_scanner_5m_history_is_read_from_candle_store_without_rest_fallback(monkeypatch):
    from datetime import datetime
    from services import candle_store, fyers_data_socket as socket
    now = datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    calls = []
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: calls.append(kwargs) or [])
    monkeypatch.setattr(candle_store, "read_candles", lambda *args, **kwargs: [])
    monkeypatch.setattr(socket, "connection_snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    rows = history.fetch_strategy_history("NSE:RELIANCE-EQ", "5", 16, now=now)
    assert rows == []
    assert calls == []


def test_scanner_history_windows_are_not_dispatched_by_the_live_scanner(monkeypatch):
    from datetime import datetime
    from services import candle_store, fyers_data_socket as socket
    calls = []
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: calls.append(kwargs) or [])
    monkeypatch.setattr(candle_store, "read_candles", lambda *args, **kwargs: [])
    monkeypatch.setattr(socket, "connection_snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    rows = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 16,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )
    assert rows == []
    assert calls == []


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


def test_automatic_1m_gap_backfill_path_is_not_part_of_history_service():
    # Gaps are exposed as diagnostics. Startup owns history requests and the
    # WebSocket builder owns current-session candles; no scanner/socket gap
    # repair helper is allowed to dispatch hidden REST requests.
    assert not hasattr(history, "_recover_confirmed_1m_gaps")
    assert "require_cached" in __import__("inspect").signature(history.fetch_history).parameters
