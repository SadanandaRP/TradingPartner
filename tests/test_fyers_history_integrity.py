from datetime import date,datetime
from zoneinfo import ZoneInfo
import pytest
import services.fyers_history as history
from services.market_data import MarketDataUnavailable

IST=ZoneInfo("Asia/Kolkata")
TS=int(datetime(2026,12,4,9,15,tzinfo=IST).timestamp())

class FakeFyers:
    def __init__(self,candles):self.candles=candles
    def history(self,payload):return {"s":"ok","candles":self.candles}

def test_history_normalizes_milliseconds_and_validates_ohlcv(monkeypatch):
    monkeypatch.setattr(history,"get_fyers_client",lambda:FakeFyers([[TS*1000,"100","102","99","101","1000"]]))
    rows=history.fetch_history("NSE:TIMEFIX-EQ","5",1,end_date=date(2026,12,4))
    assert rows[0]["timestamp"]==TS
    assert rows[0]["volume"]=="1000"

def test_history_rejects_invalid_ohlc_and_unaligned_intraday_timestamp(monkeypatch):
    monkeypatch.setattr(history,"get_fyers_client",lambda:FakeFyers([[TS,"100","99","98","101","1000"]]))
    with pytest.raises(MarketDataUnavailable,match="OHLCV"):
        history.fetch_history("NSE:BADOHLC-EQ","5",1,end_date=date(2026,12,4))
    monkeypatch.setattr(history,"get_fyers_client",lambda:FakeFyers([[TS+1,"100","102","99","101","1000"]]))
    with pytest.raises(MarketDataUnavailable,match="aligned"):
        history.fetch_history("NSE:BADALIGN-EQ","5",1,end_date=date(2026,12,4))

def test_history_rejects_duplicate_bars_and_missing_candle_list(monkeypatch):
    row=[TS,"100","102","99","101","1000"]
    monkeypatch.setattr(history,"get_fyers_client",lambda:FakeFyers([row,row]))
    with pytest.raises(MarketDataUnavailable,match="Duplicate"):
        history.fetch_history("NSE:DUPBAR-EQ","5",1,end_date=date(2026,12,4))
    class NoCandles:
        def history(self,payload):return {"s":"ok","candles":None}
    monkeypatch.setattr(history,"get_fyers_client",lambda:NoCandles())
    with pytest.raises(MarketDataUnavailable,match="candle list"):
        history.fetch_history("NSE:NOCANDLE-EQ","5",1,end_date=date(2026,12,4))

def test_history_rejects_future_candles(monkeypatch):
    from datetime import timedelta
    today=datetime.now(IST).date()
    future=datetime(today.year,today.month,today.day,9,15,tzinfo=IST)+timedelta(days=1)
    ts=int(future.timestamp())
    monkeypatch.setattr(history,"get_fyers_client",lambda:FakeFyers([[ts,"100","102","99","101","1000"]]))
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
    monkeypatch.setattr(history, "get_fyers_client", lambda: client)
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
    monkeypatch.setattr(history, "get_fyers_client", lambda: FakeFyers([[TS, "100", "102", "99", "101", "1000"]]))
    monkeypatch.setattr(history, "assert_fyers_rest_available", lambda: None)
    monkeypatch.setattr(history, "_wait_for_depth_rate_slot", lambda **kwargs: calls.append(kwargs))
    history._CACHE.clear()
    history.fetch_history("NSE:WAITFORBUDGET-EQ", "5", 1, end_date=date(2026, 12, 4))
    assert calls == [{"max_wait_seconds": 1.5}]


def test_strategy_history_uses_quota_aware_wait(monkeypatch):
    calls = []
    monkeypatch.setattr(history, "fetch_history",
                        lambda *args, **kwargs: calls.append(kwargs) or [])
    import services.fyers_data_socket as socket
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": False, "reconnect_gap_detected": False
    })
    history.fetch_strategy_history("NSE:NIFTY50-INDEX", "5", 20)
    assert calls == [{"use_cache": True, "budget_wait_seconds": 65.0, "cache_ttl_seconds": 45.0}]


def test_index_intraday_history_cache_expires_quickly_but_equity_cache_is_session_long(monkeypatch):
    class CountingFyers:
        def __init__(self): self.calls = 0
        def history(self, payload):
            self.calls += 1
            return {"s": "ok", "candles": [[TS, "100", "102", "99", "101", "1000"]]}
    client = CountingFyers()
    clock = {"now": 100.0}
    monkeypatch.setattr(history, "get_fyers_client", lambda: client)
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
