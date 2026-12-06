"""Mocked tests for the read-only FYERS streaming adapter."""
from datetime import datetime
from zoneinfo import ZoneInfo
import time

from services import fyers_data_socket as stream
from services import market_data

IST = ZoneInfo("Asia/Kolkata")


def test_symbol_update_is_normalized_and_local_candles_are_built(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    fake_now = [stamp + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._state["messages_received"] = 0

    first = {
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
        "bid_price": 99.95, "ask_price": 100.0,
        "last_traded_time": stamp, "exch_feed_time": stamp,
        "vol_traded_today": 1000, "open_price": 99.0,
        "high_price": 100.0, "low_price": 98.5, "prev_close_price": 98.0,
    }
    assert stream.handle_message(first) is True
    fake_now[0] = stamp + 66
    second = {**first, "ltp": 100.2, "last_traded_time": stamp + 65, "vol_traded_today": 1200}
    assert stream.handle_message(second) is True

    quote = stream.quote_snapshot("NSE:RELIANCE-EQ")
    assert quote["ltp"] == 100.2
    assert quote["source"] == "FYERS_DATA_SOCKET"

    bars = stream.candle_snapshot("NSE:RELIANCE-EQ", 5, completed_only=False)
    assert len(bars) == 1
    assert bars[0]["open"] == 100.0
    assert bars[0]["high"] == 100.2
    assert bars[0]["close"] == 100.2
    assert bars[0]["volume"] == 200

    fifteen = stream.candle_snapshot("NSE:RELIANCE-EQ", 15, completed_only=False)
    assert len(fifteen) == 1
    assert fifteen[0]["open"] == 100.0
    assert fifteen[0]["close"] == 100.2
    assert fifteen[0]["volume"] == 200

    # Delayed exchange updates must not roll the latest quote or candles back.
    stale = {**second, "ltp": 99.0, "last_traded_time": stamp + 30, "vol_traded_today": 1100}
    assert stream.handle_message(stale) is False
    assert stream.quote_snapshot("NSE:RELIANCE-EQ")["ltp"] == 100.2


def test_unknown_or_malformed_socket_messages_are_ignored():
    assert stream.handle_message({"type": "cn", "symbol": "NSE:RELIANCE-EQ"}) is False
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:NOT-SUBSCRIBED-EQ", "ltp": 100,
        "last_traded_time": int(time.time()),
    }) is False
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 0,
        "last_traded_time": int(time.time()),
    }) is False


def test_scanner_uses_fresh_socket_quotes_without_rest_depth_calls(monkeypatch):
    now = int(time.time())
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: (_ for _ in ()).throw(
        AssertionError("REST quotes should not be called when all socket symbols are fresh")
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda symbol: (_ for _ in ()).throw(
        AssertionError("REST depth is reserved for final entry validation")
    ))

    def quote_snapshot(symbol, max_age_seconds=15.0):
        return {
            "symbol": symbol, "ltp": 100.0, "bid": 99.98, "ask": 100.02,
            "volume": 10000, "last_trade_timestamp": now,
            "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
        }

    monkeypatch.setattr(stream, "quote_snapshot", quote_snapshot)
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert len(rows) == 1
    assert rows[0]["source"] == "FYERS_DATA_SOCKET"
    assert rows[0]["quote_valid"] is True
    assert rows[0]["depth_valid"] is False
    assert rows[0]["entry_eligible"] is False
    assert "DEPTH_REQUIRED_FOR_ENTRY" in rows[0]["entry_rejection_reasons"]


def test_rest_rate_limit_applies_retry_after_backoff(monkeypatch):
    import pytest
    from services import market_data as md

    monkeypatch.setattr(md.time, "time", lambda: 1000.0)
    with md._REST_COOLDOWN_LOCK:
        md._REST_COOLDOWN_UNTIL = 0.0
    md.record_fyers_rate_limit({"code": 429, "message": "Too Many Requests", "retry_after": 25})
    with pytest.raises(md.MarketDataUnavailable, match="paused"):
        md.assert_fyers_rest_available()
    with md._REST_COOLDOWN_LOCK:
        md._REST_COOLDOWN_UNTIL = 0.0


def test_index_symbols_are_aggregated_too(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
    message = {
        "type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 26000,
        "last_traded_time": stamp, "vol_traded_today": 100,
    }
    assert stream.handle_message(message) is True
    assert len(stream.candle_snapshot("NSE:NIFTY50-INDEX", 5, completed_only=False)) == 1
    assert len(stream.candle_snapshot("NSE:NIFTY50-INDEX", 15, completed_only=False)) == 1
