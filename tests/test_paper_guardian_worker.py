from services import market_data
from services import fyers_data_socket
from services.paper_guardian_worker import _build_position_quote_map


def test_guardian_prefers_fresh_websocket_quote_without_rest_calls(monkeypatch):
    now = __import__("time").time()
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(fyers_data_socket, "quote_snapshot", lambda requested: {
        "bid": 100.0, "ask": 100.05, "ltp": 100.02, "volume": 10000,
        "last_trade_timestamp": int(now), "received_at": now,
    })
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols: (_ for _ in ()).throw(AssertionError("REST quote should not be used")))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda symbol: (_ for _ in ()).throw(AssertionError("depth should not be polled during routine monitoring")))
    result = _build_position_quote_map([{"symbol": symbol}])
    assert symbol in result
    assert result[symbol]["source"] == "FYERS_DATA_SOCKET"
    assert result[symbol]["quote_valid"] is True


def test_guardian_uses_rest_and_depth_only_when_socket_quote_unavailable(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(fyers_data_socket, "quote_snapshot", lambda requested: None)
    quote = {"symbol": "RELIANCE", "fyers_symbol": symbol, "source": "FYERS",
             "bid": 100.0, "ask": 100.05, "ltp": 100.02, "volume": 10000,
             "response_received_at": 1800000000.0}
    calls = {"quotes": 0, "depth": 0}
    def fetch_quotes(symbols):
        calls["quotes"] += 1
        return [quote]
    def fetch_depth(requested):
        calls["depth"] += 1
        return {"depth_valid": True, "fyers_symbol": symbol}
    monkeypatch.setattr(market_data, "fetch_live_quotes", fetch_quotes)
    monkeypatch.setattr(market_data, "fetch_live_depth", fetch_depth)
    monkeypatch.setattr(market_data, "attach_market_depth", lambda q, d: {**q, "depth_valid": True, "depth_source": "FYERS_DEPTH"})
    result = _build_position_quote_map([{"symbol": symbol}])
    assert result[symbol]["depth_valid"] is True
    assert calls == {"quotes": 1, "depth": 1}