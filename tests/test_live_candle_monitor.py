"""Tests for the read-only live candle dashboard endpoint."""
from routers import api


def test_paper_candle_monitor_uses_local_socket_cache_only(monkeypatch):
    from services import fyers_data_socket as stream

    opened = [{
        "position_id": "PAPER-1",
        "symbol": "RELIANCE",
        "status": "OPEN",
    }]
    bars = [{
        "timestamp": 1796375700,
        "open": 100.0,
        "high": 101.0,
        "low": 99.5,
        "close": 100.5,
        "volume": 1200,
        "complete": False,
        "volume_baseline_valid": True,
    }]
    calls = []
    monkeypatch.setattr(api, "positions", lambda: opened)
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True,
        "recovery_required": False,
        "symbol_health": {
            "NSE:RELIANCE-EQ": {
                "quote_fresh": True,
                "last_trade_age_seconds": 1.2,
            }
        },
    })
    monkeypatch.setattr(stream, "candle_snapshot", lambda symbol, minutes, completed_only:
                        calls.append((symbol, minutes, completed_only)) or bars)

    result = api.paper_candle_monitor()

    assert calls == [("NSE:RELIANCE-EQ", 1, False)]
    assert result["source"] == "FYERS_WEBSOCKET"
    assert result["data_access"] == "LOCAL_SOCKET_CACHE"
    assert result["live_orders_enabled"] is False
    assert result["positions"]["PAPER-1"]["status"] == "LIVE"
    assert result["positions"]["PAPER-1"]["candles"][0]["open"] == 100.0
    assert result["positions"]["PAPER-1"]["candles"][0]["volume"] == 1200.0


def test_paper_candle_monitor_reports_waiting_when_socket_is_disconnected(monkeypatch):
    from services import fyers_data_socket as stream

    monkeypatch.setattr(api, "positions", lambda: [{
        "position_id": "PAPER-2", "symbol": "INFY", "status": "OPEN",
    }])
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": False,
        "recovery_required": False,
        "symbol_health": {},
    })
    monkeypatch.setattr(stream, "candle_snapshot", lambda *args, **kwargs: [])

    result = api.paper_candle_monitor()

    assert result["connected"] is False
    assert result["positions"]["PAPER-2"]["status"] == "WAITING"
    assert result["positions"]["PAPER-2"]["candles"] == []
