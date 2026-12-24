"""Tests for the read-only live candle dashboard endpoint."""
from routers import api


def test_paper_candle_monitor_uses_local_socket_cache_only(monkeypatch):
    from services import candle_store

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
    monkeypatch.setattr(candle_store, "diagnostics", lambda expected_symbols=None: {
        "status": "RUNNING", "worker_alive": True, "overflow_latched": False,
        "queue_depth": 0,
    })
    monkeypatch.setattr(candle_store, "read_candles", lambda symbol, interval, limit=100:
                        calls.append((symbol, interval, limit)) or bars)

    result = api.paper_candle_monitor()

    assert calls == [("RELIANCE", 1, 100)]
    assert result["source"] == "CANDLE_STORE_READ_ONLY"
    assert result["data_access"] == "READ_ONLY_CANDLE_STORE"
    assert result["live_orders_enabled"] is False
    assert result["positions"]["PAPER-1"]["status"] == "AVAILABLE"
    assert result["positions"]["PAPER-1"]["candles"][0]["open"] == 100.0
    assert result["positions"]["PAPER-1"]["candles"][0]["volume"] == 1200.0


def test_paper_candle_monitor_reports_waiting_when_socket_is_disconnected(monkeypatch):
    from services import candle_store

    monkeypatch.setattr(api, "positions", lambda: [{
        "position_id": "PAPER-2", "symbol": "INFY", "status": "OPEN",
    }])
    monkeypatch.setattr(candle_store, "diagnostics", lambda expected_symbols=None: {
        "status": "RUNNING", "worker_alive": True, "overflow_latched": False,
        "queue_depth": 0,
    })
    monkeypatch.setattr(candle_store, "read_candles", lambda *args, **kwargs: [])

    result = api.paper_candle_monitor()

    assert result["connected"] is None
    assert result["positions"]["PAPER-2"]["status"] == "WAITING_FOR_CANDLE_STORE"
    assert result["positions"]["PAPER-2"]["candles"] == []
