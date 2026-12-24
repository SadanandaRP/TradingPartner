def test_fyers_candle_inspection_reads_canonical_candle_store(monkeypatch):
    from services import candle_store, fyers_connection

    expected = [
        {"timestamp": 1_800_000_000, "open": "100", "high": "101",
         "low": "99", "close": "100.5", "volume": "500", "complete": True}
    ]
    calls = {}

    def read_candles(symbol, timeframe_minutes, *, completed_only=True,
                     now_epoch=None, limit=None):
        calls.update(symbol=symbol, timeframe=timeframe_minutes,
                     completed_only=completed_only, limit=limit)
        return expected[-limit:]

    monkeypatch.setattr(candle_store, "read_candles", read_candles)
    monkeypatch.setattr(candle_store, "health", lambda: {
        "status": "RUNNING", "worker_alive": True, "queue_depth": 0,
        "last_error": None,
    })

    result = fyers_connection.fyers_data_socket_candles(
        symbol="RELIANCE", resolution=5, limit=1
    )

    assert result["source"] == "CANONICAL_CANDLE_STORE"
    assert result["fyers_symbol"] == "NSE:RELIANCE-EQ"
    assert result["candles"] == expected
    assert result["count"] == 1
    assert result["candle_store_status"] == "RUNNING"
    assert calls == {
        "symbol": "NSE:RELIANCE-EQ", "timeframe": 5,
        "completed_only": True, "limit": 1,
    }
