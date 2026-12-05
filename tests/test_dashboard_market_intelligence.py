from routers import api


def test_dashboard_uses_fyers_market_intelligence(monkeypatch):
    intelligence = {
        "market_session": {"status": "CLOSED_WEEKEND", "label": "CLOSED · WEEKEND"},
        "regime": {
            "regime": "BULL_TREND",
            "entries_allowed": False,
            "is_current": False,
            "data_basis": "LAST_COMPLETED_SESSION_CANDLES",
        },
        "source": "FYERS_HISTORICAL_AND_QUOTES",
        "entry_authorized": False,
        "live_orders_enabled": False,
    }
    monkeypatch.setattr(api, "_quotes_or_empty", lambda: ([], {"source": "FYERS"}))
    monkeypatch.setattr(api, "market_intelligence_snapshot", lambda: intelligence)
    monkeypatch.setattr(api, "positions", lambda: [])
    monkeypatch.setattr(api, "paper_performance", lambda: {})
    monkeypatch.setattr(api, "system_health", lambda quotes: {})
    monkeypatch.setattr(api, "verify_chain", lambda: {"valid": True, "checked": 0})

    result = api.dashboard()

    assert result["regime"]["regime"] == "BULL_TREND"
    assert result["regime"]["is_current"] is False
    assert result["market_session"]["status"] == "CLOSED_WEEKEND"
    assert result["market_intelligence_source"] == "FYERS_HISTORICAL_AND_QUOTES"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
