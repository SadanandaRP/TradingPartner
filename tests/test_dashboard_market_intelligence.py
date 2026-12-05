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


def test_strategy_analytics_returns_manual_closed_trade_for_audit_visibility(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import core.database as database
    from core.database import initialize_database, connect

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "analytics-audit.db")))
    initialize_database()
    with connect() as db:
        db.execute(
            """INSERT INTO positions
            (position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,opened_at,closed_at,exit_price,gross_pnl,net_pnl,strategy_managed)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            ("manual-closed-1","RELIANCE","LONG",1,"100","95","110","CLOSED",
             "2026-12-01T04:00:00+00:00","2026-12-01T05:00:00+00:00","105","5","4",0)
        )
    result = api.strategy_analytics()
    assert result["trade_count"] == 0
    assert result["excluded_trade_count"] == 1
    assert result["excluded_trades"][0]["position_id"] == "manual-closed-1"
    assert result["excluded_trades"][0]["trade_class"] == "MANUAL / LEGACY"
    assert result["excluded_trades"][0]["closed_at"] == "2026-12-01T05:00:00+00:00"
