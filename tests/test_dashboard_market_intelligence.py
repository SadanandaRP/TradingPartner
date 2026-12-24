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


def test_dashboard_quote_snapshot_leaves_depth_for_fast_independent_rotation(monkeypatch):
    rows = [{
        "symbol": "RELIANCE",
        "fyers_symbol": "NSE:RELIANCE-EQ",
        "ltp": 1327.2,
        "bid": None,
        "ask": None,
        "quote_valid": False,
        "entry_eligible": False,
        "quality_reasons": [],
        "entry_rejection_reasons": [],
    }]
    monkeypatch.setattr(api, "fetch_live_quotes", lambda: [dict(rows[0])])
    monkeypatch.setattr(
        api, "fetch_live_depth",
        lambda symbol: (_ for _ in ()).throw(AssertionError("dashboard snapshot must not make depth calls")),
    )

    snapshot, quality = api._dashboard_quote_snapshot()

    assert snapshot[0]["depth_status"] == "NOT_CHECKED"
    assert snapshot[0]["depth_valid"] is False
    assert quality["depth_pending_symbols"] == 1
    assert quality["entry_authorized"] is False


def test_dashboard_depth_scheduler_round_robins_and_enforces_seven_second_gate(monkeypatch):
    import time
    from services.market_data import WATCHLIST

    monkeypatch.setattr(api, "_DASHBOARD_DEPTH_CURSOR", 0)
    monkeypatch.setattr(api, "_DASHBOARD_DEPTH_LAST_REQUEST", time.monotonic() - 10)

    first, wait = api._next_dashboard_depth_symbol()
    assert first == list(WATCHLIST.values())[0]
    assert wait == 0

    throttled, retry_after = api._next_dashboard_depth_symbol()
    assert throttled is None
    assert 0 < retry_after <= api._DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS

    monkeypatch.setattr(
        api, "_DASHBOARD_DEPTH_LAST_REQUEST",
        time.monotonic() - api._DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS - 0.1,
    )
    second, wait = api._next_dashboard_depth_symbol()
    assert second == list(WATCHLIST.values())[1]
    assert wait == 0


def test_socket_quote_endpoint_exposes_level_one_bid_ask_without_entry_authority(monkeypatch):
    import time
    from services import quote_snapshot_store

    now = time.time()
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(api, "WATCHLIST", {"RELIANCE": symbol})
    monkeypatch.setattr(quote_snapshot_store, "snapshot", lambda: {
        "status": "RUNNING", "worker_alive": True, "symbols_fresh": 1,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "ltp": 100.0,
            "bid": 99.95, "ask": 100.05, "change": 1.0, "change_pct": 1.01,
            "volume": 1000, "last_trade_timestamp": now, "received_at": now,
            "source": "FYERS_DATA_SOCKET",
        }
    })
    monkeypatch.setattr(quote_snapshot_store, "read_depths", lambda symbols, max_age_seconds=15: {})
    monkeypatch.setattr(api, "_socket_diagnostics_snapshot", lambda: {
        "connected": True, "transport_connected": True,
        "diagnostic_snapshot_available": True, "feed_diagnostics": {},
    })

    result = api.socket_quotes()
    assert result["items"][0]["bid"] == 99.95
    assert result["items"][0]["ask"] == 100.05
    assert result["items"][0]["socket_fresh"] is True
    assert result["items"][0]["source"] == "FYERS_QUOTE_SNAPSHOT_STORE"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_market_quote_stream_pushes_coalesced_snapshot_events(monkeypatch):
    import asyncio
    from services import fyers_data_socket as stream

    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True, "status": "CONNECTED",
        "messages_received": 12, "depth_messages_received": 4,
    })
    monkeypatch.setattr(api, "socket_quotes", lambda: {
        "connected": True, "fresh_symbols": 50, "symbols_expected": 50,
        "items": [{"symbol": "RELIANCE", "ltp": 100.0}],
        "entry_authorized": False, "live_orders_enabled": False,
    })

    response = api.socket_quote_stream()
    assert response.media_type == "text/event-stream"
    assert response.headers["cache-control"] == "no-cache, no-transform"

    async def read_first_event():
        iterator = response.body_iterator
        retry = await anext(iterator)
        event = await anext(iterator)
        await iterator.aclose()
        return retry, event

    retry, event = asyncio.run(read_first_event())
    assert retry == "retry: 1000\n\n"
    assert event.startswith("data: ")
    assert '"fresh_symbols":50' in event
    assert '"entry_authorized":false' in event
    assert '"live_orders_enabled":false' in event


def test_dashboard_uses_socket_without_rest_while_scanner_has_priority(monkeypatch):
    import time

    now = time.time()
    monkeypatch.setattr(api, "_scanner_priority_active", lambda: True)
    monkeypatch.setattr(api, "socket_quotes", lambda: {
        "items": [{
            "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
            "bid": 99.95, "ask": 100.05, "ltp": 100.0, "volume": 1000,
            "last_trade_timestamp": now, "received_at": now,
            "socket_fresh": True, "depth_valid": False, "depth_fresh": False,
            "change": 1.0, "change_pct": 1.01,
        }],
        "entry_authorized": False, "live_orders_enabled": False,
    })
    monkeypatch.setattr(
        api, "fetch_live_quotes",
        lambda: (_ for _ in ()).throw(AssertionError("scanner-priority dashboard must not call REST")),
    )

    rows, quality = api._dashboard_quote_snapshot()

    assert rows[0]["ltp"] == 100.0
    assert rows[0]["breadth_valid"] is True
    assert rows[0]["entry_eligible"] is False
    assert rows[0]["depth_status"] == "NOT_CHECKED"
    assert quality["display_mode"] == "FYERS_WEBSOCKET_DURING_SCANNER_PRIORITY"
    assert quality["entry_authorized"] is False


def test_dashboard_depth_endpoint_yields_while_scanner_has_priority(monkeypatch):
    monkeypatch.setattr(api, "_scanner_priority_active", lambda: True)
    monkeypatch.setattr(
        api, "_next_dashboard_depth_symbol",
        lambda: (_ for _ in ()).throw(AssertionError("depth scheduler must yield during scanner run")),
    )
    monkeypatch.setattr(
        api, "fetch_live_depth",
        lambda symbol: (_ for _ in ()).throw(AssertionError("no dashboard REST depth request during scanner run")),
    )

    result = api.next_dashboard_depth()

    assert result["status"] == "THROTTLED"
    assert result["reason"] == "SCANNER_REST_PRIORITY"
    assert result["entry_authorized"] is False
