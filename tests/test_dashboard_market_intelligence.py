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


def test_dashboard_quote_snapshot_uses_store_and_leaves_depth_for_independent_rotation(monkeypatch):
    import time
    from services import quote_snapshot_store

    symbol = "NSE:RELIANCE-EQ"
    now = time.time()
    monkeypatch.setattr(api, "WATCHLIST", {"RELIANCE": symbol})
    monkeypatch.setattr(api, "_DASHBOARD_INDEX_SYMBOLS", ())
    monkeypatch.setattr(quote_snapshot_store, "snapshot", lambda: {
        "worker_alive": True, "last_error": None,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "ltp": 1327.2,
            "bid": None, "ask": None, "volume": 1000,
            "last_trade_timestamp": now, "received_at": now,
            "source": "FYERS_DATA_SOCKET",
        }
    })
    monkeypatch.setattr(api, "fetch_live_quotes",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("dashboard must not dispatch REST")))

    equities, indices, error = api._dashboard_quote_snapshot()

    assert indices == []
    assert error is None
    assert equities[0]["ltp"] == 1327.2
    assert equities[0]["depth_status"] == "NOT_CHECKED"
    assert equities[0]["depth_valid"] is False
    assert equities[0]["breadth_valid"] is True
    assert equities[0]["entry_eligible"] is False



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


def test_dashboard_quote_snapshot_uses_canonical_store_without_rest_during_scanner_priority(monkeypatch):
    import time
    from services import quote_snapshot_store

    now = time.time()
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(api, "_scanner_priority_active", lambda: True)
    monkeypatch.setattr(api, "WATCHLIST", {"RELIANCE": symbol})
    monkeypatch.setattr(api, "_DASHBOARD_INDEX_SYMBOLS", ())
    monkeypatch.setattr(quote_snapshot_store, "snapshot", lambda: {
        "worker_alive": True, "last_error": None,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "bid": 99.95, "ask": 100.05,
            "ltp": 100.0, "volume": 1000, "last_trade_timestamp": now,
            "received_at": now, "source": "FYERS_DATA_SOCKET",
        }
    })
    monkeypatch.setattr(api, "fetch_live_quotes",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("dashboard must not call REST")))

    rows, indices, error = api._dashboard_quote_snapshot()

    assert rows[0]["ltp"] == 100.0
    assert rows[0]["breadth_valid"] is True
    assert rows[0]["entry_eligible"] is False
    assert rows[0]["depth_status"] == "NOT_CHECKED"
    assert indices == []
    assert error is None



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


def test_quote_snapshot_store_covers_equities_and_both_index_instruments():
    from services.quote_snapshot_store import _expected_symbols
    from services.market_data import WATCHLIST

    expected = _expected_symbols()
    assert expected[:len(WATCHLIST)] == list(WATCHLIST.values())
    assert expected[-2:] == ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"]
    assert len(expected) == len(WATCHLIST) + 2


def test_dashboard_index_quotes_use_exchange_observation_time_without_entry_authority(monkeypatch):
    import time
    from services import quote_snapshot_store

    now = time.time()
    equity = "NSE:RELIANCE-EQ"
    nifty = "NSE:NIFTY50-INDEX"
    vix = "NSE:INDIAVIX-INDEX"
    monkeypatch.setattr(api, "WATCHLIST", {"RELIANCE": equity})
    monkeypatch.setattr(api, "_DASHBOARD_INDEX_SYMBOLS", (nifty, vix))
    monkeypatch.setattr(quote_snapshot_store, "snapshot", lambda: {
        "worker_alive": True, "last_error": None,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        equity: {"symbol": equity, "ltp": 100.0, "bid": 99.95, "ask": 100.05,
                 "volume": 1000, "last_trade_timestamp": now, "received_at": now},
        nifty: {"symbol": nifty, "ltp": 24000.0, "bid": None, "ask": None,
                "volume": 0, "last_trade_timestamp": None,
                "observation_timestamp": now, "exchange_feed_time": now, "received_at": now},
        vix: {"symbol": vix, "ltp": 14.0, "bid": None, "ask": None,
              "volume": 0, "last_trade_timestamp": None,
              "observation_timestamp": now, "exchange_feed_time": now, "received_at": now},
    })

    equities, indices, error = api._dashboard_quote_snapshot()

    assert error is None
    assert len(equities) == 1 and equities[0]["quote_fresh"] is True
    assert len(indices) == 2
    assert all(row["quote_fresh"] is True and row["breadth_valid"] is True for row in indices)
    assert all(row["quote_valid"] is False and row["entry_eligible"] is False for row in indices)
