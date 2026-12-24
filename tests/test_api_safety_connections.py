from types import SimpleNamespace
import pytest
import core.database as database
from core.database import initialize_database,connect
from recovery.kill_switch import entries_blocked

def test_dashboard_kill_switch_activates_hierarchy_and_journal_atomically(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"kill.db")))
    initialize_database()
    from routers.api import kill
    result=kill()
    assert result["hierarchical_level"]=="ACCOUNT_FREEZE"
    with connect() as db:
        assert entries_blocked(db) is True
        assert db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()["value"]=="ON"
        assert db.execute("SELECT COUNT(*) FROM journal WHERE event_type='OPERATOR_KILL_SWITCH'").fetchone()[0]==1

def test_dashboard_kill_switch_rolls_back_if_journal_append_fails(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"kill-rollback.db")))
    initialize_database()
    import routers.api as api
    def fail(*args,**kwargs):raise RuntimeError("journal failure")
    monkeypatch.setattr(api,"append_event_in_transaction",fail)
    with pytest.raises(RuntimeError,match="journal failure"):api.kill()
    with connect() as db:
        assert entries_blocked(db) is False
        row=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
        assert row is None or row["value"]!="ON"
        assert db.execute("SELECT COUNT(*) FROM journal WHERE event_type='OPERATOR_KILL_SWITCH'").fetchone()[0]==0


def test_healthz_exposes_safe_worker_diagnostics_without_tokens():
    import app as application

    result = application.healthz()
    assert result["paper_only"] is True
    assert result["live_orders_enabled"] is False
    assert set(result["workers"]) == {
        "paper_guardian", "research_scanner", "fyers_read_only_socket", "premarket_intelligence",
        "candle_store", "quote_snapshot_store", "rolling_indicators", "startup_alignment",
    }
    assert result["workers"]["candle_store"]["live_orders_enabled"] is False
    assert result["workers"]["startup_alignment"]["live_orders_enabled"] is False
    assert result["workers"]["paper_guardian"]["live_orders_enabled"] is False
    assert result["workers"]["research_scanner"]["live_orders_enabled"] is False
    assert result["workers"]["fyers_read_only_socket"]["live_orders_enabled"] is False
    serialized = str(result).lower()
    assert "access_token" not in serialized
    assert "app_secret" not in serialized

def test_fastapi_lifespan_starts_and_stops_all_background_services(monkeypatch):
    import asyncio
    import app as application
    import services.paper_guardian_worker as guardian
    import services.research_scanner_worker as scanner
    import services.premarket_intelligence as premarket
    import services.candle_store as candle_store
    import services.quote_snapshot_store as quote_store
    import services.rolling_indicators as rolling
    import services.scanner_history_preload as history
    import services.deferred_research_scheduler as scheduler
    import services.startup_alignment as alignment
    import services.fyers_data_socket as socket

    started = []
    stopped = []

    monkeypatch.setattr(candle_store, "start_worker", lambda: started.append("candle_store"))
    monkeypatch.setattr(alignment, "initialize_startup_alignment", lambda: started.append("startup_alignment"))
    monkeypatch.setattr(quote_store, "start_worker", lambda: started.append("quote_store"))
    monkeypatch.setattr(guardian, "start_guardian_worker", lambda: started.append("guardian"))
    monkeypatch.setattr(rolling, "start_rolling_indicator_worker", lambda: started.append("rolling"))
    monkeypatch.setattr(history, "defer_history_preload_until_auth", lambda: started.append("history_deferred"))
    monkeypatch.setattr(scanner, "start_research_scanner", lambda: started.append("scanner"))
    monkeypatch.setattr(premarket, "start_premarket_worker", lambda: started.append("premarket"))
    monkeypatch.setattr(scheduler, "start_scheduler", lambda: started.append("scheduler"))

    monkeypatch.setattr(alignment, "stop_startup_alignment", lambda: stopped.append("startup_alignment"))
    monkeypatch.setattr(quote_store, "stop_worker", lambda **kwargs: stopped.append("quote_store") or {"worker_alive": False})
    monkeypatch.setattr(socket, "stop_fyers_data_socket", lambda: stopped.append("socket") or {})
    monkeypatch.setattr(rolling, "stop_rolling_indicator_worker", lambda: stopped.append("rolling") or {})
    monkeypatch.setattr(guardian, "stop_guardian_worker", lambda: stopped.append("guardian") or {})
    monkeypatch.setattr(scanner, "stop_research_scanner", lambda: stopped.append("scanner") or {})
    monkeypatch.setattr(history, "stop_history_preload_worker", lambda: stopped.append("history") or {})
    monkeypatch.setattr(premarket, "stop_premarket_worker", lambda: stopped.append("premarket") or {})
    monkeypatch.setattr(scheduler, "stop_scheduler", lambda: stopped.append("scheduler") or {})
    monkeypatch.setattr(candle_store, "stop_worker", lambda **kwargs: {"worker_alive": False})

    async def exercise_lifespan():
        async with application.app.router.lifespan_context(application.app):
            assert started == [
                "candle_store", "startup_alignment", "quote_store", "guardian",
                "rolling", "history_deferred", "scanner", "premarket", "scheduler",
            ]

    asyncio.run(exercise_lifespan())
    assert set(stopped) == {
        "startup_alignment", "quote_store", "socket", "rolling", "guardian",
        "scanner", "history", "premarket", "scheduler",
    }



def test_quote_sse_stream_is_bounded_for_graceful_shutdown(monkeypatch):
    import asyncio
    import routers.api as api

    monkeypatch.setattr(api, "_QUOTE_STREAM_MAX_SECONDS", 0.0)
    response = api.socket_quote_stream()

    async def exercise_stream():
        iterator = response.body_iterator
        first = await anext(iterator)
        assert first == "retry: 1000\n\n"
        with pytest.raises(StopAsyncIteration):
            await anext(iterator)

    asyncio.run(exercise_stream())


def test_quote_sse_stream_emits_a_valid_reconnect_and_data_frame(monkeypatch):
    import asyncio
    import routers.api as api

    monkeypatch.setattr(api, "_QUOTE_STREAM_MAX_SECONDS", 1.0)
    monkeypatch.setattr(api, "socket_quotes", lambda: {"status": "VALID"})
    response = api.socket_quote_stream()

    async def exercise_stream():
        iterator = response.body_iterator
        assert await anext(iterator) == "retry: 1000\n\n"
        assert await anext(iterator) == 'data: {"status":"VALID"}\n\n'
        with pytest.raises(StopAsyncIteration):
            await anext(iterator)

    asyncio.run(exercise_stream())
