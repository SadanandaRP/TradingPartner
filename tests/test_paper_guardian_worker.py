from decimal import Decimal
import pytest
from services import market_data
from services import quote_snapshot_store
from services.paper_guardian_worker import _build_position_quote_map


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})


def test_guardian_prefers_fresh_quote_store_observation_without_rest_calls(monkeypatch):
    now = __import__("time").time()
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda requested, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
            "bid": 100.0, "ask": 100.05, "ltp": 100.02, "volume": 10000,
            "last_trade_timestamp": int(now), "received_at": now,
        }
    })
    monkeypatch.setattr(quote_snapshot_store, "read_depths", lambda *a, **k: {})
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda *a, **k: (
        (_ for _ in ()).throw(AssertionError("guardian must not dispatch REST quotes"))
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda *a, **k: (
        (_ for _ in ()).throw(AssertionError("routine monitoring must not poll REST depth"))
    ))
    result = _build_position_quote_map([{"symbol": symbol, "side": "LONG", "quantity": 1}])
    assert symbol in result
    assert result[symbol]["source"] == "FYERS_DATA_SOCKET"
    assert result[symbol]["quote_source"] == "FYERS_QUOTE_SNAPSHOT_STORE"
    assert result[symbol]["quote_valid"] is True


def test_guardian_fails_closed_without_quote_store_observation_and_never_falls_back_to_rest(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    calls = {"quotes": 0, "depth": 0}
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda *a, **k: {})
    monkeypatch.setattr(quote_snapshot_store, "read_depths", lambda *a, **k: {})
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda *a, **k: (
        calls.__setitem__("quotes", calls["quotes"] + 1) or []
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda *a, **k: (
        calls.__setitem__("depth", calls["depth"] + 1) or {}
    ))
    result = _build_position_quote_map([{"symbol": symbol, "side": "LONG", "quantity": 1}])
    assert result == {}
    assert calls == {"quotes": 0, "depth": 0}


def test_routine_guardian_monitoring_does_not_request_l2_depth(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from datetime import datetime as RealDateTime, timezone
    import time
    import core.database as database
    from core.database import initialize_database
    import services.paper_guardian as guardian
    from services.paper_broker import open_position

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "guardian.db")))
    initialize_database()
    position = open_position(
        "NSE:AAA-EQ", "LONG", 1, "100.00", "100.05", "98.50", "104.00",
        strategy_managed=False, tick_size="0.05",
    )
    now = time.time()
    class DaytimeDateTime(RealDateTime):
        @classmethod
        def now(cls, tz=None):
            base = RealDateTime.now(timezone.utc).replace(hour=4, minute=0, second=0, microsecond=0)
            return base if tz is None else base.astimezone(tz)
    monkeypatch.setattr(guardian, "datetime", DaytimeDateTime)
    monkeypatch.setattr(guardian, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(guardian, "_close_with_verified_depth",
                        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("no exit should request depth")))
    quote = {
        "symbol": "AAA", "fyers_symbol": "NSE:AAA-EQ", "source": "FYERS_DATA_SOCKET",
        "bid": 100.00, "ask": 100.05, "ltp": 100.02, "volume": 10000,
        "timestamp": int(now), "last_trade_timestamp": int(now),
        "response_received_at": now, "received_at": now,
    }
    actions = guardian.manage_strategy_positions({"NSE:AAA-EQ": quote})
    assert actions == []
    assert position["status"] == "OPEN"


def test_guardian_requests_verified_depth_only_when_exit_condition_triggers(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from datetime import datetime as RealDateTime, timezone
    import time
    import core.database as database
    from core.database import initialize_database
    import services.paper_guardian as guardian
    from services.paper_broker import open_position

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "guardian-exit.db")))
    initialize_database()
    position = open_position(
        "NSE:AAA-EQ", "LONG", 1, "100.00", "100.05", "98.50", "104.00",
        strategy_managed=False, tick_size="0.05",
    )
    class DaytimeDateTime(RealDateTime):
        @classmethod
        def now(cls, tz=None):
            base = RealDateTime.now(timezone.utc).replace(hour=4, minute=0, second=0, microsecond=0)
            return base if tz is None else base.astimezone(tz)
    monkeypatch.setattr(guardian, "datetime", DaytimeDateTime)
    monkeypatch.setattr(guardian, "get_clock_health", lambda: {"status": "VALID"})
    calls = []
    monkeypatch.setattr(guardian, "_close_with_verified_depth",
                        lambda p, q, reason: calls.append((p["position_id"], reason)) or {"status": "CLOSED"})
    now = time.time()
    quote = {
        "symbol": "AAA", "fyers_symbol": "NSE:AAA-EQ", "source": "FYERS_DATA_SOCKET",
        "bid": 98.00, "ask": 98.05, "ltp": 98.02, "volume": 10000,
        "timestamp": int(now), "last_trade_timestamp": int(now),
        "response_received_at": now, "received_at": now,
    }
    actions = guardian.manage_strategy_positions({"NSE:AAA-EQ": quote})
    assert calls == [(position["position_id"], "AUTO_STOP")]
    assert actions[0]["action"] == "CLOSED"


def test_guardian_worker_lifecycle_is_visible_and_stoppable():
    from services import paper_guardian_worker as worker

    before = worker.snapshot()
    assert before["live_orders_enabled"] is False
    started = worker.start_guardian_worker()
    assert started["thread_alive"] is True
    running = worker.snapshot()
    assert running["status"] in {"RUNNING", "STOPPED"}
    assert "last_heartbeat_at" in running
    stopped = worker.stop_guardian_worker()
    assert stopped["thread_alive"] is False
    assert stopped["status"] == "STOPPED"
    assert stopped["live_orders_enabled"] is False


def test_guardian_trails_past_ten_r_and_does_not_exit_at_reference_target(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from datetime import datetime as RealDateTime, timezone
    import time
    import core.database as database
    from core.database import initialize_database
    import services.paper_guardian as guardian
    from services.paper_broker import open_position, positions

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "uncapped-guardian.db")))
    initialize_database()
    class DaytimeDateTime(RealDateTime):
        @classmethod
        def now(cls, tz=None):
            base = RealDateTime.now(timezone.utc).replace(hour=4, minute=0, second=0, microsecond=0)
            return base if tz is None else base.astimezone(tz)
    # Keep the position's creation and subsequent guardian journal events on
    # the same deterministic test clock; otherwise the fake market-session
    # clock moves backwards relative to the real-time opening event.
    import services.paper_broker as paper_broker
    import core.journal as journal
    monkeypatch.setattr(guardian, "datetime", DaytimeDateTime)
    monkeypatch.setattr(paper_broker, "datetime", DaytimeDateTime)
    monkeypatch.setattr(journal, "datetime", DaytimeDateTime)
    opened = open_position(
        "NSE:AAA-EQ", "LONG", 100, "100.00", "100.05", "98.50", "150.00",
        strategy_managed=False, tick_size="0.05",
    )
    monkeypatch.setattr(guardian, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(guardian, "_close_with_verified_depth",
                        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("reference target must not close the trade")))
    now = time.time()
    quote = {
        "symbol": "AAA", "fyers_symbol": "NSE:AAA-EQ", "source": "FYERS_DATA_SOCKET",
        "bid": 130.00, "ask": 130.05, "ltp": 130.02, "volume": 100000,
        "timestamp": int(now), "last_trade_timestamp": int(now),
        "response_received_at": now, "received_at": now,
    }
    actions = guardian.manage_strategy_positions({"NSE:AAA-EQ": quote})
    persisted = next(p for p in positions() if p["position_id"] == opened["position_id"])
    assert persisted["status"] == "OPEN"
    assert Decimal(persisted["peak_r"]) > Decimal("10")
    assert Decimal(persisted["stop_loss"]) > Decimal("104.00")
    assert any(a.get("action") == "STOP_RAISED" for a in actions)



def test_guardian_requires_fresh_l1_quote_even_when_socket_depth_is_available(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    now = __import__("time").time()
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda *a, **k: {})
    monkeypatch.setattr(quote_snapshot_store, "read_depths", lambda requested, max_age_seconds=15: {
        symbol: {
            "valid": True, "source": "FYERS_DEPTH_SOCKET",
            "bid": 100.00, "ask": 100.05,
            "bid_size": 500, "ask_size": 450,
            "bids": [{"price": 100.00, "size": 500}],
            "asks": [{"price": 100.05, "size": 450}],
            "received_at": now,
        }
    })
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda *a, **k: (
        (_ for _ in ()).throw(AssertionError("depth alone must not trigger REST L1 fallback"))
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda *a, **k: (
        (_ for _ in ()).throw(AssertionError("guardian must use only detached depth store"))
    ))
    result = _build_position_quote_map([{"symbol": symbol, "side": "LONG", "quantity": 1}])
    assert result == {}


def test_guardian_does_not_fall_back_to_rest_when_quote_store_l1_is_incomplete(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    now = __import__("time").time()
    calls = {"quotes": 0, "depth": 0}
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda requested, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
            "ltp": 100.0, "bid": None, "ask": 100.05, "volume": 1000,
            "last_trade_timestamp": int(now), "received_at": now,
        }
    })
    monkeypatch.setattr(quote_snapshot_store, "read_depths", lambda *a, **k: {})
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda *a, **k: (
        calls.__setitem__("quotes", calls["quotes"] + 1) or []
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda *a, **k: (
        calls.__setitem__("depth", calls["depth"] + 1) or {}
    ))
    result = _build_position_quote_map([{"symbol": symbol, "side": "LONG", "quantity": 1}])
    assert result == {}
    assert calls == {"quotes": 0, "depth": 0}


def test_guardian_missing_quote_preserves_open_position_without_inventing_exit(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace
    import core.database as database
    from core.database import initialize_database
    import services.paper_guardian as guardian
    from services.paper_broker import open_position, positions

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "missing-quote.db")),
    )
    initialize_database()
    opened = open_position(
        "NSE:AAA-EQ", "LONG", 1, "100.00", "100.05", "98.50", "104.00",
        strategy_managed=False, tick_size="0.05",
    )
    monkeypatch.setattr(guardian, "get_clock_health", lambda: {"status": "VALID"})

    actions = guardian.manage_strategy_positions({})

    persisted = next(p for p in positions() if p["position_id"] == opened["position_id"])
    assert actions == [{
        "position_id": opened["position_id"],
        "action": "EXIT_DATA_UNAVAILABLE",
        "reason": "FYERS_QUOTE_MISSING",
    }]
    assert persisted["status"] == "OPEN"
    assert persisted["exit_price"] is None


def test_guardian_stale_or_incomplete_quote_never_closes_position(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace
    import core.database as database
    from core.database import initialize_database
    import services.paper_guardian as guardian
    from services.paper_broker import open_position, positions

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "invalid-quote.db")),
    )
    initialize_database()
    opened = open_position(
        "NSE:AAA-EQ", "LONG", 1, "100.00", "100.05", "98.50", "104.00",
        strategy_managed=False, tick_size="0.05",
    )
    monkeypatch.setattr(guardian, "get_clock_health", lambda: {"status": "VALID"})
    # A price alone is insufficient: the guardian needs a fresh executable
    # two-sided FYERS quote before considering any position-management action.
    actions = guardian.manage_strategy_positions({
        "NSE:AAA-EQ": {"ltp": 97.0, "source": "FYERS_DATA_SOCKET"}
    })

    persisted = next(p for p in positions() if p["position_id"] == opened["position_id"])
    assert len(actions) == 1
    assert actions[0]["action"] == "EXIT_DATA_UNAVAILABLE"
    assert persisted["status"] == "OPEN"
    assert persisted["exit_price"] is None


def test_guardian_does_not_fabricate_full_l1_exit_when_verified_l2_depth_is_too_small(monkeypatch):
    import time
    import services.paper_guardian as guardian
    import services.market_data as market

    now = time.time()
    quote = {
        "symbol": "AAA", "fyers_symbol": "NSE:AAA-EQ", "source": "FYERS",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": "99.95", "ask": "100.00", "l1_bid": "99.95", "l1_ask": "100.00",
        "ltp": "99.98", "response_received_at": now, "quote_received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "depth_snapshot_received_at": now,
    }
    def validate(snapshot, *, require_depth=False, **kwargs):
        if require_depth:
            return {"valid": False, "reasons": ["EXIT_TOTAL_DEPTH_INSUFFICIENT"]}
        return {"valid": True, "reasons": []}
    monkeypatch.setattr(market, "validate_executable_exit_quote", validate)
    position = {"symbol": "NSE:AAA-EQ", "side": "LONG", "quantity": 1000,
                "position_id": "PAPER-CAPACITY"}
    with pytest.raises(ValueError, match="EXIT_L2_CAPACITY_INSUFFICIENT"):
        guardian._close_with_verified_depth(position, quote, "AUTO_STOP")
