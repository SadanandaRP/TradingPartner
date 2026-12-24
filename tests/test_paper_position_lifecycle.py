"""Persistence and accounting tests for the paper-position lifecycle."""
from decimal import Decimal
from types import SimpleNamespace

import core.database as database
from core.database import initialize_database
import pytest


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})


def test_paper_position_opens_then_closes_once_with_net_costs(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "position-lifecycle.db")),
    )
    initialize_database()

    from services.paper_broker import close_position, open_position, positions

    opened = open_position(
        "NSE:RELIANCE-EQ", "LONG", 10, "100.00", "100.05", "98.00", "105.00",
        strategy_managed=False, tick_size="0.05",
    )
    assert opened["status"] == "OPEN"
    assert opened["entry_price"] == "100.05"
    assert len([p for p in positions() if p["status"] == "OPEN"]) == 1

    exit_snapshot = _mock_verified_exit(monkeypatch, "NSE:RELIANCE-EQ", "LONG", "102.00", "102.05", "102.02")
    closed = close_position(opened["position_id"], "102.00", "102.05", "TEST_EXIT", quote_snapshot=exit_snapshot)

    assert Decimal(closed["gross_pnl"]) == Decimal("19.50")
    assert Decimal(closed["estimated_costs"]) == Decimal("1.08")
    assert Decimal(closed["net_pnl"]) == Decimal("18.42")
    persisted = next(p for p in positions() if p["position_id"] == opened["position_id"])
    assert persisted["status"] == "CLOSED"
    assert Decimal(persisted["net_pnl"]) == Decimal("18.42")


def test_closed_position_cannot_be_closed_a_second_time(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "double-close.db")),
    )
    initialize_database()

    from services.paper_broker import close_position, open_position

    opened = open_position(
        "NSE:TCS-EQ", "SHORT", 1, "3999.95", "4000.00", "4080.00", "3800.00", tick_size="0.05"
    )
    exit_snapshot = _mock_verified_exit(monkeypatch, "NSE:TCS-EQ", "SHORT", "3950.00", "3950.05", "3950.02")
    close_position(opened["position_id"], "3950.00", "3950.05", "TEST_EXIT", quote_snapshot=exit_snapshot)

    import pytest
    with pytest.raises(ValueError, match="not found or already closed"):
        close_position(opened["position_id"], "3940.00", "3940.05", "DUPLICATE_EXIT", quote_snapshot=exit_snapshot)


def _mock_verified_exit(monkeypatch, symbol, side, bid, ask, ltp):
    import time
    import services.paper_broker as broker
    import services.quote_snapshot_store as store
    now = time.time()
    quote = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp), "volume": 10000,
        "last_trade_timestamp": int(now), "received_at": now,
    }
    depth = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DEPTH_SOCKET",
        "valid": True, "bid": str(bid), "ask": str(ask), "received_at": now,
        "bids": [{"price": str(bid), "size": 100000}],
        "asks": [{"price": str(ask), "size": 100000}],
    }
    monkeypatch.setattr(store, "read_quotes",
        lambda requested, max_age_seconds=15: {symbol: quote})
    monkeypatch.setattr(store, "read_depths",
        lambda requested, max_age_seconds=15: {symbol: depth})
    monkeypatch.setattr(broker, "_validate_exit_snapshot",
        lambda position, bid_d, ask_d, quote_snapshot, **kwargs: {
            "valid": True, "executable_price": str(bid_d if side == "LONG" else ask_d),
        })
    return {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp),
        "l1_bid": str(bid), "l1_ask": str(ask),
        "response_received_at": now, "quote_received_at": now, "received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "depth_snapshot_received_at": now, "snapshot_received_at": now,
        "bid_levels": [{"price": str(bid), "size": 100000}],
        "ask_levels": [{"price": str(ask), "size": 100000}],
    }
