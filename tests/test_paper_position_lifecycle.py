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
        "NSE:RELIANCE-EQ", "LONG", 10, "100.00", "100.05", "98.00", "104.00",
        strategy_managed=False, tick_size="0.05",
    )
    assert opened["status"] == "OPEN"
    assert opened["entry_price"] == "100.05"
    assert len([p for p in positions() if p["status"] == "OPEN"]) == 1

    closed = close_position(opened["position_id"], "102.00", "102.05", "TEST_EXIT")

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
        "NSE:TCS-EQ", "SHORT", 1, "3999.95", "4000.00", "4080.00", "3900.00", tick_size="0.05"
    )
    close_position(opened["position_id"], "3950.00", "3950.05", "TEST_EXIT")

    import pytest
    with pytest.raises(ValueError, match="not found or already closed"):
        close_position(opened["position_id"], "3940.00", "3940.05", "DUPLICATE_EXIT")
