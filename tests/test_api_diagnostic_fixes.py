from decimal import Decimal

import routers.api as api
from services.paper_guardian_worker import _update, snapshot
from services.trading_costs import calculate_equity_intraday_charges


def test_data_preparation_cache_is_invalidated_when_socket_generation_changes(monkeypatch):
    monkeypatch.setattr(api, "_DATA_PREPARATION_CACHE", {
        "checked_at": 100.0,
        "feed_generation": "generation-a",
        "payload": {"status": "VALID", "symbols_prepared": 50},
    })

    assert api._cached_preparation_for_generation("generation-a", 103.0) == {
        "status": "VALID", "symbols_prepared": 50
    }
    assert api._cached_preparation_for_generation("generation-b", 103.0) is None
    assert api._cached_preparation_for_generation("generation-a", 106.0) is None


def test_position_monitor_estimated_exit_costs_use_shared_ledger_calculator():
    expected = calculate_equity_intraday_charges(
        entry_price="100", exit_price="102", quantity=10, side="LONG"
    )
    actual = api._estimate_position_exit_costs(
        Decimal("100"), Decimal("102"), 10, "LONG"
    )
    assert actual == Decimal(expected["total_charges"])


def test_guardian_worker_snapshot_exposes_latest_management_actions():
    actions = [{"position_id": "paper-1", "action": "STOP_RAISED", "stop_loss": "101"}]
    _update(last_actions=actions)
    try:
        assert snapshot()["last_actions"] == actions
    finally:
        _update(last_actions=[])
