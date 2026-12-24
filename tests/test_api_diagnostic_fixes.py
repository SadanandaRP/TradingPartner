from decimal import Decimal

import routers.api as api
from services.paper_guardian_worker import _update, snapshot
from services.trading_costs import calculate_equity_intraday_charges


def test_data_preparation_cache_is_invalidated_when_candle_store_generation_changes(monkeypatch):
    from datetime import datetime, timezone
    from services import scanner_data_preparation as preparation
    from services import candle_store

    preparation._CURRENT_FEED_GENERATION = "generation-a"
    preparation._PREPARED.clear()
    preparation._VOLUME_BASELINE_CACHE.clear()
    preparation._PREPARED[("NSE:RELIANCE-EQ", "100", "generation-a", (), None)] = {
        "status": "VALID",
    }
    preparation._VOLUME_BASELINE_CACHE[("NSE:RELIANCE-EQ", "generation-a")] = {
        "status": "VALID",
    }
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "STOPPED", "store_worker_alive": False,
        "overflow_latched": False, "store_last_error": None, "store_queue_depth": 0,
        "active_feed_generation": 2, "5m": [], "15m": [],
    })

    result = preparation._prepare_intraday_feed(
        "NSE:RELIANCE-EQ", [], datetime.now(timezone.utc),
        feed_generation="generation-b",
    )

    assert result["status"] == "FEED_SYNC_FAILED"
    assert result["reason"] == "CANDLE_STORE_NOT_RUNNING"
    assert preparation._CURRENT_FEED_GENERATION == "generation-b"
    assert preparation._PREPARED == {}
    assert preparation._VOLUME_BASELINE_CACHE == {}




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
