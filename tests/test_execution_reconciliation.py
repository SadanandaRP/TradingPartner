import pytest

from services.position_reconciliation import reconcile_position_books
from services.live_execution_adapter import LiveExecutionAdapter, LiveExecutionDisabled


def test_reconciliation_passes_identical_books():
    result = reconcile_position_books(
        [{"symbol":"RELIANCE","side":"LONG","quantity":10,"entry_price":"100.00","status":"OPEN"}],
        [{"symbol":"NSE:RELIANCE-EQ","side":"LONG","quantity":10,"average_price":"100.00"}],
    )
    assert result["status"] == "RECONCILED"
    assert result["entries_allowed"] is True


def test_reconciliation_blocks_quantity_and_missing_position_mismatches():
    result = reconcile_position_books(
        [{"symbol":"RELIANCE","side":"LONG","quantity":10,"entry_price":"100","status":"OPEN"}],
        [{"symbol":"RELIANCE","side":"LONG","quantity":8,"average_price":"100"},
         {"symbol":"TCS","side":"SHORT","quantity":2,"average_price":"3000"}],
    )
    assert result["status"] == "MISMATCH"
    assert result["entries_allowed"] is False
    assert result["mismatch_count"] == 2


def test_live_adapter_fails_closed():
    adapter = LiveExecutionAdapter()
    assert adapter.status()["enabled"] is False
    with pytest.raises(LiveExecutionDisabled):
        adapter.submit_entry({})
