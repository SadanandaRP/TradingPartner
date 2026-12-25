from decimal import Decimal
import pytest
from services.execution_management_policy import evaluate_protective_management


def test_shared_protective_policy_tightens_long_stop_without_widening():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="98", current_stop="98",
        mark="106", quantity=100, tick_size="0.05", prior_peak_r="0", spread_pct="0.08",
    )
    assert result["peak_r"] > 2
    assert result["candidate_stop"] > 98
    assert result["improves"] is True


def test_shared_protective_policy_does_not_widen_existing_stop():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="98", current_stop="104",
        mark="102", quantity=100, tick_size="0.05", prior_peak_r="0", spread_pct="0.08",
    )
    assert result["candidate_stop"] <= 104
    assert result["improves"] is False



def test_structural_stop_is_not_tightened_by_an_implicit_two_percent_cap():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="95", current_stop="95",
        mark="100", quantity=10, tick_size="0.05", spread_pct="0.08",
    )
    assert result["candidate_stop"] == Decimal("95")
    assert result["improves"] is False


def test_small_quantity_profit_lock_uses_itemised_costs_not_flat_brokerage_cap():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="98", current_stop="98",
        mark="104", quantity=1, tick_size="0.05", prior_peak_r="0", spread_pct="0.08",
    )
    assert result["peak_r"] > 1.55
    assert Decimal("100") < result["candidate_stop"] < Decimal("100.50")
    assert result["protective_stop_friction_per_share"] < Decimal("1")


@pytest.mark.parametrize("side,mark,expected_direction", [
    ("LONG", "130", "above"),
    ("SHORT", "70", "below"),
])
def test_profit_lock_uses_uncapped_peak_r_above_ten(side, mark, expected_direction):
    entry = "100"
    initial_stop = "98" if side == "LONG" else "102"
    result = evaluate_protective_management(
        side=side, entry=entry, initial_stop=initial_stop,
        current_stop=initial_stop, mark=mark, quantity=100,
        tick_size="0.05", prior_peak_r="0", spread_pct="0.08",
    )
    assert result["peak_r"] > Decimal("10")
    assert result["trailing_stop"]["lock_peak_r"] == result["peak_r"]
    if expected_direction == "above":
        assert result["candidate_stop"] > Decimal("120")
    else:
        assert result["candidate_stop"] < Decimal("80")
