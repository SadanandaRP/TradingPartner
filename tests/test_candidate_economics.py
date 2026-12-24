from decimal import Decimal
import pytest
from services.candidate_economics import round_trip_net_reward_risk, size_quantity_for_risk


def test_net_reward_risk_deducts_costs_at_stop_and_target():
    result = round_trip_net_reward_risk(entry_price="100", stop_price="99", target_price="103", quantity=100, side="LONG")
    assert Decimal(result["net_reward_rupees"]) < Decimal(result["gross_reward_rupees"])
    assert Decimal(result["net_risk_rupees"]) > Decimal(result["gross_risk_rupees"])
    assert Decimal(result["net_reward_risk"]) < Decimal("3")


def test_phase_one_sizing_includes_stop_charges_and_half_percent_budget():
    sized = size_quantity_for_risk(equity="100000", entry_price="100", stop_price="99", side="LONG",
        risk_pct="0.50", available_funds="100000")
    assert sized["quantity"] > 0
    assert Decimal(sized["estimated_stop_risk_rupees"]) <= Decimal("500")
    assert Decimal(sized["risk_budget_rupees"]) == Decimal("500")


def test_dynamic_sizing_is_not_limited_to_former_1000_share_ceiling():
    sized = size_quantity_for_risk(
        equity="10000000", entry_price="100", stop_price="99", side="LONG",
        risk_pct="0.50", available_funds="10000000",
    )
    assert sized["quantity"] > 1000
    assert Decimal(sized["estimated_stop_risk_rupees"]) <= Decimal("50000")


def test_net_reward_risk_rejects_wrong_stop_direction():
    with pytest.raises(ValueError):
        round_trip_net_reward_risk(entry_price="100", stop_price="101", target_price="103", quantity=10, side="LONG")


def test_observed_spread_adds_adverse_slippage_to_both_research_legs():
    mid = round_trip_net_reward_risk(entry_price="100", stop_price="99", target_price="103",
        quantity=100, side="LONG", spread_pct="0")
    spread = round_trip_net_reward_risk(entry_price="100", stop_price="99", target_price="103",
        quantity=100, side="LONG", spread_pct="0.08")
    assert Decimal(spread["slippage_allowance_rupees"]) > Decimal(mid["slippage_allowance_rupees"])
    assert Decimal(spread["net_reward_risk"]) < Decimal(mid["net_reward_risk"])


def test_executable_entry_does_not_double_count_entry_half_spread():
    result = round_trip_net_reward_risk(entry_price="100.04", stop_price="99", target_price="103",
        quantity=100, side="LONG", spread_pct="0.08", entry_price_is_executable=True)
    # Executable entry avoids re-charging entry half-spread; exit half-spread
    # plus the configured additional adverse stop-slippage allowance remain.
    assert Decimal(result["slippage_allowance_rupees"]) == Decimal("12.004800")


def test_observed_spread_has_no_arbitrary_one_percent_ceiling():
    result = round_trip_net_reward_risk(
        entry_price="100", stop_price="99", target_price="103",
        quantity=100, side="LONG", spread_pct="1.25",
    )
    assert result["spread_observed"] is True
    assert Decimal(result["spread_pct_assumption"]) == Decimal("1.25")
    assert Decimal(result["slippage_allowance_rupees"]) > 0


def test_missing_research_spread_is_reported_as_unknown_not_fabricated():
    result = round_trip_net_reward_risk(
        entry_price="100", stop_price="99", target_price="103",
        quantity=100, side="LONG", spread_pct=None,
    )
    assert result["spread_observed"] is False
    assert result["spread_pct_assumption"] is None
    assert Decimal(result["slippage_allowance_rupees"]) == 0


def test_mis_leverage_expands_margin_buying_power_without_changing_risk_budget():
    cash_sized = size_quantity_for_risk(
        equity="100000", entry_price="100", stop_price="99", side="LONG",
        risk_pct="2.00", available_funds="98000",
    )
    mis_sized = size_quantity_for_risk(
        equity="100000", entry_price="100", stop_price="99", side="LONG",
        risk_pct="2.00", available_funds="98000", leverage_factor="4",
    )
    assert mis_sized["quantity"] >= cash_sized["quantity"]
    assert Decimal(mis_sized["estimated_margin_rupees"]) == (
        Decimal(mis_sized["notional_rupees"]) / Decimal("4")
    )
    assert Decimal(mis_sized["estimated_stop_risk_rupees"]) <= Decimal("2000")
