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


def test_net_reward_risk_rejects_wrong_stop_direction():
    with pytest.raises(ValueError):
        round_trip_net_reward_risk(entry_price="100", stop_price="101", target_price="103", quantity=10, side="LONG")
