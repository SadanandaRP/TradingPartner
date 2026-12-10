import pytest
from services.paper_broker import _validate_max_open_positions, _positive_decimal
from services.paper_risk_config import MAX_OPEN_POSITIONS


def test_paper_broker_quantity_validation_has_no_fixed_share_ceiling():
    # The broker validates integer shape only; risk, cash, volume and depth
    # limits are enforced by the shared entry policy before a strategy fill.
    assert _positive_decimal("1", "test") == 1


def test_paper_broker_enforces_configured_two_position_limit():
    assert MAX_OPEN_POSITIONS == 2
    assert _validate_max_open_positions(1) == 1
    assert _validate_max_open_positions(2) == 2
    for value in (3,4,0,-1,True,2.0,"2"):
        with pytest.raises(ValueError,match="max_open_positions"):
            _validate_max_open_positions(value)
