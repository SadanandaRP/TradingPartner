import pytest
from services.paper_broker import _validate_max_open_positions
from services.paper_risk_config import MAX_OPEN_POSITIONS


def test_paper_broker_enforces_configured_two_position_limit():
    assert MAX_OPEN_POSITIONS == 2
    assert _validate_max_open_positions(1) == 1
    assert _validate_max_open_positions(2) == 2
    for value in (3,4,0,-1,True,2.0,"2"):
        with pytest.raises(ValueError,match="max_open_positions"):
            _validate_max_open_positions(value)
