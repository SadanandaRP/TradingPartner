import pytest

from services.paper_risk_config import MAX_OPEN_POSITIONS
from services.risk import assess_new_entry


@pytest.mark.parametrize("override", [3, 4])
def test_preliminary_risk_api_rejects_position_limit_above_policy(override):
    with pytest.raises(ValueError, match="must match the configured paper position limit"):
        assess_new_entry(
            1, "100", "99", [], equity="100000",
            max_open_positions=override,
        )


def test_preliminary_risk_api_rejects_mismatched_position_limit_override():
    mismatched = 1 if MAX_OPEN_POSITIONS == 2 else 2
    with pytest.raises(ValueError, match="must match the configured paper position limit"):
        assess_new_entry(
            1, "100", "99", [], equity="100000",
            max_open_positions=mismatched,
        )
