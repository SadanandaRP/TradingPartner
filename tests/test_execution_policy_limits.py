import pytest

from services.execution_policy import evaluate_entry_policy


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"max_open_positions": 3}, "MAX_OPEN_POSITIONS_EXCEEDS_CONFIGURED_LIMIT"),
        ({"risk_pct": "2.01"}, "RISK_PER_TRADE_EXCEEDS_CONFIGURED_LIMIT"),
        ({"minimum_reward_risk": "1.99"}, "MINIMUM_REWARD_RISK_BELOW_CONFIGURED_FLOOR"),
        ({"participation_cap_pct": "2.01"}, "PARTICIPATION_CAP_EXCEEDS_CONFIGURED_LIMIT"),
        ({"participation_cap_pct": None}, "PAPER_ENTRY_POLICY_LIMIT_CONFIGURATION_INVALID"),
    ],
)
def test_entry_policy_cannot_weaken_hard_paper_limits(override, reason):
    with pytest.raises(ValueError, match=reason):
        evaluate_entry_policy(
            signal={}, quote={}, equity="100000", positions=[],
            active_bar={}, sector_map={}, **override,
        )
