from services.execution_management_policy import evaluate_protective_management


def test_shared_protective_policy_tightens_long_stop_without_widening():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="98", current_stop="98",
        mark="106", quantity=100, tick_size="0.05", prior_peak_r="0",
    )
    assert result["peak_r"] > 2
    assert result["candidate_stop"] > 98
    assert result["improves"] is True


def test_shared_protective_policy_does_not_widen_existing_stop():
    result = evaluate_protective_management(
        side="LONG", entry="100", initial_stop="98", current_stop="104",
        mark="102", quantity=100, tick_size="0.05", prior_peak_r="0",
    )
    assert result["candidate_stop"] <= 104
    assert result["improves"] is False
