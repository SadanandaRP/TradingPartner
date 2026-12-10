from services.validation import validate_outcomes

def test_outcome_validation_requires_minimum_sample():
    assert validate_outcomes(["1","-1"]*10)["status"]=="INSUFFICIENT_SAMPLE"

def test_outcome_validation_reports_bootstrap_metrics():
    result=validate_outcomes(["1.5","-1"]*20,bootstrap_samples=100)
    assert result["status"]=="RESEARCH_METRICS_ONLY"
    assert result["trades"]==40
    assert "historical_expected_shortfall_97_5_r" in result
