from decimal import Decimal

import pytest

from risk.fhs_validation import fhs_tail_metrics, validate_fhs_holdout
from services.portfolio_risk_engine import evaluate_fhs_risk_evidence


def test_fhs_tail_metrics_requires_minimum_real_observations():
    result = fhs_tail_metrics(["0.1", "-0.2"] * 20, forecast_volatility_pct="1.0")
    assert result["status"] == "INSUFFICIENT_DATA"
    assert result["new_entries_allowed"] is False


def test_fhs_tail_metrics_calculates_var_and_expected_shortfall():
    residuals = [str((i - 800) / 1000) for i in range(1600)]
    result = fhs_tail_metrics(residuals, forecast_volatility_pct="1.0", confidence="0.99")
    assert result["status"] == "RESEARCH_ONLY"
    assert Decimal(result["var_pct"]) > 0
    assert Decimal(result["es_pct"]) > 0
    assert result["confidence"] == "0.99"
    assert result["es_confidence"] == "0.975"
    assert result["observations"] == 1600
    assert result["new_entries_allowed"] is False


def test_fhs_holdout_requires_aligned_and_sufficient_samples():
    result = validate_fhs_holdout(
        ["0.1", "-0.1"] * 20,
        realized_returns_pct=["-0.5"] * 20,
        forecast_volatility_pct=["1.0"] * 20,
    )
    assert result["status"] == "INSUFFICIENT_DATA"
    with pytest.raises(ValueError, match="aligned"):
        validate_fhs_holdout(
            ["0.1", "-0.1"] * 800,
            realized_returns_pct=["-0.5"] * 100,
            forecast_volatility_pct=["1.0"] * 99,
        )


def test_fhs_holdout_runs_kupiec_coverage_and_never_authorizes():
    residuals = [str((i - 800) / 1000) for i in range(1600)]
    result = validate_fhs_holdout(
        residuals,
        realized_returns_pct=["0.1"] * 200,
        forecast_volatility_pct=["1.0"] * 200,
    )
    assert result["holdout_observations"] == 200
    assert result["exceedances"] == 0
    assert result["kupiec_95pct_pass"] is False
    assert result["status"] == "CALIBRATION_FAILURE"
    assert result["new_entries_allowed"] is False


def test_portfolio_risk_bridge_compares_metrics_to_frozen_phase_one_limits():
    tail = {"status": "RESEARCH_ONLY", "var_pct": "0.8", "es_pct": "1.0"}
    holdout = {"status": "REQUIRES_REVIEW", "kupiec_95pct_pass": True}
    result = evaluate_fhs_risk_evidence(tail_metrics=tail, holdout_diagnostics=holdout)
    assert result["status"] == "REQUIRES_REVIEW"
    assert result["passed"] is True
    assert result["var99_limit_pct"] == "1.00"
    assert result["es975_limit_pct"] == "1.25"
    assert result["new_entries_allowed"] is False


def test_portfolio_risk_bridge_blocks_excess_tail_loss_or_failed_holdout():
    tail = {"status": "RESEARCH_ONLY", "var_pct": "1.1", "es_pct": "1.4"}
    holdout = {"status": "REQUIRES_REVIEW", "kupiec_95pct_pass": False}
    result = evaluate_fhs_risk_evidence(tail_metrics=tail, holdout_diagnostics=holdout)
    assert result["status"] == "CALIBRATION_FAILURE"
    assert result["passed"] is False
    assert result["new_entries_allowed"] is False
