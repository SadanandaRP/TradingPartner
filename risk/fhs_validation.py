"""Filtered historical simulation tail metrics.

Inputs must be standardized residuals from a separately fitted and validated
volatility model. This module computes research diagnostics only; it cannot
approve a model or authorize entries.
"""
from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation
from enum import Enum


class RiskModelStatus(str, Enum):
    VALID = "VALID"
    DEGRADED = "DEGRADED"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"
    CALIBRATION_FAILURE = "CALIBRATION_FAILURE"
    STALE = "STALE"
    REQUIRES_REVIEW = "REQUIRES_REVIEW"


def _decimal(value, field):
    if isinstance(value, bool):
        raise ValueError(f"{field} must be a finite decimal")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{field} must be a finite decimal") from exc
    if not result.is_finite():
        raise ValueError(f"{field} must be a finite decimal")
    return result


def fhs_tail_metrics(standardized_residuals, *, forecast_volatility_pct,
                     confidence="0.99", es_confidence="0.975", minimum_observations=1600):
    """Calculate one-period FHS VaR/ES in percentage points.

    Residuals and volatility forecast must use the same return scale. The
    empirical left tail is transformed into positive loss observations.
    """
    residuals = [_decimal(value, "standardized_residual") for value in standardized_residuals]
    sigma = _decimal(forecast_volatility_pct, "forecast_volatility_pct")
    conf = _decimal(confidence, "confidence")
    es_conf = _decimal(es_confidence, "es_confidence")
    if (sigma <= 0 or not Decimal("0.90") <= conf < Decimal("1")
            or not Decimal("0.90") <= es_conf < Decimal("1") or es_conf > conf):
        raise ValueError("volatility must be positive and 0.90 <= ES confidence <= VaR confidence < 1")
    if len(residuals) < minimum_observations:
        return {
            "status": RiskModelStatus.INSUFFICIENT_DATA.value,
            "observations": len(residuals), "var_pct": None, "es_pct": None,
            "new_entries_allowed": False,
        }
    losses = sorted(-value * sigma for value in residuals)
    var_index = max(0, int(math.ceil(conf * len(losses))) - 1)
    es_index = max(0, int(math.ceil(es_conf * len(losses))) - 1)
    var_pct = losses[var_index]
    es_threshold = losses[es_index]
    tail = losses[es_index:]
    tail_count = len(tail)
    es_pct = sum(tail, Decimal(0)) / Decimal(len(tail))
    return {
        "status": "RESEARCH_ONLY",
        "observations": len(residuals),
        "confidence": format(conf, "f"),
        "es_confidence": format(es_conf, "f"),
        "forecast_volatility_pct": format(sigma, "f"),
        "var_pct": format(max(Decimal(0), var_pct), "f"),
        "es_pct": format(max(Decimal(0), es_pct), "f"),
        "tail_observations": len(tail),
        "nominal_tail_observations": tail_count,
        "new_entries_allowed": False,
        "warning": "FHS tail metrics are not an approval or a complete portfolio risk assessment.",
    }


def validate_fhs_holdout(standardized_residuals, *, realized_returns_pct,
                         forecast_volatility_pct, confidence="0.99",
                         minimum_training_observations=1600,
                         minimum_holdout_observations=100):
    """Run a Kupiec unconditional-coverage test on a chronological holdout."""
    returns = [_decimal(value, "realized_return_pct") for value in realized_returns_pct]
    sigmas = [_decimal(value, "forecast_volatility_pct") for value in forecast_volatility_pct]
    conf = _decimal(confidence, "confidence")
    if len(returns) != len(sigmas):
        raise ValueError("holdout returns and volatility forecasts must be aligned")
    if any(s <= 0 for s in sigmas):
        raise ValueError("holdout volatility forecasts must be positive")
    if not Decimal("0.90") <= conf < Decimal("1"):
        raise ValueError("confidence must be in [0.90, 1)")
    if len(standardized_residuals) < minimum_training_observations or len(returns) < minimum_holdout_observations:
        return {"status": RiskModelStatus.INSUFFICIENT_DATA.value,
                "training_observations": len(standardized_residuals),
                "holdout_observations": len(returns), "new_entries_allowed": False}
    residuals = [_decimal(value, "standardized_residual") for value in standardized_residuals]
    ordered = sorted(residuals)
    losses = []
    n = len(ordered)
    q_index = max(0, min(n - 1, int(math.ceil((Decimal(1) - conf) * n)) - 1))
    residual_loss_quantile = -ordered[q_index]
    exceedances = 0
    for realized, sigma in zip(returns, sigmas):
        var_loss = max(Decimal(0), residual_loss_quantile * sigma)
        realized_loss = -realized
        losses.append({"var_loss_pct": format(var_loss, "f"),
                       "realized_loss_pct": format(realized_loss, "f"),
                       "exceeded": realized_loss > var_loss})
        exceedances += int(realized_loss > var_loss)
    total = len(returns)
    expected = float(Decimal(1) - conf)
    observed = exceedances / total
    eps = 1e-12
    phat = min(1 - eps, max(eps, observed))
    p = float(expected)
    lr = 2.0 * (
        exceedances * math.log(phat / p)
        + (total - exceedances) * math.log((1 - phat) / (1 - p))
    )
    passed = lr <= 3.841458820694124
    return {
        "status": "REQUIRES_REVIEW" if passed else RiskModelStatus.CALIBRATION_FAILURE.value,
        "training_observations": len(residuals),
        "holdout_observations": total,
        "exceedances": exceedances,
        "expected_exceedances": total * expected,
        "observed_exceedance_rate": observed,
        "expected_exceedance_rate": expected,
        "kupiec_lr": lr,
        "kupiec_95pct_pass": passed,
        "new_entries_allowed": False,
        "warning": "Unconditional coverage alone is not sufficient; conditional coverage, independence, tail and portfolio tests remain required.",
    }


def stationary_block_bootstrap(values, *, samples=5000, mean_block_length=5, seed=1729):
    import random
    vals=[_decimal(x, "bootstrap_return") for x in values]
    if len(vals)<1600: return {"status":RiskModelStatus.INSUFFICIENT_DATA.value,"samples":0,"reason":"1600 aligned sessions required"}
    if (isinstance(samples, bool) or not isinstance(samples, int) or samples!=5000
            or isinstance(mean_block_length, bool) or not isinstance(mean_block_length, int)
            or mean_block_length not in {3,5,10}
            or isinstance(seed, bool) or not isinstance(seed, int)):
        raise ValueError("Specification requires 5000 resamples, block length 3, 5 or 10, and an integer seed")
    rng=random.Random(seed); n=len(vals); out=[]
    for _ in range(samples):
        sample=[]
        while len(sample)<n:
            start=rng.randrange(n); length=max(1,int(rng.expovariate(1/mean_block_length)))
            for j in range(length):
                if len(sample)>=n: break
                sample.append(vals[(start+j)%n])
        out.append(str(sum(sample,Decimal(0))/n))
    return {"status":"RESEARCH_ONLY","samples":samples,"mean_block_length":mean_block_length,
            "bootstrap_expectancy_samples":out,
            "warning":"Stationary block bootstrap of returns only; not a calibrated portfolio FHS engine."}


def assess_fhs_readiness(*, aligned_sessions, licensed_dataset, volatility_diagnostics_pass,
                         correlation_diagnostics_pass, exceedance_test_pass, conditional_coverage_pass,
                         calibrated_at, stale=False):
    if stale: status=RiskModelStatus.STALE
    elif aligned_sessions<1600 or not licensed_dataset: status=RiskModelStatus.INSUFFICIENT_DATA
    elif not all((volatility_diagnostics_pass,correlation_diagnostics_pass,
                  exceedance_test_pass,conditional_coverage_pass)):
        status=RiskModelStatus.CALIBRATION_FAILURE
    else:
        status=RiskModelStatus.REQUIRES_REVIEW
    return {"risk_model_status":status.value,"exposure_increase_allowed":False,
            "new_entries_allowed":False,"aligned_sessions":aligned_sessions,
            "calibrated_at":calibrated_at,"reason":"Independent validation and release evidence are required."}
