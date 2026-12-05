"""FHS readiness diagnostics. Inadequate samples always remain non-VALID."""
from __future__ import annotations
from decimal import Decimal
from enum import Enum
import random

class RiskModelStatus(str,Enum):
    VALID="VALID"; DEGRADED="DEGRADED"; INSUFFICIENT_DATA="INSUFFICIENT_DATA"
    CALIBRATION_FAILURE="CALIBRATION_FAILURE"; STALE="STALE"; REQUIRES_REVIEW="REQUIRES_REVIEW"

def stationary_block_bootstrap(values, *, samples=5000, mean_block_length=5, seed=1729):
    vals=[Decimal(str(x)) for x in values]
    if len(vals)<1600: return {"status":RiskModelStatus.INSUFFICIENT_DATA.value,"samples":0,"reason":"1600 aligned sessions required"}
    if samples!=5000 or mean_block_length not in {3,5,10}:
        raise ValueError("Specification requires 5000 resamples and block length 3, 5 or 10")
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
        # This module intentionally cannot promote model to VALID without an independent reviewer.
        status=RiskModelStatus.REQUIRES_REVIEW
    return {"risk_model_status":status.value,"exposure_increase_allowed":False,
            "new_entries_allowed":False,"aligned_sessions":aligned_sessions,
            "calibrated_at":calibrated_at,"reason":"Independent validation and release evidence are required."}
