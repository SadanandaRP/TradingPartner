"""Independent portfolio release-governance thresholds.

These PHASES are promotion/calibration controls, not the active automatic-paper
account limits. The running paper broker uses services.paper_risk_config as its
single source of truth (2% per trade, 6% daily loss, two slots, etc.).
"""
from decimal import Decimal
from core.spec_controls import parse_canonical_decimal

GLOBAL = {"stop_loss_pct":Decimal("2.50"),"stressed_gap_pct":Decimal("3.50"),
          "var99_pct":Decimal("2.00"),"es975_pct":Decimal("2.50"),
          "daily_loss_pct":Decimal("3.50"),"max_slots":4}
PHASES = {
 "PHASE_1_VALIDATION":{"risk_per_trade_pct":Decimal(".50"),"stop_loss_pct":Decimal("1.00"),"stressed_gap_pct":Decimal("1.50"),"var99_pct":Decimal("1.00"),"es975_pct":Decimal("1.25"),"daily_loss_pct":Decimal("1.50"),"max_slots":2},
 "PHASE_2_TIER_1":{"risk_per_trade_pct":Decimal("1.00"),"stop_loss_pct":Decimal("2.00"),"stressed_gap_pct":Decimal("3.00"),"var99_pct":Decimal("1.75"),"es975_pct":Decimal("2.25"),"daily_loss_pct":Decimal("3.50"),"max_slots":2},
 "PHASE_2_TIER_2":{"risk_per_trade_pct":Decimal("1.00"),"stop_loss_pct":Decimal("2.50"),"stressed_gap_pct":Decimal("3.50"),"var99_pct":Decimal("2.00"),"es975_pct":Decimal("2.50"),"daily_loss_pct":Decimal("3.50"),"max_slots":3},
 "PHASE_2_TIER_3":{"risk_per_trade_pct":Decimal("1.00"),"stop_loss_pct":Decimal("2.50"),"stressed_gap_pct":Decimal("3.50"),"var99_pct":Decimal("2.00"),"es975_pct":Decimal("2.50"),"daily_loss_pct":Decimal("3.50"),"max_slots":4},
 "PHASE_2_TIER_4":{"risk_per_trade_pct":Decimal("1.00"),"stop_loss_pct":Decimal("2.50"),"stressed_gap_pct":Decimal("3.50"),"var99_pct":Decimal("2.00"),"es975_pct":Decimal("2.50"),"daily_loss_pct":Decimal("3.50"),"max_slots":4},
}
def resolve_phase(equity, *, phase2_approved=False):
    """Keep every account in validation until Phase 2 has explicit approval.

    Equity selects a Phase-2 tier only after an independent stage-advancement
    decision; capital size alone must never promote a paper account.
    """
    v=parse_canonical_decimal(equity)
    if v<0: raise ValueError("equity cannot be negative")
    if not phase2_approved:return "PHASE_1_VALIDATION"
    if v<25000:return "PHASE_2_TIER_1"
    if v<75000:return "PHASE_2_TIER_2"
    if v<200000:return "PHASE_2_TIER_3"
    return "PHASE_2_TIER_4"
def effective_risk_limits(phase, account_limits=None):
    if phase not in PHASES: raise ValueError("unknown phase")
    account_limits=account_limits or {}; result={}
    for key,g in GLOBAL.items():
        p=PHASES[phase].get(key,g); a=account_limits.get(key,g)
        result[key]=min(int(g),int(p),int(a)) if key=="max_slots" else min(Decimal(g),Decimal(p),parse_canonical_decimal(str(a),field=key))
    return result
def consecutive_loss_multiplier(consecutive_losses, atr_percentile):
    if consecutive_losses<0: raise ValueError("consecutive_losses cannot be negative")
    atr=parse_canonical_decimal(atr_percentile)
    if consecutive_losses>=3:return {"multiplier":"0","halt":True,"reason":"THREE_CONSECUTIVE_LOSSES"}
    mult=Decimal(".50") if consecutive_losses>=2 else Decimal("1.00")
    if atr>80:mult*=Decimal(".75")
    return {"multiplier":format(mult,"f"),"halt":False,"reason":None}


def evaluate_fhs_risk_evidence(*, tail_metrics, holdout_diagnostics, phase="PHASE_1_VALIDATION"):
    """Compare computed FHS outputs to frozen phase limits without authorizing trades.

    Both diagnostics must be produced from real, aligned, independently reviewed
    data. This function is a risk-engine bridge only; release governance remains
    a separate control and this result never enables entries.
    """
    if phase not in PHASES:
        raise ValueError("unknown phase")
    if not isinstance(tail_metrics, dict) or not isinstance(holdout_diagnostics, dict):
        raise ValueError("FHS metrics and holdout diagnostics are required")
    if tail_metrics.get("status") != "RESEARCH_ONLY":
        return {"status": "INSUFFICIENT_DATA", "passed": False,
                "new_entries_allowed": False, "reason": "FHS_TAIL_METRICS_NOT_AVAILABLE"}
    if holdout_diagnostics.get("status") not in {"REQUIRES_REVIEW"}:
        return {"status": "CALIBRATION_FAILURE", "passed": False,
                "new_entries_allowed": False, "reason": "HOLDOUT_DIAGNOSTICS_NOT_REVIEWABLE"}
    try:
        var_pct = Decimal(str(tail_metrics["var_pct"]))
        es_pct = Decimal(str(tail_metrics["es_pct"]))
        var_limit = PHASES[phase]["var99_pct"]
        es_limit = PHASES[phase]["es975_pct"]
    except (KeyError, ValueError, TypeError, ArithmeticError) as exc:
        raise ValueError("invalid FHS risk metrics") from exc
    if not var_pct.is_finite() or not es_pct.is_finite() or var_pct < 0 or es_pct < 0:
        raise ValueError("FHS risk metrics must be finite and non-negative")
    var_pass = var_pct <= var_limit
    es_pass = es_pct <= es_limit
    holdout_pass = holdout_diagnostics.get("kupiec_95pct_pass") is True
    passed = var_pass and es_pass and holdout_pass
    return {
        "status": "REQUIRES_REVIEW" if passed else "CALIBRATION_FAILURE",
        "passed": passed,
        "phase": phase,
        "var99_pct": str(var_pct),
        "var99_limit_pct": str(var_limit),
        "es975_pct": str(es_pct),
        "es975_limit_pct": str(es_limit),
        "var_pass": var_pass,
        "es_pass": es_pass,
        "holdout_unconditional_coverage_pass": holdout_pass,
        "new_entries_allowed": False,
        "reason": "INDEPENDENT_RELEASE_REVIEW_REQUIRED" if passed else "FHS_RISK_LIMIT_OR_HOLDOUT_CHECK_FAILED",
    }
