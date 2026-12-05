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
