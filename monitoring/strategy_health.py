"""Statistically guarded health classification; never promotes risk."""
from __future__ import annotations
from enum import Enum
from decimal import Decimal

class StrategyHealth(str,Enum):
    HEALTHY="HEALTHY"; WATCH="WATCH"; DEGRADED="DEGRADED"; SUSPENDED="SUSPENDED"; REVIEW_REQUIRED="REVIEW_REQUIRED"

def classify_health(*, trades: int, expectancy_r, profit_factor, drawdown_pct,
                    expected_drawdown_pct, rejection_rate, slippage_deterioration_bps,
                    data_quality_valid: bool, minimum_trades: int=50) -> dict:
    if trades<minimum_trades:
        return {"strategy_health":StrategyHealth.WATCH.value,"entries_allowed":False,
                "risk_increase_allowed":False,"reason":"INSUFFICIENT_OBSERVATIONS"}
    e=Decimal(str(expectancy_r)); pf=Decimal(str(profit_factor))
    dd=Decimal(str(drawdown_pct)); expected=Decimal(str(expected_drawdown_pct))
    reject=Decimal(str(rejection_rate)); slip=Decimal(str(slippage_deterioration_bps))
    if not data_quality_valid:
        state=StrategyHealth.SUSPENDED; reason="DATA_QUALITY_FAILURE"
    elif dd>max(expected*Decimal("1.5"),Decimal("15")) or reject>Decimal("0.15"):
        state=StrategyHealth.REVIEW_REQUIRED; reason="RISK_OR_REJECTION_LIMIT"
    elif e<=0 or pf<Decimal("1"):
        state=StrategyHealth.DEGRADED; reason="NEGATIVE_EDGE_DIAGNOSTIC"
    elif slip>Decimal("10"):
        state=StrategyHealth.WATCH; reason="SLIPPAGE_DETERIORATION"
    else:
        state=StrategyHealth.HEALTHY; reason="THRESHOLDS_MET"
    return {"strategy_health":state.value,"entries_allowed":state is StrategyHealth.HEALTHY,
            "risk_increase_allowed":False,"reason":reason,"observations":trades}
