"""Deterministic strategy degradation thresholds with minimum sample requirements."""
from decimal import Decimal
from monitoring.strategy_health import classify_health

def detect_degradation(*, rolling_r, expected_drawdown_pct, current_drawdown_pct,
                       signal_frequency_ratio, rejection_rate, slippage_deterioration_bps,
                       long_expectancy_r, short_expectancy_r, regime_metrics,
                       data_quality_valid, minimum_trades=50):
    trades=len(rolling_r)
    if trades<minimum_trades:
        return {"strategy_health":"WATCH","entries_allowed":False,"risk_increase_allowed":False,
                "reason":"MINIMUM_OBSERVATIONS_NOT_MET","observations":trades}
    values=[Decimal(str(x)) for x in rolling_r]
    wins=sum((x for x in values if x>0),Decimal(0)); losses=-sum((x for x in values if x<0),Decimal(0))
    pf=wins/losses if losses else (Decimal("999") if wins else Decimal(0))
    expectancy=sum(values,Decimal(0))/trades
    base=classify_health(trades=trades,expectancy_r=expectancy,profit_factor=pf,
       drawdown_pct=current_drawdown_pct,expected_drawdown_pct=expected_drawdown_pct,
       rejection_rate=rejection_rate,slippage_deterioration_bps=slippage_deterioration_bps,
       data_quality_valid=data_quality_valid,minimum_trades=minimum_trades)
    freq=Decimal(str(signal_frequency_ratio))
    if freq<Decimal("0.5") or freq>Decimal("2"):
        base["strategy_health"]="WATCH"; base["entries_allowed"]=False
        base["reason"]="SIGNAL_FREQUENCY_SHIFT"
    base.update({"rolling_expectancy_r":str(expectancy),"rolling_profit_factor":str(pf),
      "long_expectancy_r":str(long_expectancy_r),"short_expectancy_r":str(short_expectancy_r),
      "regime_metrics":regime_metrics,"risk_increase_allowed":False})
    return base
