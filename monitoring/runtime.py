"""Live paper-ledger degradation diagnostics; no synthetic observations."""
from decimal import Decimal
import json
from core.database import connect
from monitoring.degradation_detector import detect_degradation

def current_strategy_health(*, minimum_trades=50):
    with connect() as db:
        rows=db.execute("""SELECT symbol,side,quantity,entry_price,initial_stop_loss,
            net_pnl,closed_at FROM positions
            WHERE status='CLOSED' AND strategy_managed=1
            ORDER BY closed_at DESC LIMIT 250""").fetchall()
        decisions=db.execute("""SELECT payload FROM journal
            WHERE event_type='STRATEGY_SCAN_DECISION'""").fetchall()
    rejects=0
    for event in decisions:
        try:
            if json.loads(event["payload"]).get("status")=="ENTRY_REJECTED": rejects+=1
        except (TypeError,ValueError):
            rejects+=1
    trades=[];long=[];short=[];equity=Decimal(0);peak=Decimal(0);max_dd=Decimal(0)
    for row in reversed(rows):
        entry=Decimal(row["entry_price"]);stop=Decimal(row["initial_stop_loss"] or row["entry_price"])
        risk=abs(entry-stop)*int(row["quantity"])
        pnl=Decimal(row["net_pnl"] or "0")
        if risk<=0:continue
        r=pnl/risk;trades.append(r)
        (long if row["side"]=="LONG" else short).append(r)
        equity+=pnl;peak=max(peak,equity)
        if peak>0:max_dd=max(max_dd,(peak-equity)/peak*100)
    n=len(trades)
    expectancy=sum(trades,Decimal(0))/n if n else Decimal(0)
    wins=sum((x for x in trades if x>0),Decimal(0))
    losses=-sum((x for x in trades if x<0),Decimal(0))
    pf=wins/losses if losses else (Decimal("999") if wins else Decimal(0))
    rejection_rate=Decimal(rejects)/Decimal(max(1,rejects+n))
    # The current journal does not yet persist regime-tagged fills or a stable
    # expected-drawdown baseline; unavailable dimensions are disclosed.
    result=detect_degradation(
      rolling_r=[str(x) for x in trades],expected_drawdown_pct="5",
      current_drawdown_pct=str(max_dd),signal_frequency_ratio="1",
      rejection_rate=str(rejection_rate),slippage_deterioration_bps="0",
      long_expectancy_r=str(sum(long,Decimal(0))/len(long)) if long else "0",
      short_expectancy_r=str(sum(short,Decimal(0))/len(short)) if short else "0",
      regime_metrics={"status":"NOT_AVAILABLE_FROM_CURRENT_LEDGER"},
      data_quality_valid=True,minimum_trades=minimum_trades)
    # The ledger does not yet contain measured slippage, regime attribution or a
    # persisted signal-frequency baseline. Never let placeholder values promote
    # the strategy to HEALTHY or authorize entries.
    result.update({"strategy_health":"WATCH","entries_allowed":False,
      "reason":"REQUIRED_MONITORING_TELEMETRY_UNAVAILABLE",
      "closed_strategy_trades":n,"entry_rejection_events":rejects,
      "rejection_rate":str(rejection_rate),"max_observed_drawdown_pct":str(max_dd),
      "diagnostic_limitations":["No persisted regime attribution","No observed execution slippage series",
        "Signal frequency baseline is not yet persisted","Expected drawdown baseline is provisional"]})
    return result
