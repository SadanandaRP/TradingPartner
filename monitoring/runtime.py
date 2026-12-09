"""Live paper-ledger degradation diagnostics; missing telemetry never promotes health."""
from decimal import Decimal
import json
from core.database import connect
from monitoring.degradation_detector import detect_degradation
from services.paper_risk_config import get_starting_capital
from core.time_utils import parse_utc_datetime

def current_strategy_health(*, minimum_trades=50):
    with connect() as db:
        rows=db.execute("""SELECT symbol,side,quantity,entry_price,initial_stop_loss,
            net_pnl,closed_at FROM positions
            WHERE status='CLOSED' AND strategy_managed=1
            ORDER BY closed_at ASC""").fetchall()
        decisions=db.execute("""SELECT event_type,payload FROM journal
            WHERE event_type IN ('STRATEGY_SCAN_DECISION','PAPER_ORDER_FILLED')""").fetchall()
    timestamp_errors=0
    ordered=[]
    for row in rows:
        try: ordered.append((parse_utc_datetime(row["closed_at"]),row))
        except (TypeError,ValueError): timestamp_errors+=1
    ordered.sort(key=lambda item:item[0])
    rows=[row for _,row in ordered]
    rejects=accepted=0
    for event in decisions:
        try:
            payload=json.loads(event["payload"])
            if event["event_type"]=="STRATEGY_SCAN_DECISION" and payload.get("status")=="ENTRY_REJECTED":
                rejects+=1
            elif event["event_type"]=="PAPER_ORDER_FILLED" and payload.get("strategy_managed") is True:
                accepted+=1
        except (TypeError,ValueError):
            rejects+=1
    trades=[];long=[];short=[]
    starting_capital=get_starting_capital()
    equity=starting_capital if starting_capital is not None else Decimal(0)
    peak=equity;max_dd=Decimal(0)
    for row in rows:
        entry=Decimal(row["entry_price"]);stop=Decimal(row["initial_stop_loss"] or row["entry_price"])
        risk=abs(entry-stop)*int(row["quantity"])
        pnl=Decimal(row["net_pnl"] or "0")
        if risk<=0:continue
        r=pnl/risk;trades.append(r)
        (long if row["side"]=="LONG" else short).append(r)
        equity+=pnl;peak=max(peak,equity)
        if peak>0:max_dd=max(max_dd,(peak-equity)/peak*100)
    n=len(trades)
    rejection_rate=Decimal(rejects)/Decimal(max(1,rejects+accepted))
    result=detect_degradation(
      rolling_r=[str(x) for x in trades],expected_drawdown_pct="5",
      current_drawdown_pct=str(max_dd),signal_frequency_ratio="1",
      rejection_rate=str(rejection_rate),slippage_deterioration_bps="0",
      long_expectancy_r=str(sum(long,Decimal(0))/len(long)) if long else "0",
      short_expectancy_r=str(sum(short,Decimal(0))/len(short)) if short else "0",
      regime_metrics={"status":"NOT_AVAILABLE_FROM_CURRENT_LEDGER"},
      data_quality_valid=True,minimum_trades=minimum_trades)
    result.update({"strategy_health":"WATCH","entries_allowed":False,
      "reason":"REQUIRED_MONITORING_TELEMETRY_UNAVAILABLE",
      "closed_strategy_trades":n,"entry_rejection_events":rejects,
      "accepted_strategy_entries":accepted,"rejection_rate":str(rejection_rate),
      "closed_trade_timestamp_errors":timestamp_errors,
      "account_equity_from_starting_capital":str(equity) if starting_capital is not None else None,
      "paper_capital_configured":starting_capital is not None,
      "max_observed_drawdown_pct":str(max_dd),
      "diagnostic_limitations":[x for x in (("Closed-trade timestamps are invalid or missing" if timestamp_errors else None),
        "No persisted regime attribution","No observed execution slippage series",
        "Signal frequency baseline is not yet persisted","Expected drawdown baseline is provisional") if x]})
    return result
