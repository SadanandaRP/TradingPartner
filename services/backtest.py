"""Deterministic OHLC trade simulator for research-only signal streams."""
from collections import defaultdict
from decimal import Decimal
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
IST=ZoneInfo('Asia/Kolkata')
from services.strategy_engine import dec

def simulate_trades(candles_by_symbol,signals,*,starting_equity="5000",risk_pct=".5",
                    max_slots=2,max_daily_losses=2,fee_rate=".0005",fixed_cost="40",
                    slippage_per_share="0"):
    equity=dec(starting_equity);risk_fraction=dec(risk_pct)/100
    fee=dec(fee_rate);fixed=dec(fixed_cost);slippage=dec(slippage_per_share)
    by_time=defaultdict(list)
    for signal in signals:
        if signal.get("status")=="SIGNAL":by_time[int(signal["timestamp"])].append(signal)
    timeline=sorted({int(c["timestamp"]) for rows in candles_by_symbol.values() for c in rows})
    indexes={s:{int(c["timestamp"]):c for c in rows} for s,rows in candles_by_symbol.items()}
    open_trades=[];closed=[];daily_losses=defaultdict(int);equity_curve=[]
    for ts in timeline:
        # Manage existing positions before admitting new entries. If stop and target
        # are both touched in one OHLC bar, pessimistically assume stop first.
        for p in list(open_trades):
            c=indexes[p["symbol"]].get(ts)
            if not c:continue
            hi,lo=dec(c["high"]),dec(c["low"])
            stop=dec(p["stop"]);target=dec(p["target"])
            stop_hit=lo<=stop if p["side"]=="LONG" else hi>=stop
            target_hit=hi>=target if p["side"]=="LONG" else lo<=target
            if stop_hit or target_hit:
                px=stop if stop_hit else target
                gross=(px-dec(p["entry"]))*p["qty"]*(1 if p["side"]=="LONG" else -1)
                costs=(dec(p["entry"])+px)*p["qty"]*fee+fixed+slippage*p["qty"]
                net=gross-costs;equity+=net
                day=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST).date().isoformat()
                if net<0:daily_losses[day]+=1
                closed.append({**p,"exit":str(px),"exit_timestamp":ts,"gross_pnl":str(gross),"costs":str(costs),"net_pnl":str(net),"exit_reason":"STOP" if stop_hit else "TARGET"})
                open_trades.remove(p)
        for s in by_time.get(ts,[]):
            if len(open_trades)>=max_slots:break
            day=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST).date().isoformat()
            if daily_losses[day]>=max_daily_losses:continue
            symbol=s["symbol"]
            if any(p["symbol"]==symbol for p in open_trades):continue
            entry=dec(s["entry"]);stop=dec(s["stop"]);target=dec(s["target"])
            if entry<=0 or entry==stop or (s["side"]=="LONG" and not stop<entry<target) or (s["side"]=="SHORT" and not target<entry<stop):continue
            risk_budget=equity*risk_fraction
            qty=int(risk_budget/abs(entry-stop))
            if qty<1:continue
            open_trades.append({"symbol":symbol,"side":s["side"],"entry":str(entry),"stop":str(stop),"target":str(target),"qty":qty,"entry_timestamp":ts,"risk_budget":str(risk_budget)})
        equity_curve.append({"timestamp":ts,"equity":str(equity),"open_positions":len(open_trades)})
    wins=sum(1 for x in closed if dec(x["net_pnl"])>0)
    losses=sum(1 for x in closed if dec(x["net_pnl"])<0)
    gross_profit=sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])>0),Decimal(0))
    gross_loss=-sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])<0),Decimal(0))
    peak=dec(starting_equity);max_dd=Decimal(0)
    for row in equity_curve:
        v=dec(row["equity"]);peak=max(peak,v)
        if peak>0:max_dd=max(max_dd,(peak-v)/peak*100)
    return {"mode":"HISTORICAL_RESEARCH_ONLY","starting_equity":str(starting_equity),"ending_equity":str(equity),
      "closed_trades":len(closed),"open_at_end":len(open_trades),"wins":wins,"losses":losses,
      "win_rate_pct":str(Decimal(wins)/len(closed)*100 if closed else Decimal(0)),
      "profit_factor":str(gross_profit/gross_loss if gross_loss else Decimal("Infinity") if gross_profit else Decimal(0)),
      "max_drawdown_pct":str(max_dd),"trades":closed,"equity_curve":equity_curve,
      "warning":"Research simulation only. Signals must be generated point-in-time; open trades at end are not force-closed."}
