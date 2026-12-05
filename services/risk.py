from decimal import Decimal
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import sqlite3
from core.database import connect
from services.paper_performance import paper_performance

IST=ZoneInfo("Asia/Kolkata")
def daily_paper_stats(now=None):
    current=(now or datetime.now(timezone.utc)).astimezone(IST)
    try:
        with connect() as db:
            rows=db.execute("SELECT net_pnl,closed_at FROM positions WHERE status='CLOSED' AND closed_at IS NOT NULL ORDER BY closed_at").fetchall()
    except sqlite3.OperationalError:
        return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),"journal_available":False}
    # Parse timestamps and compare in IST; ISO strings with different UTC offsets
    # cannot safely be compared lexicographically around local midnight.
    selected=[]
    for row in rows:
        try:
            closed=datetime.fromisoformat(row["closed_at"])
            if closed.tzinfo is None: closed=closed.replace(tzinfo=timezone.utc)
            if closed.astimezone(IST).date()==current.date():
                selected.append(Decimal(str(row["net_pnl"] or "0")))
        except (TypeError,ValueError):
            return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),"journal_available":False}
    return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
      "realized_net_pnl":sum(selected,Decimal("0")),"journal_available":True}

def assess_new_entry(qty,entry,stop,positions,equity=None,target_price=None,now=None):
    if equity is not None:eq=Decimal(str(equity))
    else:
        try:eq=Decimal(str(paper_performance()["balance"]))
        except sqlite3.OperationalError:eq=Decimal("5000.00")
    e,sl=Decimal(str(entry)),Decimal(str(stop));q=Decimal(str(qty))
    reasons=[]
    if eq<=0 or e<=0 or q<=0:reasons.append("INVALID_EQUITY_OR_ORDER")
    if sum(p.get("status")=="OPEN" for p in positions)>=2:reasons.append("MAX_SLOTS")
    risk=abs(e-sl)*q
    risk_pct=(risk/eq*100) if eq>0 else Decimal("999")
    if risk_pct>Decimal("0.50"):reasons.append("PHASE_1_RISK_PER_TRADE")
    stop_pct=(abs(e-sl)/e*100) if e>0 else Decimal("999")
    if stop_pct>Decimal("1.00"):reasons.append("PHASE_1_STOP_DISTANCE")
    rr=Decimal("0")
    if target_price is None:reasons.append("TARGET_REQUIRED")
    else:
        target=Decimal(str(target_price))
        reward=(target-e) if target>e else (e-target)
        rr=reward/abs(e-sl) if e!=sl else Decimal("0")
        if rr<Decimal("1.80"):reasons.append("MINIMUM_1_8R_REWARD")
    daily=daily_paper_stats(now)
    if not daily.get("journal_available",False):reasons.append("DATABASE_UNAVAILABLE")
    daily_cap=eq*Decimal("1.50")/100
    if daily["losing_trades"]>=2:reasons.append("TWO_LOSSES_DAILY_LOCK")
    if daily["realized_net_pnl"]<=-daily_cap:reasons.append("DAILY_LOSS_LIMIT")
    try:
        with connect() as db:row=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
    except sqlite3.OperationalError:
        row=None
        if "DATABASE_UNAVAILABLE" not in reasons:reasons.append("DATABASE_UNAVAILABLE")
    if row and row["value"]=="ON":reasons.append("KILL_SWITCH")
    return {"approved":not reasons,"risk_rupees":str(risk),"risk_pct":str(risk_pct),
      "daily":{k:str(v) for k,v in daily.items()},"daily_loss_limit_rupees":str(daily_cap),
      "reward_risk":str(rr),"phase":"PHASE_1_VALIDATION","reasons":reasons,
      "note":"Paper equity is starting capital plus realized paper P&L; FYERS cash is not used."}
