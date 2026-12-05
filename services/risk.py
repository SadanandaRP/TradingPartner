"""Phase-1 paper risk checks with IST day boundaries and conservative cost-inclusive risk."""
from decimal import Decimal,InvalidOperation
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import sqlite3
from core.database import connect
from core.time_utils import require_aware,parse_utc_datetime
from services.paper_performance import paper_performance
from recovery.kill_switch import entries_blocked

IST=ZoneInfo("Asia/Kolkata")

def _decimal(value,name):
    try:result=Decimal(str(value))
    except (InvalidOperation,TypeError,ValueError) as exc:raise ValueError(f"{name} must be numeric") from exc
    if not result.is_finite():raise ValueError(f"{name} must be finite")
    return result

def daily_paper_stats(now=None):
    current=(datetime.now(timezone.utc) if now is None else require_aware(now,field="now")).astimezone(IST)
    try:
        with connect() as db:
            rows=db.execute("SELECT net_pnl,closed_at FROM positions WHERE status='CLOSED' AND closed_at IS NOT NULL ORDER BY closed_at").fetchall()
    except sqlite3.OperationalError:
        return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),"journal_available":False}
    selected=[]
    for row in rows:
        try:
            closed=parse_utc_datetime(row["closed_at"])
            if closed.astimezone(IST).date()==current.date():
                selected.append(_decimal(row["net_pnl"] or "0","net_pnl"))
        except (TypeError,ValueError):
            return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),"journal_available":False}
    return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
      "realized_net_pnl":sum(selected,Decimal("0")),"journal_available":True,
      "session_date":current.date().isoformat()}

def assess_new_entry(qty,entry,stop,positions,equity=None,target_price=None,now=None,side=None,
                     symbol=None,sector=None,liquidity_positions=None,observed_spread_bps=None,
                     correlation_matrix=None):
    if equity is not None:eq=_decimal(equity,"equity")
    else:
        try:eq=_decimal(paper_performance()["balance"],"equity")
        except sqlite3.OperationalError:eq=Decimal("5000.00")
    e,sl,q=_decimal(entry,"entry"),_decimal(stop,"stop"),_decimal(qty,"quantity")
    reasons=[]
    if eq<=0 or e<=0 or sl<=0 or q<=0:reasons.append("INVALID_EQUITY_OR_ORDER")
    if sum(p.get("status")=="OPEN" for p in positions)>=2:reasons.append("MAX_SLOTS")
    concentration=None
    if symbol and side in {"LONG","SHORT"} and eq>0 and q>0 and e>0:
        from risk.concentration_guard import assess_concentration
        from services.market_data import SECTOR_MAP
        book=[]
        for position in positions:
            if position.get("status")!="OPEN":continue
            raw_symbol=str(position["symbol"])
            from services.market_data import canonical_symbol
            existing_symbol=canonical_symbol(raw_symbol)
            normalized=raw_symbol.replace("NSE:","").replace("-EQ","")
            existing_sector=SECTOR_MAP.get(raw_symbol) or SECTOR_MAP.get(normalized) or "UNKNOWN"
            book.append({"symbol":existing_symbol,"sector":existing_sector,
                "side":position["side"],"notional":str(_decimal(position["entry_price"],"position_entry")*
                    _decimal(position["quantity"],"position_quantity"))})
        from services.market_data import canonical_symbol
        canonical=canonical_symbol(str(symbol))
        book.append({"symbol":canonical,"sector":sector or SECTOR_MAP.get(str(symbol),"UNKNOWN"),
            "side":side,"notional":str(e*q)})
        concentration=assess_concentration(book,portfolio_equity=str(eq),
            correlation_matrix=correlation_matrix)
        if not concentration["entries_allowed"]:reasons.append("PORTFOLIO_CONCENTRATION_OR_CORRELATION")
    liquidity=None
    if symbol:
        if liquidity_positions is None or observed_spread_bps is None:
            liquidity={"status":"INSUFFICIENT_DATA","entries_allowed":False,
                "reason":"PORTFOLIO_LIQUIDITY_OBSERVATIONS_MISSING"}
            reasons.append("PORTFOLIO_LIQUIDITY_DATA_UNAVAILABLE")
        else:
            from risk.portfolio_liquidity import portfolio_liquidity_check
            liquidity=portfolio_liquidity_check(liquidity_positions,observed_spread_bps=str(observed_spread_bps))
            if not liquidity.get("entries_allowed"):
                reasons.append("PORTFOLIO_LIQUIDITY_STRESS_FAILED")
    estimated_exit_costs=(e+sl)*q*Decimal("0.0005")+Decimal("40")
    risk=abs(e-sl)*q+estimated_exit_costs
    risk_pct=(risk/eq*100) if eq>0 else Decimal("999")
    if risk_pct>Decimal("0.50"):reasons.append("PHASE_1_RISK_PER_TRADE")
    stop_pct=(abs(e-sl)/e*100) if e>0 else Decimal("999")
    if stop_pct>Decimal("1.00"):reasons.append("PHASE_1_STOP_DISTANCE")
    rr=Decimal("0")
    if side is not None and side not in {"LONG","SHORT"}:reasons.append("INVALID_SIDE")
    if target_price is None:reasons.append("TARGET_REQUIRED")
    else:
        target=_decimal(target_price,"target_price")
        direction_valid=(side is None or (side=="LONG" and sl<e<target) or
                        (side=="SHORT" and target<e<sl))
        if not direction_valid:reasons.append("INVALID_STOP_OR_TARGET_DIRECTION")
        reward=abs(target-e)
        rr=reward/abs(e-sl) if e!=sl else Decimal("0")
        if rr<Decimal("2.00"):reasons.append("MINIMUM_2R_REWARD")
    daily=daily_paper_stats(now)
    if not daily.get("journal_available",False):reasons.append("DATABASE_UNAVAILABLE")
    day_start_equity=max(Decimal("0"),eq-daily["realized_net_pnl"])
    daily_cap=day_start_equity*Decimal("1.50")/100
    if daily["losing_trades"]>=3:reasons.append("THREE_LOSSES_DAILY_HALT")
    if daily["realized_net_pnl"]<=-daily_cap:reasons.append("DAILY_LOSS_LIMIT")
    try:
        with connect() as db:
            frozen=entries_blocked(db)
            row=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
    except sqlite3.OperationalError:
        frozen=True;row=None
        if "DATABASE_UNAVAILABLE" not in reasons:reasons.append("DATABASE_UNAVAILABLE")
    if frozen:reasons.append("HIERARCHICAL_KILL_SWITCH")
    if row and str(row["value"]).upper() not in {"OFF","0","FALSE",""}:reasons.append("KILL_SWITCH")
    return {"approved":not reasons,"risk_rupees":str(risk),"risk_pct":str(risk_pct),
      "daily":{k:str(v) for k,v in daily.items()},"daily_loss_limit_rupees":str(daily_cap),
      "day_start_equity":str(day_start_equity),"estimated_exit_costs_rupees":str(estimated_exit_costs),
      "reward_risk":str(rr),"concentration":concentration,"portfolio_liquidity":liquidity,"phase":"PHASE_1_VALIDATION","reasons":list(dict.fromkeys(reasons)),
      "note":"Paper equity is starting capital plus realized paper P&L; FYERS cash is not used."}
