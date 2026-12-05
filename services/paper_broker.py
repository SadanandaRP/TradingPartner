from decimal import Decimal
from datetime import datetime,timezone
import uuid
from core.database import connect
from core.journal import append_event

def positions():
    with connect() as db:return [dict(r) for r in db.execute("SELECT * FROM positions ORDER BY opened_at DESC")]

def open_position(symbol,side,qty,bid,ask,stop,target,*,strategy_managed=False):
    if side not in {"LONG","SHORT"}:raise ValueError("Invalid side")
    if qty<1 or qty>1000:raise ValueError("Quantity must be 1..1000")
    entry=Decimal(ask if side=="LONG" else bid);sl=Decimal(stop);tp=Decimal(target)
    if side=="LONG" and not sl<entry<tp:raise ValueError("LONG requires stop < entry < target")
    if side=="SHORT" and not tp<entry<sl:raise ValueError("SHORT requires target < entry < stop")
    pid="PAPER-"+uuid.uuid4().hex[:10].upper();now=datetime.now(timezone.utc).isoformat()
    with connect() as db:
        if db.execute("SELECT COUNT(*) n FROM positions WHERE status='OPEN'").fetchone()["n"]>=2:
            raise ValueError("Phase 1 max two open slots")
        db.execute("""INSERT INTO positions(position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,opened_at,initial_stop_loss,peak_r,strategy_managed)
          VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",(pid,symbol,side,qty,str(entry),str(sl),str(tp),"OPEN",now,str(sl),"0",1 if strategy_managed else 0))
    ev=append_event("PAPER_ORDER_FILLED",{"position_id":pid,"symbol":symbol,"side":side,"qty":qty,"fill":str(entry),"strategy_managed":bool(strategy_managed)})
    return {"position_id":pid,"symbol":symbol,"side":side,"quantity":qty,"entry_price":str(entry),"stop_loss":str(sl),"target_price":str(tp),"status":"OPEN","strategy_managed":bool(strategy_managed),"journal":ev}

def close_position(pid,bid,ask,reason="MANUAL"):
    with connect() as db:
        p=db.execute("SELECT * FROM positions WHERE position_id=? AND status='OPEN'",(pid,)).fetchone()
        if not p:raise ValueError("Open paper position not found")
        exitp=Decimal(bid if p["side"]=="LONG" else ask);entry=Decimal(p["entry_price"]);qty=int(p["quantity"])
        gross=(exitp-entry)*qty if p["side"]=="LONG" else (entry-exitp)*qty
        costs=(entry+exitp)*qty*Decimal("0.0005")+Decimal("40");net=gross-costs
        db.execute("UPDATE positions SET status='CLOSED',closed_at=?,exit_price=?,gross_pnl=?,net_pnl=? WHERE position_id=?",
          (datetime.now(timezone.utc).isoformat(),str(exitp),str(gross),str(net),pid))
    ev=append_event("PAPER_POSITION_CLOSED",{"position_id":pid,"exit_price":str(exitp),"gross_pnl":str(gross),"estimated_costs":str(costs),"net_pnl":str(net),"reason":reason})
    return {"position_id":pid,"exit_price":str(exitp),"gross_pnl":str(gross),"estimated_costs":str(costs),"net_pnl":str(net),"journal":ev}
