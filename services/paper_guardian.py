"""Persisted, fail-closed paper trade guardian for strategy-managed positions."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from datetime import datetime,timezone
from services.clock_health import get_clock_health
from core.database import connect
from core.journal import append_event_in_transaction
from services.paper_broker import close_position
from services.strategy_engine import target_stop_r
from zoneinfo import ZoneInfo
from core.time_utils import parse_utc_datetime
IST=ZoneInfo('Asia/Kolkata')

def round_protective_stop(price,tick_size,side):
    """Round a protective stop conservatively to the instrument tick."""
    if side not in {"LONG","SHORT"}:raise ValueError("side must be LONG or SHORT")
    value=Decimal(str(price));tick=Decimal(str(tick_size))
    if not value.is_finite() or not tick.is_finite() or tick<=0:
        raise ValueError("price and tick_size must be finite; tick_size must be positive")
    rounding=ROUND_FLOOR if side=="LONG" else ROUND_CEILING
    return (value/tick).to_integral_value(rounding=rounding)*tick

def executable_net_peak_r(side,entry,mark,one_r,quantity,*,fee_rate="0.0005",fixed_cost="40"):
    """Return executable net-of-cost peak R and friction per share."""
    if side not in {"LONG","SHORT"}:raise ValueError("side must be LONG or SHORT")
    e,m,r=Decimal(str(entry)),Decimal(str(mark)),Decimal(str(one_r))
    qty=int(quantity)
    fee,fixed=Decimal(str(fee_rate)),Decimal(str(fixed_cost))
    if not all(x.is_finite() for x in (e,m,r,fee,fixed)) or min(e,m,r,fee)<0 or r<=0 or qty<=0 or fixed<0:
        raise ValueError("invalid executable peak inputs")
    gross=m-e if side=="LONG" else e-m
    friction=(e+m)*fee+fixed/Decimal(qty)
    return max(Decimal(0),(gross-friction)/r),friction

def _close_with_verified_depth(position,quote,reason):
    from services.market_data import attach_market_depth,fetch_live_depth
    symbol=position["symbol"]
    depth=fetch_live_depth(symbol)
    snapshot=attach_market_depth(quote,depth)
    if not snapshot.get("depth_valid"):
        raise ValueError("EXIT_MATCHED_FYERS_DEPTH_UNAVAILABLE")
    top=snapshot.get("bid_top_qty") if position["side"]=="LONG" else snapshot.get("ask_top_qty")
    if not isinstance(top,int) or isinstance(top,bool) or top<int(position["quantity"]):
        raise ValueError("EXIT_TOP_OF_BOOK_DEPTH_INSUFFICIENT")
    return close_position(position["position_id"],str(snapshot["bid"]),str(snapshot["ask"]),
        reason=reason,quote_snapshot=snapshot)

def manage_strategy_positions(quotes_by_symbol):
    actions=[]
    with connect() as db:
        rows=[dict(r) for r in db.execute("SELECT * FROM positions WHERE status='OPEN' AND strategy_managed=1")]
    for p in rows:
        q=quotes_by_symbol.get(p["symbol"])
        if not q or not q.get("quote_valid"):continue
        side=p["side"];mark=Decimal(str(q["bid"] if side=="LONG" else q["ask"]))
        entry=Decimal(p["entry_price"]);initial=Decimal(p["initial_stop_loss"] or p["stop_loss"])
        one_r=abs(entry-initial)
        if one_r<=0:continue
        net_peak,friction=executable_net_peak_r(side,entry,mark,one_r,p["quantity"])
        peak=max(Decimal(p["peak_r"] or "0"),net_peak)
        new_stop=target_stop_r(peak,entry,one_r,side,friction_per_share=friction)
        target=Decimal(p["target_price"])
        stop=Decimal(p["stop_loss"])
        now_ist=datetime.now(timezone.utc).astimezone(IST)
        opened_at=parse_utc_datetime(p["opened_at"])
        prior_session=opened_at.astimezone(IST).date()<now_ist.date()
        eod_freeze=now_ist.time().replace(tzinfo=None)>=datetime.strptime("15:12","%H:%M").time()
        stop_hit=mark<=stop if side=="LONG" else mark>=stop
        target_hit=mark>=target if side=="LONG" else mark<=target
        if new_stop and p.get("tick_size"):
            candidate=round_protective_stop(new_stop["stop_price"],p["tick_size"],side)
        else:
            # Legacy positions without persisted tick metadata retain their existing stop.
            candidate=stop
        improves=candidate>stop if side=="LONG" else candidate<stop
        tightened_stop_hit=(mark<=candidate if side=="LONG" else mark>=candidate) if improves else False
        if (not clock_ok or timestamp_error) and not (stop_hit or target_hit or tightened_stop_hit):
            actions.append({"position_id":p["position_id"],"action":"TIME_BASED_EXIT_UNAVAILABLE",
                "reason":"CLOCK_SYNC_UNVERIFIED" if not clock_ok else "OPENED_AT_TIMESTAMP_INVALID"})
        if stop_hit or target_hit or tightened_stop_hit or eod_freeze or prior_session:
            reason="AUTO_STOP" if stop_hit or tightened_stop_hit else "AUTO_TARGET" if target_hit else "RECOVERY_PRIOR_SESSION" if prior_session else "EOD_SQUARE_OFF"
            result=close_position(p["position_id"],str(q["bid"]),str(q["ask"]),reason)
            actions.append({"position_id":p["position_id"],"action":"CLOSED","reason":reason,"result":result})
            continue
        if improves:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    managed_at=datetime.now(timezone.utc).isoformat()
                    updated=db.execute("UPDATE positions SET stop_loss=?,peak_r=?,last_managed_at=? WHERE position_id=? AND status='OPEN'",
                      (str(candidate),str(peak),managed_at,p["position_id"]))
                    if updated.rowcount!=1:
                        db.execute("ROLLBACK")
                        continue
                    append_event_in_transaction(db,"PAPER_PROTECTIVE_STOP_RAISED",{
                      "position_id":p["position_id"],"old_stop":str(stop),
                      "new_stop":str(candidate),"peak_r":str(peak)},created_at=managed_at)
                    db.execute("COMMIT")
                except Exception:
                    db.execute("ROLLBACK")
                    raise
            actions.append({"position_id":p["position_id"],"action":"STOP_RAISED","stop_loss":str(candidate),"peak_r":str(peak)})
    return actions
