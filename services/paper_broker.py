from decimal import Decimal, InvalidOperation
from datetime import datetime,timezone
import uuid
import json
from core.database import connect
from core.journal import append_event_in_transaction
from core.config import settings
from recovery.kill_switch import entries_blocked
from services.trading_costs import calculate_equity_intraday_charges
from services.trade_excursion_analytics import finalize_excursion_metrics

def positions():
    with connect() as db:return [dict(r) for r in db.execute("SELECT * FROM positions ORDER BY opened_at DESC")]

def _positive_decimal(value, name):
    try:
        result=Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{name} must be a valid decimal price")
    if not result.is_finite() or result <= 0:
        raise ValueError(f"{name} must be finite and greater than zero")
    return result

def open_position(symbol,side,qty,bid,ask,stop,target,*,strategy_managed=False,session_key=None,
                  tick_size=None,entry_metadata=None,quote_snapshot=None,
                  require_market_session=False,max_open_positions=2):
    """Create a paper fill only after a final, serialized safety check.

    This is deliberately not a broker gateway: it never submits an exchange order.
    """
    if not settings.paper_only or settings.live_orders_enabled:
        raise RuntimeError("Paper broker refuses operation outside PAPER_ONLY mode")
    if not isinstance(max_open_positions,int) or isinstance(max_open_positions,bool) or not 1<=max_open_positions<=4:
        raise ValueError("max_open_positions must be between 1 and 4")
    if side not in {"LONG","SHORT"}:raise ValueError("Invalid side")
    if not isinstance(qty,int) or isinstance(qty,bool) or qty<1 or qty>1000:
        raise ValueError("Quantity must be 1..1000")
    symbol=str(symbol).strip().upper()
    if not symbol or len(symbol)>40:raise ValueError("Invalid symbol")
    bid_d=_positive_decimal(bid,"bid");ask_d=_positive_decimal(ask,"ask")
    if bid_d>ask_d:raise ValueError("Crossed quote: bid cannot exceed ask")
    entry=ask_d if side=="LONG" else bid_d
    sl=_positive_decimal(stop,"stop");tp=_positive_decimal(target,"target")
    tick=_positive_decimal(tick_size,"tick_size") if tick_size is not None else None
    if tick is not None:
        for name,price in (("bid",bid_d),("ask",ask_d),("entry",entry),("stop",sl),("target",tp)):
            if price % tick != 0:
                raise ValueError(f"{name} price is not aligned to instrument tick size")
    if entry_metadata is not None and (not strategy_managed or not isinstance(entry_metadata,dict)):
        raise ValueError("entry_metadata is only accepted as a strategy-managed dictionary")
    if require_market_session:
        if not isinstance(quote_snapshot,dict):
            raise ValueError("A fresh FYERS quote snapshot is required for a final paper-entry check")
        from services.market_data import canonical_symbol,validate_quote
        if quote_snapshot.get("source")!="FYERS":
            raise ValueError("FINAL_MARKET_DATA_SOURCE_MUST_BE_FYERS")
        if quote_snapshot.get("fyers_symbol")!=canonical_symbol(symbol):
            raise ValueError("FINAL_FYERS_QUOTE_SYMBOL_MISMATCH")
        check=validate_quote(bid=quote_snapshot.get("bid"),ask=quote_snapshot.get("ask"),
            ltp=quote_snapshot.get("ltp"),volume=quote_snapshot.get("volume"),
            timestamp=quote_snapshot.get("timestamp"),
            received_at=quote_snapshot.get("response_received_at"),max_age_seconds=15)
        if not check["entry_eligible"]:
            raise ValueError("FINAL_FYERS_QUOTE_VALIDATION_FAILED:"+",".join(check["entry_rejection_reasons"]))
        if Decimal(str(quote_snapshot.get("bid")))!=bid_d or Decimal(str(quote_snapshot.get("ask")))!=ask_d:
            raise ValueError("FINAL_FYERS_QUOTE_CHANGED_BEFORE_PAPER_COMMIT")
        depth_bid=quote_snapshot.get("bid_depth_qty");depth_ask=quote_snapshot.get("ask_depth_qty")
        top_bid=quote_snapshot.get("bid_top_qty");top_ask=quote_snapshot.get("ask_top_qty")
        if not (quote_snapshot.get("depth_valid") is True
                and quote_snapshot.get("depth_source")=="FYERS_DEPTH"
                and isinstance(depth_bid,int) and not isinstance(depth_bid,bool) and depth_bid>0
                and isinstance(depth_ask,int) and not isinstance(depth_ask,bool) and depth_ask>0
                and isinstance(top_bid,int) and not isinstance(top_bid,bool) and top_bid>0
                and isinstance(top_ask,int) and not isinstance(top_ask,bool) and top_ask>0):
            raise ValueError("FINAL_VERIFIED_FYERS_L2_DEPTH_REQUIRED")
        entry_top=top_ask if side=="LONG" else top_bid
        if entry_top<qty:
            raise ValueError("FINAL_TOP_OF_BOOK_DEPTH_BELOW_PAPER_QUANTITY")
        from services.market_session import market_session_status
        from services.clock_health import get_clock_health
        from core.journal import verify_chain
        clock=get_clock_health()
        journal=verify_chain()
        if not journal.get("valid"):
            raise ValueError("FINAL_JOURNAL_INTEGRITY_CHECK_FAILED")
        if clock.get("status")!="VALID":
            raise ValueError("FINAL_DUAL_NTP_CLOCK_SYNC_NOT_VERIFIED")
        session=market_session_status()
        if not (session.get("calendar_verified") and session.get("is_trading_day")
                and session.get("entry_window_allowed_by_clock")):
            raise ValueError("FINAL_NSE_ENTRY_SESSION_CHECK_FAILED")
        if session_key:
            parts=session_key.split(":")
            if len(parts)>=3 and parts[0] in {"paper_entry","strategy_entry"} and parts[1]!=session["session_date"]:
                raise ValueError("PAPER_ENTRY_SESSION_KEY_DATE_MISMATCH")
    if side=="LONG" and not sl<entry<tp:raise ValueError("LONG requires stop < entry < target")
    if side=="SHORT" and not tp<entry<sl:raise ValueError("SHORT requires target < entry < stop")
    pid="PAPER-"+uuid.uuid4().hex[:10].upper();now=datetime.now(timezone.utc).isoformat()
    # BEGIN IMMEDIATE serializes competing writers so slot/duplicate checks cannot race.
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            if entries_blocked(db):
                raise ValueError("ENTRY_BLOCKED_BY_HIERARCHICAL_KILL_SWITCH")
            legacy=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
            if legacy and str(legacy["value"]).upper() not in {"OFF","0","FALSE",""}:
                raise ValueError("ENTRY_BLOCKED_BY_LEGACY_KILL_SWITCH")
            if db.execute("SELECT COUNT(*) n FROM positions WHERE status='OPEN'").fetchone()["n"]>=max_open_positions:
                limit_label={1:"one",2:"two",3:"three",4:"four"}[max_open_positions]
                raise ValueError(f"max {limit_label} open slots")
            if db.execute("SELECT 1 FROM positions WHERE status='OPEN' AND symbol=?",(symbol,)).fetchone():
                raise ValueError("SYMBOL_ALREADY_HAS_OPEN_POSITION")
            if session_key:
                if not isinstance(session_key,str) or not session_key.strip():
                    raise ValueError("Invalid strategy session reservation key")
                if db.execute("SELECT 1 FROM app_state WHERE key=?",(session_key,)).fetchone():
                    raise ValueError("ONE_ENTRY_PER_SYMBOL_PER_DAY")
            db.execute("""INSERT INTO positions(position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,opened_at,initial_stop_loss,peak_r,strategy_managed,tick_size)
              VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",(pid,symbol,side,qty,str(entry),str(sl),str(tp),"OPEN",now,str(sl),"0",1 if strategy_managed else 0,str(tick) if tick is not None else None))
            if session_key:
                db.execute("INSERT INTO app_state(key,value) VALUES(?,?)",(session_key,pid))
            ev=append_event_in_transaction(db,"PAPER_ORDER_FILLED",{
                "position_id":pid,"symbol":symbol,"side":side,"qty":qty,"fill":str(entry),
                "strategy_managed":bool(strategy_managed),"session_key":session_key})
            strategy_ev=None
            if strategy_managed:
                metadata=entry_metadata or {}
                strategy_payload={"position_id":pid,"symbol":symbol,"side":side,
                    "quantity":qty,"source":"FYERS","mode":"PAPER"}
                for field in ("score","module_scores","indicators","risk_checks","runway_r",
                              "cost_economics","portfolio_risk","execution_contract"):
                    if field in metadata:strategy_payload[field]=metadata[field]
                strategy_ev=append_event_in_transaction(db,"STRATEGY_PAPER_ENTRY",strategy_payload)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return {"position_id":pid,"symbol":symbol,"side":side,"quantity":qty,"entry_price":str(entry),"stop_loss":str(sl),"target_price":str(tp),"status":"OPEN","strategy_managed":bool(strategy_managed),"journal":ev,"strategy_journal":strategy_ev}

def _validate_exit_snapshot(position,bid_d,ask_d,quote_snapshot):
    from services.market_data import canonical_symbol,validate_quote
    if quote_snapshot.get("source")!="FYERS" or quote_snapshot.get("fyers_symbol")!=canonical_symbol(position["symbol"]):
        raise ValueError("FINAL_EXIT_QUOTE_SOURCE_OR_SYMBOL_MISMATCH")
    check=validate_quote(bid=quote_snapshot.get("bid"),ask=quote_snapshot.get("ask"),
        ltp=quote_snapshot.get("ltp"),volume=quote_snapshot.get("volume"),
        timestamp=quote_snapshot.get("timestamp"),
        received_at=quote_snapshot.get("response_received_at"),max_age_seconds=15)
    if not check["quote_valid"]:
        raise ValueError("FINAL_EXIT_FYERS_QUOTE_INVALID_OR_STALE")
    if Decimal(str(quote_snapshot.get("bid")))!=bid_d or Decimal(str(quote_snapshot.get("ask")))!=ask_d:
        raise ValueError("FINAL_EXIT_QUOTE_CHANGED_BEFORE_COMMIT")
    if not (quote_snapshot.get("depth_valid") is True and quote_snapshot.get("depth_source")=="FYERS_DEPTH"):
        raise ValueError("FINAL_EXIT_VERIFIED_FYERS_DEPTH_REQUIRED")
    exit_top=quote_snapshot.get("bid_top_qty") if position["side"]=="LONG" else quote_snapshot.get("ask_top_qty")
    if not isinstance(exit_top,int) or isinstance(exit_top,bool) or exit_top<int(position["quantity"]):
        raise ValueError("FINAL_EXIT_TOP_OF_BOOK_DEPTH_INSUFFICIENT")
    exit_price=bid_d if position["side"]=="LONG" else ask_d
    if position["tick_size"] and exit_price%Decimal(position["tick_size"])!=0:
        raise ValueError("FINAL_EXIT_PRICE_NOT_TICK_ALIGNED")
    from services.market_session import market_session_status
    session=market_session_status()
    if not (session.get("calendar_verified") and session.get("is_trading_day")
            and session.get("market_open") and session.get("clock_verified")):
        raise ValueError("FINAL_EXIT_SESSION_OR_CLOCK_NOT_VERIFIED")

def close_position(pid,bid,ask,reason="MANUAL",*,quote_snapshot=None):
    bid_d=_positive_decimal(bid,"bid");ask_d=_positive_decimal(ask,"ask")
    if bid_d>ask_d:raise ValueError("Crossed quote: bid cannot exceed ask")
    pre=None
    if quote_snapshot is not None:
        with connect() as read_db:
            pre=read_db.execute("SELECT * FROM positions WHERE position_id=? AND status='OPEN'",(pid,)).fetchone()
        if not pre:raise ValueError("Open paper position not found or already closed")
        _validate_exit_snapshot(pre,bid_d,ask_d,quote_snapshot)
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            p=db.execute("SELECT * FROM positions WHERE position_id=? AND status='OPEN'",(pid,)).fetchone()
            if not p:raise ValueError("Open paper position not found or already closed")
            if pre is not None and (p["symbol"]!=pre["symbol"] or p["side"]!=pre["side"]
                    or int(p["quantity"])!=int(pre["quantity"]) or p["tick_size"]!=pre["tick_size"]):
                raise ValueError("POSITION_CHANGED_DURING_EXIT_VALIDATION")
            exitp=bid_d if p["side"]=="LONG" else ask_d;entry=Decimal(p["entry_price"]);qty=int(p["quantity"])
            gross=(exitp-entry)*qty if p["side"]=="LONG" else (entry-exitp)*qty
            charge_breakdown=calculate_equity_intraday_charges(entry_price=entry,exit_price=exitp,quantity=qty,side=p["side"])
            costs=Decimal(charge_breakdown["total_charges"]);net=gross-costs
            closed_at=datetime.now(timezone.utc).isoformat()
            try:
                excursion_state=json.loads(p["excursion_json"] or "{}")
            except (TypeError,ValueError):
                excursion_state={}
            one_r=abs(entry-Decimal(p["initial_stop_loss"] or p["stop_loss"]))
            excursion=finalize_excursion_metrics(
                excursion_state,realised_net_pnl=net,one_r=one_r,quantity=qty
            )
            updated=db.execute("""UPDATE positions SET status='CLOSED',closed_at=?,exit_price=?,
              gross_pnl=?,net_pnl=?,costs_json=?,mfe_r=?,mae_r=?,realised_r=?,
              profit_given_back_r=?,excursion_json=?
              WHERE position_id=? AND status='OPEN'""",
              (closed_at,str(exitp),str(gross),str(net),json.dumps(charge_breakdown,sort_keys=True),
               excursion["mfe_r"],excursion["mae_r"],excursion["realised_r"],
               excursion["profit_given_back_r"],json.dumps(excursion_state,sort_keys=True),pid))
            if updated.rowcount!=1:raise ValueError("Position close lost a concurrent state race")
            ev=append_event_in_transaction(db,"PAPER_POSITION_CLOSED",{
                "position_id":pid,"exit_price":str(exitp),"gross_pnl":str(gross),
                "estimated_costs":str(costs),"charge_breakdown":charge_breakdown,"net_pnl":str(net),"reason":reason,"excursion_metrics":excursion},created_at=closed_at)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return {"position_id":pid,"exit_price":str(exitp),"gross_pnl":str(gross),"estimated_costs":str(costs),"charge_breakdown":charge_breakdown,"net_pnl":str(net),"excursion_metrics":excursion,"journal":ev}
