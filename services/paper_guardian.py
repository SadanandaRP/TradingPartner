"""Persisted, fail-closed paper trade guardian for strategy-managed positions."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
import json
from datetime import datetime,timezone
from services.clock_health import get_clock_health
from core.database import connect
from core.journal import append_event_in_transaction
from services.paper_broker import close_position
from services.strategy_engine import target_stop_r
from services.trade_excursion_analytics import update_excursion_state
from zoneinfo import ZoneInfo
from core.time_utils import parse_utc_datetime
IST=ZoneInfo("Asia/Kolkata")
MAX_LOSS_STOP_PCT=Decimal("2.0")

def round_protective_stop(price,tick_size,side):
    from services.execution_management_policy import round_protective_stop as shared
    return shared(price,tick_size,side)

def fixed_percentage_stop(entry,tick_size,side,stop_pct=MAX_LOSS_STOP_PCT):
    from services.execution_management_policy import fixed_percentage_stop as shared
    return shared(entry,tick_size,side,stop_pct)

def executable_net_peak_r(side,entry,mark,one_r,quantity,*,fee_rate="0.0005",fixed_cost="40"):
    from services.execution_management_policy import executable_net_peak_r as shared
    return shared(side,entry,mark,one_r,quantity,fee_rate=fee_rate,fixed_cost=fixed_cost)

def _close_with_verified_depth(position,quote,reason):
    from services.market_data import attach_market_depth,fetch_live_depth
    symbol=position["symbol"]
    if quote.get("depth_valid") is True and quote.get("depth_source") == "FYERS_DEPTH":
        snapshot = quote
    else:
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
    clock=get_clock_health()
    clock_ok=clock.get("status")=="VALID"
    with connect() as db:
        rows=[dict(r) for r in db.execute("SELECT * FROM positions WHERE status='OPEN' AND strategy_managed=1")]
    for p in rows:
        q=quotes_by_symbol.get(p["symbol"])
        if not q:
            actions.append({"position_id":p["position_id"],"action":"EXIT_DATA_UNAVAILABLE",
                "reason":"FYERS_QUOTE_MISSING"})
            continue
        try:
            from services.market_data import validate_quote, canonical_symbol
            if q.get("fyers_symbol") != canonical_symbol(p["symbol"]):
                raise ValueError("POSITION_QUOTE_SYMBOL_MISMATCH")
            check=validate_quote(
                bid=q.get("bid"), ask=q.get("ask"), ltp=q.get("ltp"),
                volume=q.get("volume"), timestamp=q.get("last_trade_timestamp", q.get("timestamp")),
                received_at=q.get("response_received_at", q.get("received_at")),
                max_age_seconds=15,
            )
            if not check.get("quote_valid"):
                raise ValueError("POSITION_QUOTE_STALE_OR_INVALID")
            q={**q,"quote_valid":True,"last_trade_age_seconds":check.get("last_trade_age_seconds")}
        except (ValueError,KeyError,TypeError) as exc:
            actions.append({"position_id":p["position_id"],"action":"EXIT_DATA_UNAVAILABLE",
                "reason":"FRESH_FYERS_SOCKET_OR_DEPTH_QUOTE_REQUIRED","detail":str(exc)[:160]})
            continue
        side=p["side"];mark=Decimal(str(q["bid"] if side=="LONG" else q["ask"]))
        entry=Decimal(p["entry_price"]);initial=Decimal(p["initial_stop_loss"] or p["stop_loss"])
        one_r=abs(entry-initial)
        if one_r<=0:continue
        from services.execution_management_policy import evaluate_protective_management
        management=evaluate_protective_management(
            side=side,entry=entry,initial_stop=initial,current_stop=p["stop_loss"],
            mark=mark,quantity=p["quantity"],tick_size=p.get("tick_size"),
            prior_peak_r=p["peak_r"] or "0",
        )
        net_peak=management["net_peak_r"]
        friction=management["friction_per_share"]
        peak=management["peak_r"]
        try:
            prior_excursion=json.loads(p.get("excursion_json") or "{}")
            if not isinstance(prior_excursion,dict):
                prior_excursion={}
        except (TypeError,ValueError):
            prior_excursion={}
        # Preserve the already-recorded peak for positions opened before this
        # analytics migration; their earlier MAE/time history remains unknown.
        prior_excursion.setdefault("mfe_r",str(max(Decimal(p.get("mfe_r") or "0"),Decimal(p.get("peak_r") or "0"))))
        prior_excursion.setdefault("mae_r",p.get("mae_r") or "0")
        prior_excursion.setdefault("time_in_r_buckets",{})
        observed_at=datetime.now(timezone.utc).isoformat()
        excursion_state=update_excursion_state(
            prior_excursion,side=side,entry=entry,initial_stop=initial,
            quantity=p["quantity"],mark=mark,observed_at=observed_at,
            interval_cap_seconds=60,
        )
        # Persist the latest observed excursion before evaluating exits, so the
        # final stop/EOD sample is included even when this cycle closes the trade.
        excursion_json=json.dumps(excursion_state,sort_keys=True)
        with connect() as db:
            saved=db.execute(
                "UPDATE positions SET mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=? AND status='OPEN'",
                (excursion_state["mfe_r"],excursion_state["mae_r"],excursion_json,p["position_id"]),
            )
        if saved.rowcount!=1:
            continue
        prior_excursion=excursion_state
        new_stop=management["trailing_stop"]
        stop=Decimal(p["stop_loss"])
        now_ist=datetime.now(timezone.utc).astimezone(IST)
        timestamp_error=False
        try:
            opened_at=parse_utc_datetime(p["opened_at"])
            prior_session=opened_at.astimezone(IST).date()<now_ist.date()
        except (TypeError,ValueError,OverflowError):
            timestamp_error=True
            prior_session=False
        eod_freeze=(now_ist.time().replace(tzinfo=None)>=datetime.strptime("15:12","%H:%M").time())
        stop_hit=mark<=stop if side=="LONG" else mark>=stop
        candidate=management["candidate_stop"]
        improves=management["improves"]
        tightened_stop_hit=management["tightened_stop_hit"]
        time_exit_allowed=clock_ok and not timestamp_error
        if not time_exit_allowed and not (stop_hit or tightened_stop_hit):
            actions.append({"position_id":p["position_id"],"action":"TIME_BASED_EXIT_UNAVAILABLE",
                "reason":"CLOCK_SYNC_UNVERIFIED" if not clock_ok else "OPENED_AT_TIMESTAMP_INVALID"})
        if stop_hit or tightened_stop_hit or (time_exit_allowed and (eod_freeze or prior_session)):
            reason="AUTO_STOP" if stop_hit or tightened_stop_hit else "RECOVERY_PRIOR_SESSION" if prior_session else "EOD_SQUARE_OFF"
            result=_close_with_verified_depth(p,q,reason)
            actions.append({"position_id":p["position_id"],"action":"CLOSED","reason":reason,"result":result})
            continue
        previous_peak=Decimal(p["peak_r"] or "0")
        improvement=(candidate-stop) if side=="LONG" else (stop-candidate)
        minimum_step=max(one_r*Decimal("0.25"),Decimal("0.15"))
        cooldown_ok=True
        if p.get("last_managed_at"):
            try:
                last_managed=parse_utc_datetime(p["last_managed_at"])
                cooldown_ok=(datetime.now(timezone.utc)-last_managed).total_seconds()>=3
            except (TypeError,ValueError,OverflowError):
                cooldown_ok=False
        update_stop=improves and improvement>=minimum_step and cooldown_ok
        if peak>previous_peak or update_stop or excursion_state != prior_excursion:
            with connect() as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    managed_at=datetime.now(timezone.utc).isoformat()
                    excursion_json=json.dumps(excursion_state,sort_keys=True)
                    if update_stop:
                        updated=db.execute("UPDATE positions SET stop_loss=?,peak_r=?,last_managed_at=?,mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=? AND status='OPEN'",
                          (str(candidate),str(peak),managed_at,excursion_state["mfe_r"],excursion_state["mae_r"],excursion_json,p["position_id"]))
                    else:
                        updated=db.execute("UPDATE positions SET peak_r=?,mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=? AND status='OPEN'",
                          (str(peak),excursion_state["mfe_r"],excursion_state["mae_r"],excursion_json,p["position_id"]))
                    if updated.rowcount!=1:
                        db.execute("ROLLBACK")
                        continue
                    if update_stop:
                        append_event_in_transaction(db,"PAPER_PROTECTIVE_STOP_RAISED",{
                          "position_id":p["position_id"],"old_stop":str(stop),
                          "new_stop":str(candidate),"peak_r":str(peak)},created_at=managed_at)
                    db.execute("COMMIT")
                except Exception:
                    db.execute("ROLLBACK")
                    raise
        if update_stop:
            actions.append({"position_id":p["position_id"],"action":"STOP_RAISED","stop_loss":str(candidate),"peak_r":str(peak)})
        elif peak>previous_peak:
            actions.append({"position_id":p["position_id"],"action":"PEAK_UPDATED","peak_r":str(peak)})
    return actions
