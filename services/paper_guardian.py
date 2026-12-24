"""Persisted, fail-closed guardian for all governed open paper positions."""
from decimal import Decimal
import json
from datetime import datetime,timezone
from services.clock_health import get_clock_health
from core.database import connect
from core.journal import append_event_in_transaction
from services.paper_broker import close_position
from services.trade_excursion_analytics import update_excursion_state
from zoneinfo import ZoneInfo
from core.time_utils import parse_utc_datetime
IST=ZoneInfo("Asia/Kolkata")
def round_protective_stop(price,tick_size,side):
    from services.execution_management_policy import round_protective_stop as shared
    return shared(price,tick_size,side)

def fixed_percentage_stop(entry,tick_size,side,stop_pct):
    from services.execution_management_policy import fixed_percentage_stop as shared
    return shared(entry,tick_size,side,stop_pct)

def executable_net_peak_r(side,entry,mark,one_r,quantity):
    from services.execution_management_policy import executable_net_peak_r as shared
    return shared(side,entry,mark,one_r,quantity)

def _close_with_verified_depth(position,quote,reason):
    """Prefer verified L2; permit a clearly labelled L1 paper fallback for automatic exits."""
    from services.market_data import validate_executable_exit_quote
    symbol=position["symbol"]
    snapshot = dict(quote)
    l1_bid, l1_ask = snapshot.get("l1_bid"), snapshot.get("l1_ask")
    if l1_bid is None or l1_ask is None:
        raise ValueError("VERIFIED_ORIGINAL_L1_PRICES_UNAVAILABLE")
    l1_snapshot = dict(snapshot)
    l1_snapshot.update({
        "bid": l1_bid, "ask": l1_ask, "source": "FYERS_DATA_SOCKET",
        "depth_valid": False, "depth_source": None,
        "bid_levels": [], "ask_levels": [],
        "bid_top_qty": None, "ask_top_qty": None,
    })
    l1 = validate_executable_exit_quote(
        l1_snapshot, symbol=symbol, side=position["side"],
        quantity=int(position["quantity"]), require_depth=False, max_age_seconds=15,
    )
    if not l1["valid"]:
        raise ValueError("EXIT_FRESH_FYERS_L1_QUOTE_UNAVAILABLE:" + ",".join(l1["reasons"]))
    l2_valid = False
    try:
        l2 = validate_executable_exit_quote(
            snapshot, symbol=symbol, side=position["side"],
            quantity=int(position["quantity"]), require_depth=True, max_age_seconds=15,
        )
        l2_valid = bool(l2["valid"])
        # A valid live book that cannot absorb the full position is a genuine
        # capacity constraint, not a missing-data case. Never replace a known
        # insufficient L2 book with a fictitious full-size L1 fill.
        if not l2_valid and "EXIT_TOTAL_DEPTH_INSUFFICIENT" in (l2.get("reasons") or []):
            raise ValueError("EXIT_L2_CAPACITY_INSUFFICIENT")
    except ValueError as exc:
        if "EXIT_L2_CAPACITY_INSUFFICIENT" in str(exc):
            raise
        l2_valid = False
    except Exception:
        l2_valid = False
    if not l2_valid:
        if reason not in {"AUTO_STOP","AUTO_TARGET","EOD_SQUARE_OFF","RECOVERY_PRIOR_SESSION"}:
            raise ValueError("VERIFIED_L2_REQUIRED_FOR_NON_AUTOMATIC_EXIT")
        # Do not reuse depth-derived prices after the depth book failed validation.
        snapshot = dict(l1_snapshot)
        snapshot["exit_liquidity_mode"] = "L1_BEST_BID_ASK_PAPER_FALLBACK"
    return close_position(position["position_id"],str(snapshot["bid"]),str(snapshot["ask"]),
        reason=reason,quote_snapshot=snapshot)

def manage_strategy_positions(quotes_by_symbol):
    actions=[]
    try:
        clock=get_clock_health()
    except Exception:
        clock={}
    clock_ok=clock.get("status")=="VALID"
    with connect() as db:
        rows=[dict(r) for r in db.execute("SELECT * FROM positions WHERE status='OPEN'")]
    for p in rows:
        try:
            q=quotes_by_symbol.get(p["symbol"])
            if not q:
                actions.append({"position_id":p["position_id"],"action":"EXIT_DATA_UNAVAILABLE",
                    "reason":"FYERS_QUOTE_MISSING"})
                continue
            try:
                from services.market_data import validate_l1_executable_exit_quote
                check=validate_l1_executable_exit_quote(
                    q, symbol=p["symbol"], side=p["side"],
                    quantity=int(p["quantity"]), max_age_seconds=15,
                )
                if not check["valid"]:
                    raise ValueError("POSITION_EXIT_BOOK_STALE_OR_INVALID:" + ",".join(check["reasons"]))
            except (ValueError,KeyError,TypeError) as exc:
                actions.append({"position_id":p["position_id"],"action":"EXIT_DATA_UNAVAILABLE",
                    "reason":"FRESH_FYERS_SOCKET_OR_DEPTH_QUOTE_REQUIRED","detail":str(exc)[:160]})
                continue
            # Protective decisions and marks must use original L1, never the
            # L2-replaced bid/ask in the combined snapshot. Preserve q unchanged
            # for the later independent L2 close attempt.
            from services.market_data import validate_l1_executable_exit_quote
            l1_bid=q.get("l1_bid",q.get("bid"))
            l1_ask=q.get("l1_ask",q.get("ask"))
            management_quote=dict(q)
            management_quote.update({
                "bid":l1_bid,"ask":l1_ask,"source":"FYERS_DATA_SOCKET",
                "depth_valid":False,"depth_source":None,
                "bid_levels":[],"ask_levels":[],
                "bid_top_qty":None,"ask_top_qty":None,
            })
            side=p["side"]
            spread_midpoint=(Decimal(str(l1_bid))+Decimal(str(l1_ask)))/Decimal("2")
            if spread_midpoint<=0:
                raise ValueError("PROTECTIVE_STOP_SPREAD_MIDPOINT_INVALID")
            spread_pct=((Decimal(str(l1_ask))-Decimal(str(l1_bid)))/spread_midpoint*Decimal("100"))
            if not spread_pct.is_finite() or spread_pct<0:
                raise ValueError("PROTECTIVE_STOP_OBSERVED_SPREAD_INVALID")
            mark=Decimal(str(l1_bid if side=="LONG" else l1_ask))
            entry=Decimal(p["entry_price"]);initial=Decimal(p["initial_stop_loss"] or p["stop_loss"])
            one_r=abs(entry-initial)
            if not one_r.is_finite() or one_r<=0:
                actions.append({
                    "position_id":p["position_id"],
                    "action":"POSITION_MANAGEMENT_ERROR",
                    "reason":"INVALID_INITIAL_STOP_DISTANCE",
                })
                continue
            from services.execution_management_policy import evaluate_protective_management
            management=evaluate_protective_management(
                side=side,entry=entry,initial_stop=initial,current_stop=p["stop_loss"],
                mark=mark,quantity=p["quantity"],tick_size=p.get("tick_size"),
                prior_peak_r=p["peak_r"] or "0",spread_pct=spread_pct,
            )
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
            # The shared protective-management policy already evaluated this exact mark/current-stop pair.
            stop_hit=management["stop_hit"]
            target=Decimal(p["target_price"])
            target_hit=(mark>=target if side=="LONG" else mark<=target)
            candidate=management["candidate_stop"]
            improves=management["improves"]
            tightened_stop_hit=management["tightened_stop_hit"]
            time_exit_allowed=clock_ok and not timestamp_error
            recovery_exit_due=prior_session and not timestamp_error
            if not time_exit_allowed and not recovery_exit_due and not (stop_hit or tightened_stop_hit):
                actions.append({"position_id":p["position_id"],"action":"TIME_BASED_EXIT_UNAVAILABLE",
                    "reason":"CLOCK_SYNC_UNVERIFIED" if not clock_ok else "OPENED_AT_TIMESTAMP_INVALID"})
            if stop_hit or tightened_stop_hit or target_hit or recovery_exit_due or (time_exit_allowed and eod_freeze):
                reason=("AUTO_STOP" if stop_hit or tightened_stop_hit else
                        "AUTO_TARGET" if target_hit else
                        "RECOVERY_PRIOR_SESSION" if prior_session else "EOD_SQUARE_OFF")
                result=_close_with_verified_depth(p,q,reason)
                actions.append({"position_id":p["position_id"],"action":"CLOSED","reason":reason,"result":result})
                continue
            previous_peak=Decimal(p["peak_r"] or "0")
            improvement=management["improvement"]
            cooldown_ok=True
            if p.get("last_managed_at"):
                try:
                    last_managed=parse_utc_datetime(p["last_managed_at"])
                    cooldown_ok=(datetime.now(timezone.utc)-last_managed).total_seconds()>=3
                except (TypeError,ValueError,OverflowError):
                    cooldown_ok=False
            update_stop=improves and improvement>=management["minimum_step"] and cooldown_ok
            if peak>previous_peak or update_stop:
                with connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    try:
                        excursion_json=json.dumps(excursion_state,sort_keys=True)
                        managed_at=None
                        if update_stop:
                            # Let the journal choose a monotonic UTC timestamp; use
                            # that same timestamp for the position's cooldown state.
                            event=append_event_in_transaction(db,"PAPER_PROTECTIVE_STOP_RAISED",{
                              "position_id":p["position_id"],"old_stop":str(stop),
                              "new_stop":str(candidate),"peak_r":str(peak)})
                            managed_at=event["created_at"]
                            updated=db.execute("UPDATE positions SET stop_loss=?,peak_r=?,last_managed_at=?,mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=? AND status='OPEN'",
                              (str(candidate),str(peak),managed_at,excursion_state["mfe_r"],excursion_state["mae_r"],excursion_json,p["position_id"]))
                        else:
                            updated=db.execute("UPDATE positions SET peak_r=?,mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=? AND status='OPEN'",
                              (str(peak),excursion_state["mfe_r"],excursion_state["mae_r"],excursion_json,p["position_id"]))
                        if updated.rowcount!=1:
                            db.execute("ROLLBACK")
                            continue
                        db.execute("COMMIT")
                    except Exception:
                        db.execute("ROLLBACK")
                        raise
            if update_stop:
                actions.append({"position_id":p["position_id"],"action":"STOP_RAISED","stop_loss":str(candidate),"peak_r":str(peak)})
            elif peak>previous_peak:
                actions.append({"position_id":p["position_id"],"action":"PEAK_UPDATED","peak_r":str(peak)})
        except Exception as exc:
            actions.append({
                "position_id": p.get("position_id"),
                "action": "POSITION_MANAGEMENT_ERROR",
                "reason": type(exc).__name__,
                "detail": str(exc)[:160],
            })
            continue
    return actions
