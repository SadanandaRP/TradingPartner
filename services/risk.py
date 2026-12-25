"""Phase-1 paper risk checks with IST day boundaries and conservative cost-inclusive risk."""
from decimal import Decimal,InvalidOperation
from datetime import datetime,timezone,timedelta
import json
from zoneinfo import ZoneInfo
import sqlite3
from core.database import connect
from core.journal import append_event_in_transaction
from core.time_utils import require_aware,parse_utc_datetime
from services.paper_performance import paper_performance, is_test_or_demo_trade
from services.paper_risk_config import (RISK_PER_TRADE_PCT, DAILY_LOSS_LIMIT_PCT, WEEKLY_LOSS_WARNING_PCT, WEEKLY_LOSS_LIMIT_PCT, MAX_PEAK_DRAWDOWN_PCT, GLOBAL_ACTIVE_STOP_RISK_PCT, MAX_OPEN_POSITIONS, MAX_DAILY_LOSSES, MINIMUM_REWARD_RISK, MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT, get_starting_capital)
from recovery.kill_switch import entries_blocked
from services.trading_costs import calculate_equity_intraday_charges
from services.candidate_economics import round_trip_net_reward_risk, stop_risk_rupees

IST=ZoneInfo("Asia/Kolkata")

def update_peak_equity_drawdown_state(db, *, current_equity, starting_equity, now=None):
    """Persist the paper account high-water mark and calculate peak drawdown.

    Callers must hold their SQLite write transaction. The threshold is a
    recoverable entry circuit breaker: entries pause at the configured peak
    drawdown and resume only after equity recovers below that drawdown.
    """
    current=_decimal(current_equity,"paper_current_equity")
    starting=_decimal(starting_equity,"paper_starting_equity")
    if current<=0 or starting<=0:
        raise ValueError("PAPER_DRAWDOWN_EQUITY_INVALID")
    row=db.execute("SELECT value FROM app_state WHERE key='paper_peak_equity_state'").fetchone()
    if row:
        try:
            previous=json.loads(row["value"])
            if not isinstance(previous,dict) or previous.get("schema_version") != 1:
                raise ValueError("unsupported state schema")
            peak=_decimal(previous.get("peak_equity"),"paper_peak_equity")
            if peak<=0:
                raise ValueError("peak must be positive")
        except (InvalidOperation,TypeError,ValueError,json.JSONDecodeError) as exc:
            raise ValueError("PAPER_PEAK_EQUITY_STATE_INVALID") from exc
        was_active=previous.get("threshold_active") is True
    else:
        peak=max(starting,current)
        was_active=False
    peak=max(peak,current)
    drawdown=max(Decimal("0"),(peak-current)/peak*Decimal("100"))
    active=drawdown>=MAX_PEAK_DRAWDOWN_PCT
    timestamp=(now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    if active and not was_active:
        append_event_in_transaction(db,"PAPER_PEAK_DRAWDOWN_LIMIT_REACHED",{
            "peak_equity":str(peak),"current_equity":str(current),
            "drawdown_pct":str(drawdown),"limit_pct":str(MAX_PEAK_DRAWDOWN_PCT)})
    elif was_active and not active:
        append_event_in_transaction(db,"PAPER_PEAK_DRAWDOWN_RECOVERED",{
            "peak_equity":str(peak),"current_equity":str(current),
            "drawdown_pct":str(drawdown),"limit_pct":str(MAX_PEAK_DRAWDOWN_PCT)})
    state={
        "schema_version":1,"peak_equity":str(peak),"current_equity":str(current),
        "drawdown_pct":str(drawdown),"limit_pct":str(MAX_PEAK_DRAWDOWN_PCT),
        "threshold_active":active,"updated_at":timestamp,
    }
    db.execute(
        "INSERT INTO app_state(key,value) VALUES('paper_peak_equity_state',?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (json.dumps(state,sort_keys=True),))
    return state


def refresh_peak_equity_drawdown_state():
    """Sample the complete paper account mark for the guardian's 5-second loop."""
    from services.market_data import canonical_symbol
    from services.quote_snapshot_store import read_quotes
    from services.paper_broker import _fresh_open_position_unrealized_pnl
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            capital_row=db.execute(
                "SELECT value FROM app_state WHERE key='paper_account_starting_capital'"
            ).fetchone()
            starting=(Decimal(str(capital_row["value"])) if capital_row
                      else get_starting_capital())
            if starting is None or not starting.is_finite() or starting<=0:
                raise ValueError("PAPER_STARTING_CAPITAL_NOT_CONFIGURED")
            realised_rows=db.execute(
                "SELECT net_pnl FROM positions WHERE status='CLOSED' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchall()
            realised=sum((Decimal(str(row["net_pnl"] or "0")) for row in realised_rows),Decimal("0"))
            open_rows=db.execute(
                "SELECT symbol FROM positions WHERE status='OPEN' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchall()
            symbols=list(dict.fromkeys(canonical_symbol(row["symbol"]) for row in open_rows))
            quotes=read_quotes(symbols,max_age_seconds=15) if symbols else {}
            unrealized=_fresh_open_position_unrealized_pnl(db,quote_rows=quotes)
            current_equity=starting+realised+unrealized
            state=update_peak_equity_drawdown_state(
                db,current_equity=current_equity,starting_equity=starting,
            )
            db.execute("COMMIT")
            return state
        except Exception:
            db.execute("ROLLBACK")
            raise


def _decimal(value,name):
    try:result=Decimal(str(value))
    except (InvalidOperation,TypeError,ValueError) as exc:raise ValueError(f"{name} must be numeric") from exc
    if not result.is_finite():raise ValueError(f"{name} must be finite")
    return result

def consecutive_paper_loss_count(db):
    """Count the current account-wide losing streak, newest closed trade first.

    Test/demo instruments are audit-only and do not change the live paper streak.
    A breakeven or winning close ends the streak.
    """
    rows=db.execute(
        "SELECT net_pnl FROM positions WHERE status='CLOSED' AND closed_at IS NOT NULL "
        "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
        "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%' "
        "ORDER BY closed_at DESC, rowid DESC"
    ).fetchall()
    streak=0
    for row in rows:
        try:
            pnl=_decimal(row["net_pnl"] or "0","net_pnl")
        except (TypeError,ValueError):
            raise ValueError("CONSECUTIVE_LOSS_HISTORY_INVALID")
        if pnl>=0:
            break
        streak+=1
    return streak



def _persist_weekly_risk_state(current, starting_equity_candidate, weekly_net_pnl):
    """Persist a weekly baseline and latch the 8% halt until the next ISO week."""
    iso=current.date().isocalendar()
    week_key=f"{iso.year}-W{iso.week:02d}"
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            row=db.execute("SELECT value FROM app_state WHERE key='paper_weekly_risk_state'").fetchone()
            previous={}
            if row:
                try:
                    previous=json.loads(row["value"])
                    if not isinstance(previous,dict):
                        raise ValueError("weekly risk state must be an object")
                except (TypeError,ValueError,json.JSONDecodeError) as exc:
                    raise ValueError("WEEKLY_RISK_STATE_INVALID") from exc
            if previous.get("week_key")==week_key:
                starting_equity=_decimal(previous.get("starting_equity"),"weekly_starting_equity")
                halted=bool(previous.get("halted",False))
                warning_triggered=bool(previous.get("warning_triggered",False))
            else:
                starting_equity=_decimal(starting_equity_candidate,"weekly_starting_equity")
                halted=False
                warning_triggered=False
            if starting_equity<=0:
                raise ValueError("WEEKLY_STARTING_EQUITY_INVALID")
            loss_pct=max(Decimal("0"),-weekly_net_pnl)/starting_equity*Decimal("100")
            warning=loss_pct>=WEEKLY_LOSS_WARNING_PCT
            if warning and not warning_triggered:
                append_event_in_transaction(db,"PAPER_WEEKLY_LOSS_WARNING",{
                    "week_key":week_key,"loss_pct":str(loss_pct),
                    "warning_limit_pct":str(WEEKLY_LOSS_WARNING_PCT),
                    "weekly_net_pnl":str(weekly_net_pnl)})
                warning_triggered=True
            if loss_pct>=WEEKLY_LOSS_LIMIT_PCT and not halted:
                append_event_in_transaction(db,"PAPER_WEEKLY_LOSS_HALT",{
                    "week_key":week_key,"loss_pct":str(loss_pct),
                    "halt_limit_pct":str(WEEKLY_LOSS_LIMIT_PCT),
                    "weekly_net_pnl":str(weekly_net_pnl),
                    "starting_equity":str(starting_equity)})
                halted=True
            state={
                "week_key":week_key,
                "starting_equity":str(starting_equity),
                "weekly_net_pnl":str(weekly_net_pnl),
                "loss_pct":str(loss_pct),
                "warning_triggered":warning_triggered,
                "warning":warning,
                "halted":halted,
                "updated_at":current.isoformat(),
            }
            db.execute(
                "INSERT INTO app_state(key,value) VALUES('paper_weekly_risk_state',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (json.dumps(state,sort_keys=True),))
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return {
        "weekly_key":week_key,
        "weekly_starting_equity":starting_equity,
        "weekly_net_pnl":weekly_net_pnl,
        "weekly_loss_pct":loss_pct,
        "weekly_warning":warning,
        "weekly_halted":halted,
        "weekly_available":True,
    }


def _is_test_or_demo_symbol(symbol):
    value = str(symbol or "").strip().upper()
    return value.startswith(("TEST-", "TEST_", "DEMO-", "DEMO_"))


def daily_paper_stats(now=None):
    current=(datetime.now(timezone.utc) if now is None else require_aware(now,field="now")).astimezone(IST)
    try:
        with connect() as db:
            closed_rows=db.execute("SELECT symbol,net_pnl,closed_at FROM positions WHERE status='CLOSED' AND closed_at IS NOT NULL ORDER BY closed_at").fetchall()
            open_rows=db.execute("SELECT symbol,side,quantity,entry_price,opened_at FROM positions WHERE status='OPEN'").fetchall()
            consecutive_losses=consecutive_paper_loss_count(db)
    except sqlite3.OperationalError:
        return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),
                "unrealized_net_pnl":Decimal("0"),"journal_available":False,"consecutive_losses":None,
                "weekly_available":False,"weekly_halted":None,"weekly_warning":False}
    selected=[]
    for row in closed_rows:
        if _is_test_or_demo_symbol(row["symbol"]):
            continue
        try:
            closed=parse_utc_datetime(row["closed_at"])
            if closed.astimezone(IST).date()==current.date():
                selected.append(_decimal(row["net_pnl"] or "0","net_pnl"))
        except (TypeError,ValueError):
            return {"closed_trades":0,"losing_trades":0,"realized_net_pnl":Decimal("0"),
                    "unrealized_net_pnl":Decimal("0"),"journal_available":False,
                    "weekly_available":False,"weekly_halted":None,"weekly_warning":False}
    unrealized=Decimal("0")
    session_unrealized=Decimal("0")
    try:
        from services.quote_snapshot_store import read_quotes
        from services.market_data import canonical_symbol,validate_quote
        open_symbols = [
            canonical_symbol(position["symbol"])
            for position in open_rows
            if not _is_test_or_demo_symbol(position["symbol"])
        ]
        quote_rows = read_quotes(open_symbols)
        for position in open_rows:
            if _is_test_or_demo_symbol(position["symbol"]):
                continue
            # Include every real open position's executable mark in the daily gate.
            # A carried position is abnormal, but excluding it could permit new
            # risk while the existing book is already deeply underwater.
            symbol=canonical_symbol(position["symbol"])
            quote=quote_rows.get(symbol)
            if not quote:
                raise ValueError("OPEN_POSITION_MARK_UNAVAILABLE")
            check=validate_quote(bid=quote.get("bid"),ask=quote.get("ask"),
                ltp=quote.get("ltp"),volume=quote.get("volume"),
                timestamp=quote.get("last_trade_timestamp"),
                received_at=quote.get("received_at"),max_age_seconds=15)
            if not check.get("quote_valid"):
                raise ValueError("OPEN_POSITION_MARK_STALE_OR_INVALID")
            entry=_decimal(position["entry_price"],"open_entry")
            mark=_decimal(quote["bid"] if position["side"]=="LONG" else quote["ask"],"open_mark")
            quantity=int(position["quantity"])
            gross=(mark-entry)*quantity*(1 if position["side"]=="LONG" else -1)
            charges=Decimal(calculate_equity_intraday_charges(
                entry_price=entry,exit_price=mark,quantity=quantity,side=position["side"]
            )["total_charges"])
            position_net=gross-charges
            unrealized+=position_net
            opened=parse_utc_datetime(position["opened_at"])
            if opened.astimezone(IST).date()==current.date():
                session_unrealized+=position_net
    except (ImportError,KeyError,TypeError,ValueError,ArithmeticError,OverflowError):
        return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
                "realized_net_pnl":sum(selected,Decimal("0")),
                "unrealized_net_pnl":Decimal("0"),"journal_available":False,
                "mark_available":False,"session_date":current.date().isoformat(),
                "weekly_available":False,"weekly_halted":None,"weekly_warning":False}
    weekly_realized=Decimal("0")
    monday=current.date()-timedelta(days=current.weekday())
    for row in closed_rows:
        if _is_test_or_demo_symbol(row["symbol"]):
            continue
        try:
            closed=parse_utc_datetime(row["closed_at"])
            if closed.astimezone(IST).date()>=monday:
                weekly_realized+=_decimal(row["net_pnl"] or "0","weekly_net_pnl")
        except (TypeError,ValueError):
            return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
                "realized_net_pnl":sum(selected,Decimal("0")),"unrealized_net_pnl":unrealized,
                "journal_available":False,"weekly_available":False,"weekly_halted":None,
                "weekly_warning":False}
    try:
        account=paper_performance()
        if not account.get("capital_configured") or account.get("balance") is None:
            raise ValueError("PAPER_CAPITAL_NOT_CONFIGURED")
        account_balance=_decimal(account["balance"],"paper_account_balance")
        weekly_net_pnl=weekly_realized+unrealized
        with connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                drawdown_state=update_peak_equity_drawdown_state(
                    db,current_equity=account_balance+unrealized,
                    starting_equity=account.get("starting_capital") or account_balance,
                    now=current,
                )
                db.execute("COMMIT")
            except Exception:
                db.execute("ROLLBACK")
                raise
        weekly_state=_persist_weekly_risk_state(current,account_balance-weekly_realized,weekly_net_pnl)
    except (sqlite3.OperationalError,TypeError,ValueError,ArithmeticError):
        return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
            "realized_net_pnl":sum(selected,Decimal("0")),"unrealized_net_pnl":unrealized,
            "consecutive_losses":consecutive_losses,"mark_available":True,"journal_available":False,
            "session_date":current.date().isoformat(),"weekly_available":False,
            "weekly_halted":None,"weekly_warning":False}
    return {"closed_trades":len(selected),"losing_trades":sum(1 for x in selected if x<0),
      "realized_net_pnl":sum(selected,Decimal("0")),"unrealized_net_pnl":unrealized,
      "session_unrealized_net_pnl":session_unrealized,
      "session_net_pnl":sum(selected,Decimal("0"))+session_unrealized,
      "consecutive_losses":consecutive_losses,"mark_available":True,"journal_available":True,
      "session_date":current.date().isoformat(),
      "peak_equity":drawdown_state["peak_equity"],
      "peak_drawdown_pct":drawdown_state["drawdown_pct"],
      "peak_drawdown_limit_pct":drawdown_state["limit_pct"],
      "peak_drawdown_active":drawdown_state["threshold_active"],
      **weekly_state}

def active_position_stop_risk(positions, *, include_details=False, quote_rows=None):
    """Estimate open stop risk using the wider of entry and current socket spreads.

    Breakeven/profit-locked stops retain the existing 0.35R residual reserve.
    Every active position needs a fresh socket quote so a spread widening since
    entry cannot silently understate the account's current stop-risk exposure.
    """
    total=Decimal("0");issues=[];legacy_proxy_symbols=[]
    active=[p for p in positions if p.get("status")=="OPEN" and not is_test_or_demo_trade(p)]
    current_spreads={}
    from services.market_data import canonical_symbol,validate_quote
    if active:
        try:
            from services.quote_snapshot_store import read_quotes
            canonical_symbols=list(dict.fromkeys(
                canonical_symbol(p.get("symbol") or "") for p in active
            ))
            current_quotes=(quote_rows if quote_rows is not None
                            else read_quotes(canonical_symbols,max_age_seconds=15))
            for symbol in canonical_symbols:
                quote=current_quotes.get(symbol)
                if not quote or quote.get("source")!="FYERS_DATA_SOCKET":
                    continue
                check=validate_quote(
                    bid=quote.get("bid"),ask=quote.get("ask"),ltp=quote.get("ltp"),
                    volume=quote.get("volume"),timestamp=quote.get("last_trade_timestamp"),
                    received_at=quote.get("received_at"),max_age_seconds=15,
                )
                if not check.get("quote_valid"):
                    continue
                bid=_decimal(quote["bid"],"active_position_bid")
                ask=_decimal(quote["ask"],"active_position_ask")
                midpoint=(bid+ask)/Decimal("2")
                if midpoint>0 and ask>=bid:
                    current_spreads[symbol]=(ask-bid)/midpoint*Decimal("100")
        except (ImportError,KeyError,TypeError,ValueError,ArithmeticError):
            current_spreads={}

    for p in active:
        try:
            entry=_decimal(p["entry_price"],"open_entry")
            stop=_decimal(p["stop_loss"],"open_stop")
            initial=_decimal(p.get("initial_stop_loss") or p["stop_loss"],"initial_stop")
            qty=_decimal(p["quantity"],"open_quantity")
            side=str(p["side"]).upper()
            if side not in {"LONG","SHORT"} or min(entry,stop,initial,qty)<=0:
                raise ValueError("invalid open position risk fields")
            if qty != qty.to_integral_value():
                raise ValueError("open position quantity must be an integer")
            tick_size=p.get("tick_size")
            if tick_size is None:
                raise ValueError("open position instrument tick size unavailable")
            initial_r=abs(entry-initial)
            if initial_r<=0:
                raise ValueError("initial stop distance unavailable")
            residual=max(Decimal("0"),entry-stop) if side=="LONG" else max(Decimal("0"),stop-entry)
            effective_stop=(entry-residual if side=="LONG" else entry+residual)
            if residual<=0:
                reserve=initial_r*Decimal(".35")
                effective_stop=(entry-reserve if side=="LONG" else entry+reserve)
            symbol=canonical_symbol(p.get("symbol") or "")
            current_spread=current_spreads.get(symbol)
            if current_spread is None:
                raise ValueError("fresh current socket spread unavailable")
            stored_spread=p.get("entry_spread_pct")
            if stored_spread is None:
                spread=current_spread
                legacy_proxy_symbols.append(str(p.get("symbol") or "UNKNOWN"))
            else:
                # Keep the wider assumption: the stop model must not become
                # cheaper merely because today's spread temporarily narrowed.
                spread=max(_decimal(stored_spread,"entry_spread_pct"),current_spread)
            economics=stop_risk_rupees(
                entry_price=entry,stop_price=effective_stop,quantity=int(qty),side=side,
                spread_pct=spread,slippage_multiplier=p.get("stop_slippage_multiplier"),
                tick_size=tick_size,
            )
            total+=Decimal(str(economics["risk_rupees"]))
        except (KeyError,TypeError,ValueError,ArithmeticError):
            issues.append(str(p.get("symbol","UNKNOWN")))
    if include_details:
        return total,issues,list(dict.fromkeys(legacy_proxy_symbols))
    return total,issues

def assess_new_entry(qty,entry,stop,positions,equity=None,target_price=None,now=None,side=None,
                     symbol=None,sector=None,liquidity_positions=None,observed_spread_bps=None,
                     correlation_matrix=None,max_open_positions=None,
                     daily_stats_override=None,tick_size=None,atr14=None):
    capital_missing = False
    if equity is not None:
        eq = _decimal(equity, "equity")
    else:
        try:
            balance = paper_performance().get("balance")
            if balance is None:
                eq = Decimal("0")
                capital_missing = True
            else:
                eq = _decimal(balance, "equity")
        except (sqlite3.OperationalError, TypeError, ValueError):
            eq = Decimal("0")
            capital_missing = True
    e,sl,q=_decimal(entry,"entry"),_decimal(stop,"stop"),_decimal(qty,"quantity")
    reasons=[]
    real_positions=[p for p in positions if p.get("status")=="OPEN" and not is_test_or_demo_trade(p)]
    if capital_missing:
        reasons.append("PAPER_CAPITAL_NOT_CONFIGURED")
    if eq<=0 or e<=0 or sl<=0 or q<=0:reasons.append("INVALID_EQUITY_OR_ORDER")
    if (max_open_positions is not None
            and (not isinstance(max_open_positions, int)
                 or isinstance(max_open_positions, bool)
                 or max_open_positions != MAX_OPEN_POSITIONS)):
        raise ValueError("max_open_positions must match the configured paper position limit")
    if len(real_positions)>=MAX_OPEN_POSITIONS:reasons.append("MAX_SLOTS")
    concentration=None
    if symbol and side in {"LONG","SHORT"} and eq>0 and q>0 and e>0:
        from risk.concentration_guard import assess_concentration
        from services.market_data import SECTOR_MAP
        book=[]
        for position in real_positions:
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
        if atr14 is None:
            reasons.append("ATR14_UNAVAILABLE_FOR_STOP_DISTANCE_VALIDATION")
        else:
            try:
                atr_value=_decimal(atr14,"atr14")
                minimum_distance=max(atr_value,e*MINIMUM_STOP_DISTANCE_PCT/Decimal("100"))
                maximum_distance=e*MAX_STOP_DISTANCE_PCT/Decimal("100")
                stop_distance=abs(e-sl)
                if atr_value<=0 or minimum_distance>maximum_distance:
                    reasons.append("STOP_DISTANCE_LIMITS_UNAVAILABLE_OR_INCONSISTENT")
                elif stop_distance<minimum_distance:
                    reasons.append("STOP_DISTANCE_BELOW_ATR_OR_0_45_PERCENT_FLOOR")
                elif stop_distance>maximum_distance:
                    reasons.append("STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
            except (TypeError,ValueError,ArithmeticError):
                reasons.append("ATR14_UNAVAILABLE_FOR_STOP_DISTANCE_VALIDATION")
        if liquidity_positions is None or observed_spread_bps is None:
            liquidity={"status":"INSUFFICIENT_DATA","entries_allowed":False,
                "reason":"PORTFOLIO_LIQUIDITY_OBSERVATIONS_MISSING"}
            reasons.append("PORTFOLIO_LIQUIDITY_DATA_UNAVAILABLE")
        else:
            from risk.portfolio_liquidity import portfolio_liquidity_check
            liquidity=portfolio_liquidity_check(liquidity_positions,observed_spread_bps=str(observed_spread_bps))
            if not liquidity.get("entries_allowed"):
                reasons.append("PORTFOLIO_LIQUIDITY_STRESS_FAILED")
    # Keep this preliminary diagnostic on the same adverse stop-fill model
    # as sizing and the broker's serialized final risk check: observed half-
    # spread, configured extra stop slippage, adverse tick rounding and charges.
    risk_economics=None
    try:
        spread_pct=(_decimal(observed_spread_bps,"observed_spread_bps")/Decimal("100")
                    if observed_spread_bps is not None else Decimal("0"))
        if q != q.to_integral_value():
            raise ValueError("quantity must be an integer")
        risk_economics=stop_risk_rupees(
            entry_price=e,stop_price=sl,quantity=int(q),side=side or "LONG",
            spread_pct=spread_pct,tick_size=tick_size,
        )
        risk=Decimal(str(risk_economics["risk_rupees"]))
        estimated_exit_costs=Decimal(str(risk_economics["stop_exit_charges_rupees"]))
    except (KeyError,TypeError,ValueError,ArithmeticError,OverflowError):
        # This path is already ineligible. Infinity makes the risk diagnostic
        # explicitly fail closed rather than publishing a deceptively small risk.
        risk=Decimal("Infinity")
        estimated_exit_costs=Decimal("0")
        reasons.append("STOP_RISK_ECONOMICS_UNAVAILABLE")
    risk_pct=(risk/eq*100) if eq>0 else Decimal("999")
    active_risk,active_risk_issues=active_position_stop_risk(real_positions)
    total_active_risk=active_risk+risk
    global_active_risk_cap=eq*GLOBAL_ACTIVE_STOP_RISK_PCT/100
    if active_risk_issues:reasons.append("OPEN_POSITION_RISK_DATA_MISSING")
    if total_active_risk>global_active_risk_cap:reasons.append("GLOBAL_ACTIVE_STOP_RISK_LIMIT")
    if risk_pct>RISK_PER_TRADE_PCT:reasons.append("PHASE_1_RISK_PER_TRADE")
    # Symbol-specific stop distance is constrained above by the ATR/0.45% floor and
    # configured 1.50% maximum; position sizing and cost-inclusive risk checks apply separately.
    rr=Decimal("0")
    if side is not None and side not in {"LONG","SHORT"}:reasons.append("INVALID_SIDE")
    if target_price is None:reasons.append("TARGET_REQUIRED")
    else:
        target=_decimal(target_price,"target_price")
        direction_valid=(side is None or (side=="LONG" and sl<e<target) or
                        (side=="SHORT" and target<e<sl))
        if not direction_valid:reasons.append("INVALID_STOP_OR_TARGET_DIRECTION")
        reward=abs(target-e)
        gross_rr=reward/abs(e-sl) if e!=sl else Decimal("0")
        try:
            net_economics=round_trip_net_reward_risk(
                entry_price=e,stop_price=sl,target_price=target,quantity=int(q),side=side or "LONG",
                spread_pct=(Decimal(str(observed_spread_bps))/Decimal(100)) if observed_spread_bps is not None else "0",
                entry_price_is_executable=observed_spread_bps is not None,tick_size=tick_size)
            rr=Decimal(net_economics["net_reward_risk"])
        except (ValueError,ArithmeticError):
            net_economics=None
            rr=Decimal("0")
        if rr<MINIMUM_REWARD_RISK:reasons.append("MINIMUM_2R_NET_REWARD_AFTER_CHARGES")
    daily=daily_stats_override if daily_stats_override is not None else daily_paper_stats(now)
    required_daily_fields={"journal_available","realized_net_pnl","unrealized_net_pnl","losing_trades","consecutive_losses","weekly_available","weekly_halted","weekly_loss_pct","peak_drawdown_active"}
    if not isinstance(daily,dict) or not required_daily_fields.issubset(daily):
        daily={"journal_available":False,"realized_net_pnl":Decimal("0"),
               "unrealized_net_pnl":Decimal("0"),"losing_trades":0,"consecutive_losses":None,
               "weekly_available":False,"weekly_halted":None,"weekly_warning":False,
               "weekly_loss_pct":Decimal("0")}
    if not daily.get("journal_available",False):reasons.append("DATABASE_UNAVAILABLE")
    if daily.get("peak_drawdown_active") is None:
        reasons.append("PAPER_PEAK_DRAWDOWN_STATE_UNAVAILABLE")
    if not daily.get("weekly_available",False):reasons.append("WEEKLY_RISK_HISTORY_UNAVAILABLE")
    elif (daily.get("weekly_halted")
          or _decimal(daily["weekly_loss_pct"],"weekly_loss_pct")>=WEEKLY_LOSS_LIMIT_PCT):
        reasons.append("WEEKLY_LOSS_LIMIT")
    day_start_equity=max(Decimal("0"),eq-daily["realized_net_pnl"])
    daily_cap=day_start_equity*DAILY_LOSS_LIMIT_PCT/100
    if daily['losing_trades']>=MAX_DAILY_LOSSES:reasons.append("THREE_LOSSES_DAILY_HALT")
    if daily["consecutive_losses"] is None:
        reasons.append("CONSECUTIVE_LOSS_HISTORY_UNAVAILABLE")
    else:
        from services.portfolio_risk_engine import consecutive_loss_multiplier
        streak_policy=consecutive_loss_multiplier(daily["consecutive_losses"],"0")
        if streak_policy["halt"]:
            reasons.append("THREE_CONSECUTIVE_LOSSES")
    if (daily["realized_net_pnl"]+daily["unrealized_net_pnl"])<=-daily_cap:
        reasons.append("DAILY_LOSS_LIMIT")
    if daily.get("peak_drawdown_active") is True:
        reasons.append("PAPER_PEAK_DRAWDOWN_LIMIT")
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
      "existing_active_stop_risk_rupees":str(active_risk),
      "proposed_plus_existing_stop_risk_rupees":str(total_active_risk),
      "global_active_stop_risk_limit_rupees":str(global_active_risk_cap),
      "active_risk_data_issues":active_risk_issues,
      "reward_risk":str(rr),"gross_reward_risk":str(gross_rr) if target_price is not None else "0","net_cost_economics":net_economics if target_price is not None else None,"concentration":concentration,"portfolio_liquidity":liquidity,"phase":"PHASE_1_VALIDATION","reasons":list(dict.fromkeys(reasons)),
      "note":"Paper balance is configured starting capital plus realized net P&L; executable-side open-position marks and estimated costs are included separately in daily and peak-drawdown controls. FYERS cash is not used."}
