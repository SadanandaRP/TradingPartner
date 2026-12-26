"""Deterministic OHLC replay of supplied point-in-time signals (5-minute candle timestamps)."""
from collections import defaultdict
from decimal import Decimal,ROUND_FLOOR,ROUND_CEILING
from datetime import datetime,timezone,timedelta
from zoneinfo import ZoneInfo
from core.time_utils import normalize_epoch_seconds
from services.strategy_engine import dec,target_stop_r
from services.paper_risk_config import (
    get_starting_capital, RISK_PER_TRADE_PCT, MAX_OPEN_POSITIONS,
    MAX_DAILY_LOSSES, DAILY_LOSS_LIMIT_PCT, GLOBAL_ACTIVE_STOP_RISK_PCT,
    MIS_MAX_LEVERAGE, CASH_UTILIZATION_CAP, MAX_PARTICIPATION_PCT,
    MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT, MINIMUM_REWARD_RISK,
    WEEKLY_LOSS_WARNING_PCT, WEEKLY_LOSS_LIMIT_PCT, MAX_PEAK_DRAWDOWN_PCT,
)
from services.historical_replay_policy import (
    ENTRY_WINDOWS, EOD_CUTOFF, MAX_HISTORICAL_RISK_FRACTION,
    MAX_HISTORICAL_DAILY_LOSS_FRACTION, RESIDUAL_STOP_RISK_FALLBACK_R,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES,
    TRAILING_STOP_MINIMUM_IMPROVEMENT_R, TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS,
    MAX_CONSECUTIVE_LOSSES,
)
from services.trading_costs import calculate_equity_intraday_charges
from services.trade_excursion_analytics import bucket_for_r, finalize_excursion_metrics

IST=ZoneInfo("Asia/Kolkata")

def _round_trip_cost(entry, exit_price, qty, side, fixed=Decimal("0"), slippage=Decimal("0")):
    charge = calculate_equity_intraday_charges(entry_price=entry, exit_price=exit_price, quantity=int(qty), side=side)
    return Decimal(charge["total_charges"]) + fixed + slippage * Decimal(qty), charge

def _round_historical_protective_stop(price, tick_size, side):
    """Round a historical trailing stop in the same adverse direction as live."""
    value = dec(price)
    if tick_size is None:
        return value
    tick = dec(tick_size)
    if tick <= 0 or side not in {"LONG", "SHORT"}:
        raise ValueError("invalid historical protective-stop tick or side")
    rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    return (value / tick).to_integral_value(rounding=rounding) * tick


def simulate_trades(candles_by_symbol,signals,*,starting_equity=None,
                    risk_pct=str(RISK_PER_TRADE_PCT), max_slots=None,
                    max_daily_losses=None,
                    daily_loss_limit_pct=str(DAILY_LOSS_LIMIT_PCT),fixed_cost="0",
                    slippage_per_share="0", entry_windows=None,
                    leverage_factor=str(MIS_MAX_LEVERAGE),
                    cash_utilization_cap=str(CASH_UTILIZATION_CAP),
                    max_participation_pct=str(MAX_PARTICIPATION_PCT),
                    target_mode="TRAILING_STOP_EOD"):
    if starting_equity is None:
        configured_capital = get_starting_capital()
        if configured_capital is None:
            raise RuntimeError("Paper capital is not configured. Set PAPER_STARTING_CAPITAL before running a replay.")
        starting_equity = str(configured_capital)
    # Resolve policy-controlled limits at call time. Function defaults are otherwise
    # bound at import time and can become stale if paper_risk_config is reloaded.
    from services import paper_risk_config as current_paper_policy
    if max_slots is None:
        max_slots = current_paper_policy.MAX_OPEN_POSITIONS
    if max_daily_losses is None:
        max_daily_losses = current_paper_policy.MAX_DAILY_LOSSES
    current_max_open_positions = current_paper_policy.MAX_OPEN_POSITIONS
    current_max_daily_losses = current_paper_policy.MAX_DAILY_LOSSES

    equity=dec(starting_equity);risk_fraction=dec(risk_pct)/100
    fixed=dec(fixed_cost);slippage=dec(slippage_per_share)
    daily_loss_fraction=dec(daily_loss_limit_pct)/100
    leverage=dec(leverage_factor);cash_cap=dec(cash_utilization_cap)
    participation_cap=dec(max_participation_pct)
    active_entry_windows = None if entry_windows is None else tuple(entry_windows)
    if active_entry_windows is not None and (
            not active_entry_windows or any(start >= end for start, end in active_entry_windows)):
        raise ValueError("entry_windows must contain valid (start, end) time pairs")
    if (not fixed.is_finite() or fixed < 0
            or not slippage.is_finite() or slippage < 0):
        raise ValueError("fixed_cost and slippage_per_share must be finite and non-negative")
    if (not daily_loss_fraction.is_finite()
            or not Decimal(0)<daily_loss_fraction<=MAX_HISTORICAL_DAILY_LOSS_FRACTION):
        raise ValueError("daily_loss_limit_pct must be >0 and <=10%")
    if (not equity.is_finite() or equity<=0 or not risk_fraction.is_finite()
            or not Decimal(0)<risk_fraction<=MAX_HISTORICAL_RISK_FRACTION):
        raise ValueError("equity must be positive and risk_pct must be >0 and <=5%")
    if target_mode not in {"TRAILING_STOP_EOD", "FIXED_TARGET"}:
        raise ValueError("target_mode must be TRAILING_STOP_EOD or FIXED_TARGET")
    if (not leverage.is_finite() or not Decimal(1)<=leverage<=MIS_MAX_LEVERAGE
            or not cash_cap.is_finite() or not Decimal(0)<cash_cap<=Decimal(1)
            or not participation_cap.is_finite()
            or not Decimal(0)<participation_cap<=MAX_PARTICIPATION_PCT):
        raise ValueError("invalid MIS leverage, margin utilization, or participation limit")
    if (isinstance(max_slots,bool) or not isinstance(max_slots,int)
            or not 1<=max_slots<=current_max_open_positions
            or isinstance(max_daily_losses,bool) or not isinstance(max_daily_losses,int)
            or not 1<=max_daily_losses<=current_max_daily_losses):
        raise ValueError("slot and daily-loss limits must not exceed the configured paper policy")
    from services.exchange_calendar import load_nse_holidays, nse_session_schedule
    exchange_calendar = load_nse_holidays()
    calendar_holidays = exchange_calendar.get("holidays") or set()
    special_sessions = exchange_calendar.get("special_sessions") or {}
    indexes={}
    session_schedules={}
    timeline_set=set()
    rejected_signals=[]
    for symbol,rows in candles_by_symbol.items():
        indexed={}
        for candle in rows:
            try:ts=normalize_epoch_seconds(candle["timestamp"])
            except (KeyError,TypeError,ValueError) as exc:raise ValueError(f"Invalid candle timestamp for {symbol}") from exc
            if ts in indexed:raise ValueError(f"Duplicate candle timestamp for {symbol}")
            local=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST)
            schedule = nse_session_schedule(local.date(), calendar_holidays, special_sessions)
            clock = local.time().replace(tzinfo=None)
            if (ts % FIVE_MINUTE_INTERVAL_SECONDS or schedule is None
                    or not (schedule["open_time"] <= clock < schedule["close_time"])
                    or (clock.hour * 60 + clock.minute
                        - (schedule["open_time"].hour * 60 + schedule["open_time"].minute)) % 5):
                raise ValueError(f"Out-of-session or misaligned 5-minute candle for {symbol}: {ts}")
            session_schedules[local.date().isoformat()] = schedule
            o,h,l,cl=[dec(candle[k]) for k in ("open","high","low","close")]
            if min(o,h,l,cl)<=0 or h<max(o,cl) or l>min(o,cl) or h<l:
                raise ValueError(f"Invalid OHLC values for {symbol} at {ts}")
            indexed[ts]=candle;timeline_set.add(ts)
        if list(indexed)!=sorted(indexed):
            raise ValueError(f"Candles must be chronological for {symbol}")
        indexes[symbol]=indexed
    rejection_counts=defaultdict(int)

    def reject(signal, reason, **details):
        row={"symbol":signal.get("symbol"),
             "signal_timestamp":signal.get("_signal_timestamp", signal.get("timestamp")),
             "reason":reason}
        row.update(details)
        rejected_signals.append(row)
        rejection_counts[reason]+=1

    by_time=defaultdict(list)
    for signal in signals:
        if signal.get("status")!="SIGNAL":continue
        symbol=signal.get("symbol")
        try:signal_ts=normalize_epoch_seconds(signal["timestamp"])
        except (KeyError,TypeError,ValueError) as exc:raise ValueError("Signal timestamp must be a valid epoch seconds or milliseconds value") from exc
        if symbol not in indexes or signal_ts not in indexes[symbol]:
            reject(signal,"SIGNAL_TRIGGER_CANDLE_NOT_IN_DATA")
            continue
        execution_ts=signal_ts+FIVE_MINUTE_INTERVAL_SECONDS
        if execution_ts not in indexes[symbol]:
            reject(signal,"NO_NEXT_COMPLETED_5M_BAR_FOR_EXECUTION")
            continue
        by_time[execution_ts].append({**signal,"_signal_timestamp":signal_ts})
    timeline=sorted(timeline_set)
    open_trades=[];closed=[];unresolved_overnight=[]
    entered_signals=0
    daily_losses=defaultdict(int);daily_net=defaultdict(lambda:Decimal(0))
    daily_start_equity={};traded_symbols=defaultdict(set);equity_curve=[]
    last_close_by_symbol = {}
    weekly_start_equity = {}
    weekly_halted = set()
    weekly_warning_weeks = set()
    peak_equity = dec(starting_equity)
    max_peak_drawdown_observed = Decimal(0)
    peak_drawdown_halt_timestamps = []
    peak_drawdown_was_active = False

    def exit_excursion_metrics(position, net_pnl):
        return finalize_excursion_metrics(
            {"mfe_r":position.get("mfe_r","0"),
             "mae_r":position.get("mae_r","0"),
             "time_in_r_buckets":position.get("time_in_r_buckets",{})},
            realised_net_pnl=net_pnl,one_r=position["one_r"],quantity=position["qty"],
        )

    def unrealized_net_pnl(session_date=None):
        total = Decimal(0)
        marked_positions = [(position, last_close_by_symbol.get(position["symbol"]))
                            for position in open_trades]
        marked_positions.extend((position, position.get("mark_price"))
                                for position in unresolved_overnight)
        for position, mark in marked_positions:
            if session_date is not None and position["session_date"] != session_date:
                continue
            if mark is None:
                continue
            entry_price = dec(position["entry"])
            quantity = int(position["qty"])
            side = position["side"]
            gross = (mark - entry_price) * quantity * (1 if side == "LONG" else -1)
            costs, _ = _round_trip_cost(entry_price, mark, quantity, side, fixed, slippage)
            total += gross - costs
        return total


    def update_risk_governance(timestamp, bar_end):
        nonlocal peak_equity, max_peak_drawdown_observed
        nonlocal peak_drawdown_was_active
        iso_week = bar_end.date().isocalendar()
        week_key = f"{iso_week.year}-W{iso_week.week:02d}"
        weekly_start_equity.setdefault(week_key, equity)
        account_unrealized = unrealized_net_pnl()
        account_marked_equity = equity + account_unrealized
        peak_equity = max(peak_equity, account_marked_equity)
        peak_drawdown_pct = (
            max(Decimal(0), (peak_equity-account_marked_equity)/peak_equity*Decimal(100))
            if peak_equity > 0 else Decimal(0)
        )
        max_peak_drawdown_observed = max(max_peak_drawdown_observed, peak_drawdown_pct)
        peak_drawdown_active = peak_drawdown_pct >= MAX_PEAK_DRAWDOWN_PCT
        if peak_drawdown_active and not peak_drawdown_was_active:
            peak_drawdown_halt_timestamps.append(timestamp)
        peak_drawdown_was_active = peak_drawdown_active
        weekly_realized = sum((
            dec(trade.get("net_pnl", 0))
            for trade in closed
            if trade.get("exit_timestamp") is not None
            and datetime.fromtimestamp(int(trade["exit_timestamp"]), timezone.utc).astimezone(IST).date().isocalendar()[:2]
                == (iso_week.year, iso_week.week)
        ), Decimal(0))
        weekly_net = weekly_realized + account_unrealized
        week_start_equity = weekly_start_equity[week_key]
        weekly_loss_pct = (
            max(Decimal(0), -weekly_net)/week_start_equity*Decimal(100)
            if week_start_equity > 0 else Decimal(0)
        )
        if weekly_loss_pct >= WEEKLY_LOSS_WARNING_PCT:
            weekly_warning_weeks.add(week_key)
        if weekly_loss_pct >= WEEKLY_LOSS_LIMIT_PCT:
            weekly_halted.add(week_key)
        consecutive_losses = 0
        for closed_trade in reversed(closed):
            if dec(closed_trade.get("net_pnl", 0)) < 0:
                consecutive_losses += 1
            else:
                break
        return {
            "week_key": week_key,
            "peak_equity": peak_equity,
            "account_marked_equity": account_marked_equity,
            "peak_drawdown_pct": peak_drawdown_pct,
            "peak_drawdown_active": peak_drawdown_active,
            "weekly_loss_pct": weekly_loss_pct,
            "consecutive_losses": consecutive_losses,
            "consecutive_loss_halt": consecutive_losses >= MAX_CONSECUTIVE_LOSSES,
        }

    for ts in timeline:
        bar_end=(datetime.fromtimestamp(ts,timezone.utc)+timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES)).astimezone(IST)
        day=bar_end.date().isoformat()
        daily_start_equity.setdefault(day,equity)
        # Resolve prior-session positions before incorporating any candle from
        # the new session. Otherwise the first next-session close can overwrite
        # the last verified mark from the position's own session.
        for p in list(open_trades):
            if p["session_date"] < day:
                prior_session_mark = last_close_by_symbol.get(p["symbol"])
                unresolved_overnight.append({
                    **p,
                    "mark_price": prior_session_mark,
                    "reason": "NO_VERIFIED_EOD_EXIT_CANDLE",
                    "mark_basis": "LAST_OBSERVED_CLOSE_BEFORE_NEXT_SESSION",
                })
                open_trades.remove(p)
        for symbol, indexed in indexes.items():
            candle_at_time = indexed.get(ts)
            if candle_at_time is not None:
                last_close_by_symbol[symbol] = dec(candle_at_time["close"])
        # Existing exits are evaluated before new signals at the same bar close.
        for p in list(open_trades):
            c=indexes[p["symbol"]].get(ts)
            if not c:continue
            hi,lo=dec(c["high"]),dec(c["low"])
            entry_for_excursion=dec(p["entry"]);risk_for_excursion=dec(p["one_r"])
            favorable_extreme=hi if p["side"]=="LONG" else lo
            adverse_extreme=lo if p["side"]=="LONG" else hi
            favorable_move=(favorable_extreme-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-favorable_extreme)
            adverse_move=(adverse_extreme-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-adverse_extreme)
            favorable_cost=_round_trip_cost(entry_for_excursion,favorable_extreme,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            adverse_cost=_round_trip_cost(entry_for_excursion,adverse_extreme,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            p["mfe_r"]=str(max(dec(p.get("mfe_r","0")),max(Decimal(0),(favorable_move-favorable_cost)/risk_for_excursion)))
            p["mae_r"]=str(min(dec(p.get("mae_r","0")),min(Decimal(0),(adverse_move-adverse_cost)/risk_for_excursion)))
            close_price=dec(c["close"])
            close_move=(close_price-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-close_price)
            close_cost=_round_trip_cost(entry_for_excursion,close_price,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            close_r=(close_move-close_cost)/risk_for_excursion
            bucket=bucket_for_r(close_r)
            stop=dec(p["stop"])
            stop_hit=lo<=stop if p["side"]=="LONG" else hi>=stop
            if stop_hit:
                raw_open=dec(c["open"])
                px=min(stop,raw_open) if p["side"]=="LONG" else max(stop,raw_open)
                gross=(px-dec(p["entry"]))*p["qty"]*(1 if p["side"]=="LONG" else -1)
                costs, charge_breakdown = _round_trip_cost(dec(p["entry"]),px,p["qty"],p["side"],fixed,slippage)
                net=gross-costs;equity+=net;daily_net[day]+=net
                if net<0:daily_losses[day]+=1
                closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(px),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                    "costs":str(costs),"charge_breakdown":charge_breakdown,"net_pnl":str(net),"exit_reason":"STOP"})
                open_trades.remove(p)
                continue
            if target_mode == "FIXED_TARGET":
                target_price = dec(p["target"])
                target_hit = hi >= target_price if p["side"] == "LONG" else lo <= target_price
                if target_hit:
                    raw_open = dec(c["open"])
                    px = max(target_price, raw_open) if p["side"] == "LONG" else min(target_price, raw_open)
                    gross = (px-dec(p["entry"]))*p["qty"]*(1 if p["side"] == "LONG" else -1)
                    costs, charge_breakdown = _round_trip_cost(dec(p["entry"]),px,p["qty"],p["side"],fixed,slippage)
                    net = gross-costs;equity += net;daily_net[day] += net
                    if net < 0:daily_losses[day] += 1
                    closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(px),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL",
                        "gross_pnl":str(gross),"costs":str(costs),
                        "charge_breakdown":charge_breakdown,"net_pnl":str(net),
                        "exit_reason":"TARGET"})
                    open_trades.remove(p)
                    continue
            if target_mode == "TRAILING_STOP_EOD":
                entry=dec(p["entry"]);one_r=dec(p["one_r"])
                favorable=hi if p["side"]=="LONG" else lo
                move=favorable-entry if p["side"]=="LONG" else entry-favorable
                friction=(_round_trip_cost(entry,favorable,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"]))
                net_peak=max(Decimal(0),(move-friction)/one_r)
                p["peak_r"]=max(dec(p["peak_r"]),net_peak)
                trailing=target_stop_r(p["peak_r"],entry,one_r,p["side"],friction_per_share=friction)
                if trailing:
                    candidate=_round_historical_protective_stop(
                        trailing["stop_price"], p.get("tick_size"), p["side"])
                    old=dec(p["stop"])
                    improvement=candidate-old if p["side"]=="LONG" else old-candidate
                    minimum_step=max(
                        one_r*TRAILING_STOP_MINIMUM_IMPROVEMENT_R,
                        TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS,
                    )
                    candidate_tightens = candidate>old if p["side"]=="LONG" else candidate<old
                    # Live closes immediately if the executable mark has crossed
                    # a newly calculated tighter stop, even when the move is too
                    # small to persist as a routine stop update.
                    trailing_stop_hit = (
                        candidate_tightens
                        and (lo<=candidate if p["side"]=="LONG" else hi>=candidate)
                    )
                    if candidate_tightens and (trailing_stop_hit or improvement>=minimum_step):
                        p["stop"]=str(candidate)
                        p.setdefault("stop_history", []).append(
                            {"timestamp": ts, "price": str(candidate), "kind": "TRAILING"}
                        )
                        # OHLC bars do not reveal whether the favorable or adverse
                        # extreme happened first. Use the conservative ordering:
                        # assume the favorable extreme activates the trail first,
                        # then test the same bar's adverse extreme against it.
                        if trailing_stop_hit:
                            # The trailing stop is created only after the bar's
                            # favorable extreme; the opening price predates that stop.
                            exit_price = candidate
                            gross=(exit_price-entry)*p["qty"]*(1 if p["side"]=="LONG" else -1)
                            costs, charge_breakdown = _round_trip_cost(entry,exit_price,p["qty"],p["side"],fixed,slippage)
                            net=gross-costs;equity+=net;daily_net[day]+=net
                            if net<0:daily_losses[day]+=1
                            closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(exit_price),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL",
                                "gross_pnl":str(gross),"costs":str(costs),
                                "charge_breakdown":charge_breakdown,"net_pnl":str(net),
                                "exit_reason":"TRAILING_STOP_SAME_BAR"})
                            open_trades.remove(p)
            if p in open_trades and bar_end.time().replace(tzinfo=None)>=EOD_CUTOFF:
                buckets=p.setdefault("time_in_r_buckets",{})
                buckets[bucket]=round(float(buckets.get(bucket,0.0))+float(FIVE_MINUTE_INTERVAL_SECONDS),3)
                entry=dec(p["entry"])
                px=dec(c["close"])
                gross=(px-entry)*p["qty"]*(1 if p["side"]=="LONG" else -1)
                costs, charge_breakdown = _round_trip_cost(entry,px,p["qty"],p["side"],fixed,slippage)
                net=gross-costs;equity+=net;daily_net[day]+=net
                if net<0:daily_losses[day]+=1
                closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(px),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                    "costs":str(costs),"charge_breakdown":charge_breakdown,"net_pnl":str(net),
                    "exit_reason":"EOD_SQUARE_OFF"})
                open_trades.remove(p)
            if p in open_trades:
                buckets=p.setdefault("time_in_r_buckets",{})
                buckets[bucket]=round(float(buckets.get(bucket,0.0))+float(FIVE_MINUTE_INTERVAL_SECONDS),3)
        governance = update_risk_governance(ts, bar_end)
        # When simultaneous signals compete for limited slots, use the live
        # scanner's final candidate ranking: 60/40 liquidity/ADR, then RVOL,
        # then symbol. The same ordering is applied again before each entry.
        for signal in sorted(
            by_time.get(ts, []),
            key=lambda row: (
                -dec(row.get("candidate_composite_score") or 0),
                -dec(row.get("tod_rvol") or 0),
                str(row.get("symbol", "")),
            ),
        ):
            governance = update_risk_governance(ts, bar_end)
            account_equity = governance["account_marked_equity"]
            if account_equity <= 0:
                reject(signal,"PAPER_ACCOUNT_EQUITY_DEPLETED",
                       account_equity=str(account_equity))
                continue
            if unresolved_overnight:
                reject(signal,"UNRESOLVED_PRIOR_SESSION_POSITION")
                continue
            if governance["peak_drawdown_active"]:
                reject(signal,"PAPER_PEAK_DRAWDOWN_LIMIT_REACHED",
                       peak_equity=str(governance["peak_equity"]),
                       current_equity=str(governance["account_marked_equity"]),
                       drawdown_pct=str(governance["peak_drawdown_pct"]),
                       limit_pct=str(MAX_PEAK_DRAWDOWN_PCT))
                continue
            if governance["week_key"] in weekly_halted:
                reject(signal,"WEEKLY_LOSS_LIMIT_REACHED",
                       weekly_loss_pct=str(governance["weekly_loss_pct"]),
                       limit_pct=str(WEEKLY_LOSS_LIMIT_PCT))
                continue
            if governance["consecutive_loss_halt"]:
                reject(signal,"THREE_CONSECUTIVE_LOSSES",
                       consecutive_losses=governance["consecutive_losses"],
                       limit=MAX_CONSECUTIVE_LOSSES)
                continue
            if len(open_trades)>=max_slots:
                reject(signal,"MAX_OPEN_POSITIONS")
                continue
            if daily_losses[day]>=max_daily_losses:
                reject(signal,"MAX_DAILY_LOSSES_REACHED")
                continue
            session_pnl = daily_net[day] + unrealized_net_pnl(day)
            if session_pnl<=-daily_start_equity[day]*daily_loss_fraction:
                reject(signal,"DAILY_NET_LOSS_LIMIT_REACHED",
                       realized_net_pnl=str(daily_net[day]),
                       unrealized_net_pnl=str(unrealized_net_pnl(day)))
                continue
            # The signal is available when its trigger candle closes.
            # ts is the next execution candle's start and therefore the
            # trigger-close timestamp; bar_end would shift this gate by 5 minutes.
            entry_time=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST).time().replace(tzinfo=None)
            permitted_windows = ENTRY_WINDOWS if active_entry_windows is None else active_entry_windows
            if not any(start<=entry_time<end for start,end in permitted_windows):
                reject(signal,"OUTSIDE_ENTRY_WINDOW",execution_time=entry_time.isoformat())
                continue
            symbol=signal["symbol"]
            if symbol not in indexes:
                reject(signal,"SYMBOL_CANDLES_UNAVAILABLE")
                continue
            if symbol in traded_symbols[day]:
                reject(signal,"SYMBOL_ALREADY_TRADED_TODAY")
                continue
            if any(p["symbol"]==symbol for p in open_trades):
                reject(signal,"SYMBOL_POSITION_ALREADY_OPEN")
                continue
            side=signal.get("side")
            if side not in {"LONG","SHORT"}:
                reject(signal,"INVALID_SIGNAL_SIDE")
                continue
            candle=indexes[symbol][ts]
            reference=dec(signal["entry"]);stop=dec(signal["stop"]);target=dec(signal["target"])
            # Signal is known only after its trigger candle closes. Execute at the
            # next candle open with adverse entry slippage, never at the trigger close.
            raw_open=dec(candle["open"])
            entry=raw_open+slippage if side=="LONG" else raw_open-slippage
            if entry<=0 or stop<=0 or target<=0 or entry==stop:
                reject(signal,"INVALID_ENTRY_STOP_OR_TARGET")
                continue
            if (side=="LONG" and not stop<entry<target) or (side=="SHORT" and not target<entry<stop):
                reject(signal,"INVALID_STOP_TARGET_DIRECTION")
                continue
            stop_distance_pct=abs(entry-stop)/entry*100
            if (stop_distance_pct<MINIMUM_STOP_DISTANCE_PCT
                    or stop_distance_pct>MAX_STOP_DISTANCE_PCT):
                reject(signal,"EXECUTABLE_STOP_DISTANCE_OUTSIDE_POLICY",
                       stop_distance_pct=str(stop_distance_pct))
                continue
            if abs(target-entry)/abs(entry-stop)<MINIMUM_REWARD_RISK:
                reject(signal,"GAP_ERODED_MINIMUM_REWARD_RISK",execution_timestamp=ts,
                       actual_reward_r=str(abs(target-entry)/abs(entry-stop)))
                continue
            # Enforce the configured minimum and maximum stop-distance
            # percentages before sizing; position sizing and aggregate
            # stop-risk limits provide the additional risk controls.
            risk_budget=account_equity*risk_fraction
            stop_distance=abs(entry-stop)
            if stop_distance<=0 or risk_budget<=fixed:
                reject(signal,"ROUND_TRIP_COST_EXCEEDS_RISK_BUDGET",execution_timestamp=ts,
                       risk_budget=str(risk_budget),fixed_cost=str(fixed))
                continue
            # Charges are not linear per share: brokerage is capped per order,
            # and the itemised charges are rounded to paise. Find the largest
            # integer quantity whose *actual* round-trip stop exposure fits
            # the risk budget. Include fixed adjustment and slippage exactly
            # once, at the proposed order quantity.
            low_qty=1
            high_qty=int((risk_budget/stop_distance).to_integral_value(rounding=ROUND_FLOOR))
            qty=0
            while low_qty<=high_qty:
                candidate_qty=(low_qty+high_qty)//2
                candidate_stop_risk=(
                    stop_distance*Decimal(candidate_qty)
                    +_round_trip_cost(entry,stop,candidate_qty,side,fixed,slippage)[0]
                )
                if candidate_stop_risk<=risk_budget:
                    qty=candidate_qty
                    low_qty=candidate_qty+1
                else:
                    high_qty=candidate_qty-1
            risk_limited_qty = qty
            committed_margin=Decimal(0)
            for position in open_trades:
                position_leverage=dec(position.get("mis_leverage_factor", "1"))
                if not Decimal(1)<=position_leverage<=leverage:
                    raise ValueError("INVALID_OPEN_POSITION_MIS_LEVERAGE")
                committed_margin += dec(position["entry"])*Decimal(position["qty"])/position_leverage
            margin_budget=max(Decimal(0),account_equity*cash_cap-committed_margin)
            margin_limited_qty=int((margin_budget*leverage/entry).to_integral_value(rounding=ROUND_FLOOR))
            trigger_bar=indexes[symbol][signal["_signal_timestamp"]]
            trigger_volume=dec(trigger_bar.get("volume",0))
            if (not trigger_volume.is_finite() or trigger_volume<=0
                    or trigger_volume!=trigger_volume.to_integral_value()):
                reject(signal,"CURRENT_TRIGGER_BAR_VOLUME_UNAVAILABLE",execution_timestamp=ts)
                continue
            participation_limited_qty=int(
                (trigger_volume*participation_cap/100).to_integral_value(rounding=ROUND_FLOOR)
            )
            qty=min(qty,margin_limited_qty,participation_limited_qty)
            if qty<1:
                reject(signal,"POSITION_SIZE_ZERO_AFTER_RISK_MARGIN_AND_PARTICIPATION_CAPS",
                       execution_timestamp=ts,risk_budget=str(risk_budget),
                       margin_budget=str(margin_budget),leverage=str(leverage),
                       trigger_bar_volume=str(trigger_volume),
                       participation_cap_pct=str(participation_cap),
                       entry_price=str(entry),stop_distance=str(stop_distance))
                continue
            # Live broker performs a final 2R check using the actual proposed
            # quantity and cost-inclusive stop/target exits. Match that gate
            # using the historical charge + explicit per-side slippage model;
            # historical spread remains unknown and is not fabricated.
            stop_exit_cost, _ = _round_trip_cost(entry, stop, qty, side, fixed, slippage)
            target_exit_cost, _ = _round_trip_cost(entry, target, qty, side, fixed, slippage)
            net_stop_risk = stop_distance * Decimal(qty) + stop_exit_cost
            net_target_reward = abs(target-entry) * Decimal(qty) - target_exit_cost
            net_reward_risk = (
                net_target_reward / net_stop_risk
                if net_stop_risk > 0 and net_target_reward > 0 else Decimal(0)
            )
            if net_reward_risk < MINIMUM_REWARD_RISK:
                reject(signal,"MINIMUM_2R_NET_REWARD_AFTER_HISTORICAL_COSTS",
                       execution_timestamp=ts,quantity=qty,
                       net_reward_risk=str(net_reward_risk),
                       minimum_reward_risk=str(MINIMUM_REWARD_RISK),
                       net_stop_risk=str(net_stop_risk),
                       net_target_reward=str(net_target_reward),
                       historical_spread_status="UNKNOWN_NOT_MODELED")
                continue
            proposed_stop_risk=(
                stop_distance*Decimal(qty)
                +_round_trip_cost(entry,stop,qty,side,fixed,slippage)[0]
            )
            risk_budget_utilization_pct = (
                proposed_stop_risk / risk_budget * Decimal(100) if risk_budget > 0 else Decimal(0)
            )
            cash_margin_capacity = account_equity * cash_cap
            margin_reserved = entry * Decimal(qty) / leverage
            margin_utilization_pct = (
                margin_reserved / cash_margin_capacity * Decimal(100)
                if cash_margin_capacity > 0 else Decimal(0)
            )
            existing_stop_risk=Decimal(0)
            for position in open_trades:
                p_entry=dec(position["entry"]); p_stop=dec(position["stop"])
                p_qty=Decimal(position["qty"])
                residual=max(Decimal(0),p_entry-p_stop) if position["side"]=="LONG" else max(Decimal(0),p_stop-p_entry)
                if residual<=0:
                    residual=dec(position["one_r"])*RESIDUAL_STOP_RISK_FALLBACK_R
                existing_stop_risk += residual*p_qty+_round_trip_cost(p_entry,p_stop,int(p_qty),position["side"],fixed,slippage)[0]
            active_stop_risk_cap=account_equity*GLOBAL_ACTIVE_STOP_RISK_PCT/100
            if existing_stop_risk+proposed_stop_risk>active_stop_risk_cap:
                reject(signal,"GLOBAL_ACTIVE_STOP_RISK_LIMIT",execution_timestamp=ts,
                       existing_active_stop_risk=str(existing_stop_risk),
                       proposed_stop_risk=str(proposed_stop_risk),
                       active_stop_risk_cap=str(active_stop_risk_cap))
                continue
            position={"symbol":symbol,"side":side,"entry":str(entry),"stop":str(stop),
                "initial_stop":str(stop),"target":str(target),"one_r":str(abs(entry-stop)),
                "tick_size":signal.get("tick_size"),
                "peak_r":"0","mfe_r":"0","mae_r":"0","time_in_r_buckets":{},
                "stop_history":[{"timestamp":ts,"price":str(stop),"kind":"INITIAL"}],
                "qty":qty,"entry_timestamp":ts,"signal_timestamp":signal["_signal_timestamp"],
                "entry_reference":str(reference),"session_date":day,"regime_proxy":signal.get("regime_proxy","UNCLASSIFIED"),
                "market_regime":signal.get("market_regime",signal.get("regime_proxy","UNCLASSIFIED")),
                "indicator_validation_status":(signal.get("indicator_validation") or {}).get("status"),
                "decision_validation_status":(signal.get("decision_validation") or {}).get("status"),
                "simultaneous_signal_rank":signal.get("simultaneous_signal_rank"),
                "candidate_composite_score":signal.get("candidate_composite_score"),
                "tod_rvol":signal.get("tod_rvol"),
                "minimum_score_required":signal.get("minimum_score_required"),
                "breadth_pct":signal.get("breadth_pct"),
                "india_vix":signal.get("india_vix"),
                "risk_per_trade_pct_applied":str(dec(risk_pct)),
                "risk_budget":str(risk_budget),
                "risk_budget_utilization_pct":str(risk_budget_utilization_pct),
                "risk_limited_quantity":risk_limited_qty,
                "margin_limited_quantity":margin_limited_qty,
                "participation_limited_quantity":participation_limited_qty,
                "final_quantity":qty,
                "stop_distance_pct":str(stop_distance_pct),
                "trigger_bar_volume":str(trigger_volume),
                "participation_cap_pct":str(participation_cap),
                "daily_loss_limit_pct_applied":str(dec(daily_loss_limit_pct)),
                "mis_leverage_factor":str(leverage),
                "cash_utilization_cap_pct":str(cash_cap*100),
                "margin_budget":str(margin_budget),
                "margin_reserved":str(margin_reserved),
                "margin_utilization_pct":str(margin_utilization_pct),
                "existing_active_stop_risk":str(existing_stop_risk),
                "aggregate_active_stop_risk_cap":str(active_stop_risk_cap),
                "estimated_stop_risk":str(proposed_stop_risk)}
            open_trades.append(position)
            traded_symbols[day].add(symbol)
            entered_signals+=1

            # The entry is filled at this candle's open, so its remaining
            # high/low range must be evaluated immediately. Deferring this
            # check until the next bar silently omitted entry-candle stop-outs.
            entry_bar_high,entry_bar_low=dec(candle["high"]),dec(candle["low"])
            one_r=dec(position["one_r"])
            favorable=entry_bar_high if side=="LONG" else entry_bar_low
            adverse=entry_bar_low if side=="LONG" else entry_bar_high
            favorable_move=(favorable-entry) if side=="LONG" else (entry-favorable)
            adverse_move=(adverse-entry) if side=="LONG" else (entry-adverse)
            favorable_cost=_round_trip_cost(entry,favorable,qty,side,fixed,slippage)[0]/Decimal(qty)
            adverse_cost=_round_trip_cost(entry,adverse,qty,side,fixed,slippage)[0]/Decimal(qty)
            position["mfe_r"]=str(max(Decimal(0),(favorable_move-favorable_cost)/one_r))
            position["mae_r"]=str(min(Decimal(0),(adverse_move-adverse_cost)/one_r))
            entry_stop_hit=entry_bar_low<=stop if side=="LONG" else entry_bar_high>=stop
            entry_close=dec(candle["close"])
            entry_close_move=(entry_close-entry) if side=="LONG" else (entry-entry_close)
            entry_close_cost=_round_trip_cost(entry,entry_close,qty,side,fixed,slippage)[0]/Decimal(qty)
            entry_close_r=(entry_close_move-entry_close_cost)/one_r
            entry_bucket=bucket_for_r(entry_close_r)
            if entry_stop_hit:
                raw_entry_open=dec(candle["open"])
                exit_price=min(stop,raw_entry_open) if side=="LONG" else max(stop,raw_entry_open)
                gross=(exit_price-entry)*qty*(1 if side=="LONG" else -1)
                costs,charge_breakdown=_round_trip_cost(entry,exit_price,qty,side,fixed,slippage)
                net=gross-costs
                equity+=net;daily_net[day]+=net
                if net<0:daily_losses[day]+=1
                closed.append({**position,**exit_excursion_metrics(position,net),
                    "exit":str(exit_price),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                    "costs":str(costs),"charge_breakdown":charge_breakdown,
                    "net_pnl":str(net),"exit_reason":"ENTRY_BAR_STOP"})
                open_trades.remove(position)
                continue
            if target_mode == "FIXED_TARGET":
                target_price = dec(position["target"])
                target_hit = entry_bar_high >= target_price if side == "LONG" else entry_bar_low <= target_price
                if target_hit:
                    exit_price = target_price
                    gross = (exit_price-entry)*qty*(1 if side == "LONG" else -1)
                    costs, charge_breakdown = _round_trip_cost(entry,exit_price,qty,side,fixed,slippage)
                    net = gross-costs
                    equity += net;daily_net[day] += net
                    if net < 0:daily_losses[day] += 1
                    closed.append({**position,**exit_excursion_metrics(position,net),
                        "exit":str(exit_price),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                        "costs":str(costs),"charge_breakdown":charge_breakdown,
                        "net_pnl":str(net),"exit_reason":"TARGET"})
                    open_trades.remove(position)
                    continue

            if target_mode == "TRAILING_STOP_EOD":
                # Also account for favorable movement on the entry bar when
                # determining whether the trailing stop activates in that bar.
                friction=favorable_cost
                net_peak=max(Decimal(0),(favorable_move-friction)/one_r)
                position["peak_r"]=net_peak
                trailing=target_stop_r(net_peak,entry,one_r,side,friction_per_share=friction)
                if trailing:
                    candidate=_round_historical_protective_stop(
                        trailing["stop_price"], position.get("tick_size"), side)
                    improvement=candidate-stop if side=="LONG" else stop-candidate
                    minimum_step=max(
                        one_r*TRAILING_STOP_MINIMUM_IMPROVEMENT_R,
                        TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS,
                    )
                    candidate_tightens=candidate>stop if side=="LONG" else candidate<stop
                    trailing_hit=(
                        candidate_tightens
                        and (entry_bar_low<=candidate if side=="LONG" else entry_bar_high>=candidate)
                    )
                    if candidate_tightens and (trailing_hit or improvement>=minimum_step):
                        position["stop"]=str(candidate)
                        position["stop_history"].append(
                            {"timestamp": ts, "price": str(candidate), "kind": "TRAILING"}
                        )
                        if trailing_hit:
                            gross=(candidate-entry)*qty*(1 if side=="LONG" else -1)
                            costs,charge_breakdown=_round_trip_cost(entry,candidate,qty,side,fixed,slippage)
                            net=gross-costs
                            equity+=net;daily_net[day]+=net
                            if net<0:daily_losses[day]+=1
                            closed.append({**position,**exit_excursion_metrics(position,net),
                                "exit":str(candidate),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                                "costs":str(costs),"charge_breakdown":charge_breakdown,
                                "net_pnl":str(net),"exit_reason":"TRAILING_STOP_SAME_BAR"})
                            open_trades.remove(position)
            if position in open_trades:
                position["time_in_r_buckets"][entry_bucket]=float(FIVE_MINUTE_INTERVAL_SECONDS)
        open_unrealized = unrealized_net_pnl()
        marked_equity = equity + open_unrealized
        equity_curve.append({"timestamp":ts,"bar_end_timestamp":int(bar_end.timestamp()),
            "equity":str(marked_equity),"realized_equity":str(equity),
            "unrealized_net_pnl":str(open_unrealized),
            "open_positions":len(open_trades)})
    # A replay can end before a verified EOD square-off candle exists. Preserve
    # the last in-sample mark and classify those positions as unresolved rather
    # than leaving them in the ordinary open-trade bucket.
    for position in list(open_trades):
        unresolved_overnight.append({
            **position,
            "mark_price": last_close_by_symbol.get(position["symbol"]),
            "reason": "NO_VERIFIED_EOD_EXIT_CANDLE_AT_END_OF_REPLAY",
            "mark_basis": "LAST_OBSERVED_CLOSE_IN_REPLAY",
        })
        open_trades.remove(position)
    wins=sum(1 for x in closed if dec(x["net_pnl"])>0)
    losses=sum(1 for x in closed if dec(x["net_pnl"])<0)
    gross_profit=sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])>0),Decimal(0))
    gross_loss=-sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])<0),Decimal(0))
    peak=dec(starting_equity);max_dd=Decimal(0)
    for row in equity_curve:
        v=dec(row["equity"]);peak=max(peak,v)
        if peak>0:max_dd=max(max_dd,(peak-v)/peak*100)
    avg_win=gross_profit/Decimal(wins) if wins else Decimal(0)
    avg_loss=gross_loss/Decimal(losses) if losses else Decimal(0)
    expectancy=sum((dec(x["net_pnl"]) for x in closed),Decimal(0))/Decimal(len(closed)) if closed else Decimal(0)
    stop_exits=sum(1 for x in closed if x.get("exit_reason") in {"STOP","TRAILING_STOP_SAME_BAR","ENTRY_BAR_STOP"})
    trailing_stop_exits=sum(1 for x in closed if x.get("exit_reason")=="TRAILING_STOP_SAME_BAR")
    target_exits=sum(1 for x in closed if x.get("exit_reason")=="TARGET")
    eod_exits=sum(1 for x in closed if x.get("exit_reason")=="EOD_SQUARE_OFF")
    # R is consistently measured against the original entry-to-initial-stop
    # price distance, matching trade-level realised_r and excursion analytics.
    r_values=[dec(x["realised_r"]) for x in closed if x.get("realised_r") is not None]
    expectancy_r=sum(r_values,Decimal(0))/Decimal(len(r_values)) if r_values else Decimal(0)
    # Keep a separate cost-inclusive planned-risk ratio for sizing/risk-budget
    # reconciliation; it is not the same denominator as the strategy's 1R.
    cost_inclusive_r_values=[
        dec(x["net_pnl"])/dec(x["estimated_stop_risk"])
        for x in closed if dec(x.get("estimated_stop_risk",0))>0
    ]
    expectancy_on_estimated_stop_risk=(
        sum(cost_inclusive_r_values,Decimal(0))/Decimal(len(cost_inclusive_r_values))
        if cost_inclusive_r_values else Decimal(0)
    )
    gross_pnl_total=sum((dec(x.get("gross_pnl",0)) for x in closed),Decimal(0))
    total_estimated_costs=sum((dec(x.get("costs",0)) for x in closed),Decimal(0))
    charge_fields=("brokerage","exchange_transaction_charges","clearing_charges",
                   "sebi_turnover_fee","nse_ipft","stt","stamp_duty","gst")
    charge_breakdown_totals={
        name:str(sum((dec(x.get("charge_breakdown",{}).get(name,0)) for x in closed),Decimal(0)))
        for name in charge_fields
    }
    total_itemised_charges=sum((dec(value) for value in charge_breakdown_totals.values()),Decimal(0))
    ending_unrealized = unrealized_net_pnl()
    ending_marked_equity = equity + ending_unrealized
    excursion_fields=("mfe_r","mae_r","realised_r","profit_given_back_r")
    excursion_summary={}
    for field in excursion_fields:
        values=[dec(trade[field]) for trade in closed if trade.get(field) is not None]
        excursion_summary["average_"+field]=str(sum(values,Decimal(0))/Decimal(len(values))) if values else None
    time_bucket_totals=defaultdict(float)
    for trade in closed:
        for name,seconds in (trade.get("time_in_r_buckets") or {}).items():
            time_bucket_totals[name]+=float(seconds)
    excursion_summary["time_in_r_buckets_seconds"]={k:round(v,3) for k,v in sorted(time_bucket_totals.items())}
    excursion_summary["measured_trades"]=sum(1 for trade in closed if trade.get("realised_r") is not None)
    return {"mode":"HISTORICAL_RESEARCH_ONLY","excursion_summary":excursion_summary,"starting_equity":str(starting_equity),"ending_equity":str(equity),
      "ending_equity_mark_to_market":str(ending_marked_equity),
      "ending_unrealized_net_pnl":str(ending_unrealized),
      "closed_trades":len(closed),"open_at_end":len(open_trades)+len(unresolved_overnight),
      "gross_pnl_total":str(gross_pnl_total),
      "total_estimated_costs":str(total_estimated_costs),
      "total_itemised_charges":str(total_itemised_charges),
      "total_charges":str(total_estimated_costs),
      "net_pnl_total":str(gross_pnl_total-total_estimated_costs),
      "charge_breakdown_totals":charge_breakdown_totals,
      "unresolved_overnight":unresolved_overnight,"rejected_signals":rejected_signals,"wins":wins,"losses":losses,
      "win_rate_pct":str(Decimal(wins)/len(closed)*100 if closed else Decimal(0)),
      "profit_factor":str(gross_profit/gross_loss if gross_loss else Decimal("Infinity") if gross_profit else Decimal(0)),
      "average_win_net":str(avg_win),"average_loss_net":str(avg_loss),
      "expectancy_net_per_trade":str(expectancy),
      "expectancy_r":str(expectancy_r),
      "expectancy_on_estimated_stop_risk":str(expectancy_on_estimated_stop_risk),
      "stop_exits":stop_exits,"trailing_stop_exits":trailing_stop_exits,
      "target_exits":target_exits,"eod_exits":eod_exits,
      "max_drawdown_pct":str(max_dd),"drawdown_basis":"MARK_TO_MARKET_NET_OF_ESTIMATED_EXIT_CHARGES",
      "target_mode":target_mode,
      "risk_governance":{
        "weekly_loss_warning_pct":str(WEEKLY_LOSS_WARNING_PCT),
        "weekly_loss_limit_pct":str(WEEKLY_LOSS_LIMIT_PCT),
        "weekly_warning_weeks":sorted(weekly_warning_weeks),
        "weekly_halted_weeks":sorted(weekly_halted),
        "max_peak_drawdown_limit_pct":str(MAX_PEAK_DRAWDOWN_PCT),
        "max_peak_drawdown_observed_pct":str(max_peak_drawdown_observed),
        "peak_drawdown_halt_timestamps":peak_drawdown_halt_timestamps,
        "consecutive_loss_control": "APPLIED_FROM_REPLAY_START_WITH_ZERO_PRIOR_STREAK_ASSUMPTION",
         "consecutive_loss_halt_threshold": MAX_CONSECUTIVE_LOSSES,
      },
      "trades":closed,"equity_curve":equity_curve,
      "signal_diagnostics":{
        "generated":sum(1 for x in signals if x.get("status")=="SIGNAL"),
        "entered":entered_signals,"rejected":len(rejected_signals),
        "closed":len(closed),"open_at_end":len(open_trades)+len(unresolved_overnight),
        "rejections_by_reason":dict(sorted(rejection_counts.items())),
      },
      "cost_assumptions":{"model":"FYERS_NSE_EQUITY_INTRADAY_ITEMISED",
        "brokerage":"0.03% per executed order capped at ₹20",
        "includes":["brokerage","NSE transaction charges","STT sell side","GST","SEBI turnover fee","stamp duty buy side","NSE IPFT"],
        "fixed_round_trip_adjustment":str(fixed),"slippage_per_share_per_side":str(slippage),
        "slippage_source":"HISTORICAL_SLIPPAGE_PER_SHARE environment setting (default ₹0.05); scenario assumption, not measured historical spread",
        "note":"Estimated from FYERS published NSE equity intraday rates plus the explicitly configured adverse slippage assumption. Entry and exit fills are penalized; paise rounding and contract-note clearing adjustments may differ. Reconcile actual broker charges against FYERS contract notes."},
      "warning":"Replay uses supplied timestamped signals. Entries execute on the next 5-minute bar open with adverse slippage; the entry candle high/low is evaluated immediately for initial and newly activated trailing stops. Entry-window eligibility uses the trigger candle close. 15:12 IST EOD cutoffs are approximated at 5-minute candle close; stop/target ambiguity assumes stop first. Positions lacking a verified EOD candle are marked unresolved, never assigned a fabricated exit. Excursion MFE/MAE use bar extremes; time-in-R buckets count only complete 5-minute observations through bar close, while intrabar exit bars are excluded because their exact holding duration is unknowable from OHLC."}
