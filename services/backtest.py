"""Deterministic OHLC replay of supplied point-in-time signals (5-minute candle timestamps)."""
from collections import defaultdict
from decimal import Decimal,ROUND_FLOOR,ROUND_CEILING
from datetime import datetime,timezone,timedelta
from zoneinfo import ZoneInfo
from core.time_utils import normalize_epoch_seconds
from services.strategy_engine import dec
from services.historical_replay_policy import (
    get_historical_starting_capital as get_starting_capital,
    HISTORICAL_RISK_PER_TRADE_PCT as RISK_PER_TRADE_PCT,
    HISTORICAL_MAX_OPEN_POSITIONS as MAX_OPEN_POSITIONS,
    HISTORICAL_BASELINE_POSITION_COUNT,
    HISTORICAL_MAX_DAILY_LOSSES as MAX_DAILY_LOSSES,
    HISTORICAL_DAILY_LOSS_LIMIT_PCT as DAILY_LOSS_LIMIT_PCT,
    historical_position_scaled_risk_limits,
    HISTORICAL_MIS_MAX_LEVERAGE as MIS_MAX_LEVERAGE,
    HISTORICAL_CASH_UTILIZATION_CAP as CASH_UTILIZATION_CAP,
    HISTORICAL_MAX_PARTICIPATION_PCT as MAX_PARTICIPATION_PCT,
    HISTORICAL_MINIMUM_RISK_UTILIZATION_PCT as MINIMUM_RISK_UTILIZATION_PCT,
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT as MINIMUM_STOP_DISTANCE_PCT,
    HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT as MAX_STOP_DISTANCE_PCT,
)
from services.historical_replay_policy import (
    ENTRY_WINDOWS, EOD_CUTOFF, MAX_HISTORICAL_RISK_FRACTION,
    MAX_HISTORICAL_DAILY_LOSS_FRACTION, RESIDUAL_STOP_RISK_FALLBACK_R,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES,
    TRAILING_STOP_MINIMUM_IMPROVEMENT_R, TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS,
    HISTORICAL_BREAKEVEN_TRIGGER_R, HISTORICAL_ATR_TRAIL_ACTIVATION_R,
    HISTORICAL_MINIMUM_ADX_15M, HISTORICAL_ATR_TRAIL_MULTIPLIER,
    STRATEGY_ATR_PERIOD,
    MAX_CONSECUTIVE_LOSSES,
    RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS,
    MINIMUM_RISK_ADJUSTED_DAILY_OBSERVATIONS,
)
from services.trading_costs import calculate_equity_intraday_charges
from services.historical_candle_continuity import is_next_historical_bar
from services.trade_excursion_analytics import bucket_for_r, finalize_excursion_metrics

IST=ZoneInfo("Asia/Kolkata")

def _round_trip_cost(entry, exit_price, qty, side, fixed=Decimal("0"), slippage=Decimal("0")):
    """Return itemised charges plus one fixed adjustment per round-trip trade and per-share slippage."""
    charge = calculate_equity_intraday_charges(entry_price=entry, exit_price=exit_price, quantity=int(qty), side=side)
    return Decimal(charge["total_charges"]) + fixed + slippage * Decimal(qty), charge

def _gold_master_v2_round_trip_cost(entry, exit_price, qty, side, fixed=Decimal("0"), slippage=Decimal("0")):
    """Gold Master v2.0's explicit round-trip cost formula."""
    turnover = (dec(entry) + dec(exit_price)) * Decimal(int(qty))
    brokerage = min(Decimal("40"), Decimal("0.0006") * turnover)
    exchange_cost = Decimal("0.00033") * turnover
    execution_buffer = Decimal("0.10") * Decimal(int(qty))
    total = brokerage + exchange_cost + execution_buffer
    return total, {
        "brokerage": str(brokerage),
        "exchange_transaction_charges": str(exchange_cost),
        "execution_buffer": str(execution_buffer),
        "cost_model": "MIN_40_0_0006_TURNOVER_PLUS_0_00033_TURNOVER_PLUS_0_10_PER_SHARE",
        "round_trip_turnover": str(turnover),
    }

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

def _round_historical_entry_price(price, tick_size, side):
    """Round a simulated entry adversely to a valid instrument tick."""
    value, tick = dec(price), dec(tick_size)
    if (not value.is_finite() or value <= 0 or not tick.is_finite()
            or tick <= 0 or side not in {"LONG", "SHORT"}):
        raise ValueError("invalid historical entry price, tick size, or side")
    rounding = ROUND_CEILING if side == "LONG" else ROUND_FLOOR
    return (value / tick).to_integral_value(rounding=rounding) * tick

def _historical_mark_net_pnl(position, mark, fixed, slippage, gold_master_v2=False):
    """Value a position using an observable reference and the modeled exit fill."""
    entry = dec(position["entry"])
    mark = dec(mark)
    quantity = Decimal(position["qty"])
    side = position["side"]
    raw_fill = mark - slippage if side == "LONG" else mark + slippage
    fill = _round_historical_protective_stop(raw_fill, position["tick_size"], side)
    if fill <= 0:
        raise ValueError("historical marked exit fill must remain positive")
    gross = (mark - entry) * quantity * (1 if side == "LONG" else -1)
    cost_function = _gold_master_v2_round_trip_cost if gold_master_v2 else _round_trip_cost
    charges, _ = cost_function(entry, fill, int(quantity), side, fixed, Decimal(0))
    return gross - charges - abs(mark - fill) * quantity


def _historical_max_drawdown_event(equity_curve, starting_equity):
    """Keep the peak timestamp paired with the largest currency drawdown."""
    running_peak = dec(starting_equity)
    running_peak_timestamp = None
    amount = Decimal(0)
    peak = trough = running_peak
    peak_timestamp = trough_timestamp = None
    for row in equity_curve:
        value = dec(row["equity"])
        timestamp = row.get("bar_end_timestamp", row.get("timestamp"))
        if value > running_peak:
            running_peak, running_peak_timestamp = value, timestamp
        drawdown = running_peak - value
        if drawdown > amount:
            amount, peak, trough = drawdown, running_peak, value
            peak_timestamp, trough_timestamp = running_peak_timestamp, timestamp
    return amount, peak, trough, peak_timestamp, trough_timestamp


def _historical_stop_risk(entry, stop, qty, side, tick_size, fixed, slippage):
    """Cost the adverse stop fill, including outward tick rounding."""
    raw_fill = dec(stop) - dec(slippage) if side == "LONG" else dec(stop) + dec(slippage)
    stop_fill = _round_historical_protective_stop(raw_fill, tick_size, side)
    if stop_fill <= 0:
        raise ValueError("historical stop fill must remain positive")
    charges = calculate_equity_intraday_charges(
        entry_price=entry, exit_price=stop_fill, quantity=int(qty), side=side
    )
    risk = (
        abs(dec(entry) - stop_fill) * Decimal(qty)
        + Decimal(charges["total_charges"])
        + dec(fixed)
    )
    return risk, stop_fill, charges


def _historical_atr_series(rows, period, holidays=None, special_sessions=None):
    """Build point-in-time Wilder ATR values from completed historical OHLC bars."""
    values = {}
    true_ranges = []
    previous_close = None
    current_atr = None
    previous_stamp = None
    for row in rows:
        stamp = normalize_epoch_seconds(row["timestamp"])
        if previous_stamp is not None and not is_next_historical_bar(
            previous_stamp, stamp, holidays, special_sessions
        ):
            true_ranges = []
            previous_close = current_atr = None
        previous_stamp = stamp
        high, low, close = (dec(row[key]) for key in ("high", "low", "close"))
        prior_close = close if previous_close is None else previous_close
        true_range = max(high-low, abs(high-prior_close), abs(low-prior_close))
        true_ranges.append(true_range)
        if len(true_ranges) == period:
            current_atr = sum(true_ranges, Decimal(0)) / Decimal(period)
        elif len(true_ranges) > period:
            current_atr = (
                current_atr * Decimal(period-1) + true_range
            ) / Decimal(period)
        stamp = normalize_epoch_seconds(row["timestamp"])
        values[stamp] = current_atr
        previous_close = close
    return values


def _historical_atr_series_with_context(portfolio_indexes, atr_candles_by_symbol, period,
                                        holidays=None, special_sessions=None):
    """Calculate ATR from warm-up + evaluation candles without expanding portfolio time."""
    if not isinstance(atr_candles_by_symbol, dict):
        raise ValueError("ATR_CANDLE_SOURCE_MUST_BE_A_SYMBOL_MAPPING")

    result = {}
    for symbol, portfolio_index in portfolio_indexes.items():
        source_rows = atr_candles_by_symbol.get(symbol)
        if not portfolio_index and source_rows is None:
            result[symbol] = {}
            continue
        if not isinstance(source_rows, (list, tuple)):
            raise ValueError(f"ATR_CANDLE_SOURCE_UNAVAILABLE_FOR_{symbol}")

        indexed = {}
        for row in source_rows:
            if not isinstance(row, dict):
                raise ValueError(f"INVALID_ATR_CANDLE_FOR_{symbol}")
            try:
                stamp = normalize_epoch_seconds(row["timestamp"])
                high, low, close = (dec(row[key]) for key in ("high", "low", "close"))
            except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError) as exc:
                raise ValueError(f"INVALID_ATR_CANDLE_FOR_{symbol}") from exc
            if (
                not all(value.is_finite() for value in (high, low, close))
                or min(high, low, close) <= 0
                or high < max(low, close)
                or low > min(high, close)
            ):
                raise ValueError(f"INVALID_ATR_CANDLE_OHLC_FOR_{symbol}_{stamp}")
            if stamp in indexed:
                raise ValueError(f"DUPLICATE_ATR_CANDLE_TIMESTAMP_FOR_{symbol}_{stamp}")
            indexed[stamp] = row

        # The ATR input must contain the exact portfolio OHLC rows. This prevents
        # a separate/stale indicator history from silently disagreeing at entry
        # and exit timestamps.
        for stamp, portfolio_candle in portfolio_index.items():
            atr_candle = indexed.get(stamp)
            if atr_candle is None:
                raise ValueError(f"ATR_CANDLE_SOURCE_MISSING_PORTFOLIO_BAR_FOR_{symbol}_{stamp}")
            try:
                matches = all(
                    dec(atr_candle[key]) == dec(portfolio_candle[key])
                    for key in ("high", "low", "close")
                )
            except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise ValueError(f"INVALID_ATR_PORTFOLIO_BAR_MATCH_FOR_{symbol}_{stamp}") from exc
            if not matches:
                raise ValueError(f"ATR_CANDLE_SOURCE_PORTFOLIO_BAR_MISMATCH_FOR_{symbol}_{stamp}")

        ordered_rows = [indexed[stamp] for stamp in sorted(indexed)]
        result[symbol] = _historical_atr_series(
            ordered_rows, period, holidays, special_sessions
        )
    return result



def _historical_atr_trail_multiplier(adx_at_entry):
    """Apply the single ATR multiplier consistent with the ADX entry floor."""
    try:
        adx_value = dec(adx_at_entry)
    except (ArithmeticError, TypeError, ValueError):
        adx_value = None
    if (adx_value is None or not adx_value.is_finite()
            or not Decimal(0) <= adx_value <= Decimal(100)):
        return HISTORICAL_ATR_TRAIL_MULTIPLIER, "ADX_UNAVAILABLE_SINGLE_MULTIPLIER_FALLBACK"
    if adx_value < HISTORICAL_MINIMUM_ADX_15M:
        return HISTORICAL_ATR_TRAIL_MULTIPLIER, "ADX_BELOW_ENTRY_FLOOR_DEFENSIVE_FALLBACK"
    return HISTORICAL_ATR_TRAIL_MULTIPLIER, "ADX_AT_ENTRY_MEETS_MINIMUM"


def _final_active_stop_kind(trade):
    """Return the last stop stage active at the start of the exit bar."""
    if trade.get("exit_reason") not in {"STOP", "STOP_GAP_AT_OPEN"}:
        return None
    exit_bar = int(trade.get("exit_bar_start_timestamp", 0))
    active = [
        item for item in (trade.get("stop_history") or [])
        if int(item.get("effective_from_timestamp", item.get("timestamp", 0))) <= exit_bar
    ]
    if not active:
        return None
    # The stop history is append-ordered. Use that order to break equal
    # activation timestamps because multiple stages may update on one bar.
    latest = max(
        enumerate(active),
        key=lambda indexed: (
            int(indexed[1].get("effective_from_timestamp", indexed[1].get("timestamp", 0))),
            indexed[0],
        ),
    )[1]
    return latest.get("kind")


def _historical_cost_aware_breakeven_stop(entry, quantity, side, tick_size, fixed, slippage):
    """Find the first tick-aligned stop whose modeled adverse fill covers replay costs.

    Net proceeds are monotonic in the favorable stop direction for the supported
    cash-equity charge schedule. Search integer tick offsets with exponential
    bracketing + binary search so small tick sizes cannot exhaust an arbitrary
    fixed iteration count.
    """
    entry_value = dec(entry)
    tick = dec(tick_size)
    fixed_value = dec(fixed)
    slippage_value = dec(slippage)
    if (not entry_value.is_finite() or not tick.is_finite()
            or not fixed_value.is_finite() or not slippage_value.is_finite()
            or entry_value <= 0 or tick <= 0 or quantity < 1
            or fixed_value < 0 or slippage_value < 0
            or side not in {"LONG", "SHORT"}):
        return None

    def evaluate(offset):
        candidate = entry_value + tick * offset if side == "LONG" else entry_value - tick * offset
        if candidate <= 0:
            return None
        raw_fill = (
            candidate - slippage_value if side == "LONG"
            else candidate + slippage_value
        )
        modeled_fill = _round_historical_protective_stop(raw_fill, tick, side)
        if modeled_fill <= 0:
            return None
        gross = (
            (modeled_fill-entry_value) * quantity
            if side == "LONG" else (entry_value-modeled_fill) * quantity
        )
        costs, _ = _round_trip_cost(
            entry_value, modeled_fill, quantity, side, fixed_value, Decimal("0")
        )
        net = gross - costs
        return {
            "stop_price": candidate,
            "modeled_exit_fill": modeled_fill,
            "modeled_net_pnl": net,
        }

    zero = evaluate(0)
    if zero is None:
        return None
    if zero["modeled_net_pnl"] >= 0:
        return zero

    if side == "SHORT":
        # Stop must remain strictly positive; this is the finite maximum
        # favorable offset for a short position.
        max_offset = int((entry_value / tick).to_integral_value(rounding=ROUND_FLOOR)) - 1
        if max_offset < 1:
            return None
        upper = evaluate(max_offset)
        if upper is None or upper["modeled_net_pnl"] < 0:
            return None
    else:
        lower = 0
        upper_offset = 1
        upper = evaluate(upper_offset)
        # Exponential bracketing finds a profitable bound regardless of how
        # many ticks are required. The guard protects against corrupted or
        # non-monotonic external cost models rather than imposing a tick cap.
        for _ in range(256):
            if upper is not None and upper["modeled_net_pnl"] >= 0:
                break
            upper_offset *= 2
            upper = evaluate(upper_offset)
        else:
            return None
        if upper is None or upper["modeled_net_pnl"] < 0:
            return None

    # Find the smallest favorable tick offset that reaches non-negative net.
    high_offset = upper_offset if side == "LONG" else max_offset
    lower = 0
    while lower + 1 < high_offset:
        midpoint = (lower + high_offset) // 2
        candidate_result = evaluate(midpoint)
        if candidate_result is not None and candidate_result["modeled_net_pnl"] >= 0:
            high_offset = midpoint
            upper = candidate_result
        else:
            lower = midpoint

    return upper


def simulate_trades(candles_by_symbol,signals,*,starting_equity=None,
                    risk_pct=str(RISK_PER_TRADE_PCT), max_slots=None,
                    max_daily_losses=None, enforce_slot_limit=True,
                    enforce_daily_loss_count=True,
                    daily_loss_limit_pct=str(DAILY_LOSS_LIMIT_PCT),fixed_cost="0",
                    slippage_per_share="0", entry_windows=None,
                    entry_windows_by_date=None,
                    leverage_factor=str(MIS_MAX_LEVERAGE),
                    cash_utilization_cap=str(CASH_UTILIZATION_CAP),
                    max_participation_pct=str(MAX_PARTICIPATION_PCT),
                    atr_candles_by_symbol=None, holidays=None, special_sessions=None,
                    calendar_years=None, gold_master_v2=False):
    if not isinstance(gold_master_v2, bool):
        raise ValueError("gold_master_v2 must be boolean")
    if starting_equity is None:
        configured_capital = get_starting_capital()
        if configured_capital is None:
            raise RuntimeError("Paper capital is not configured. Set PAPER_STARTING_CAPITAL before running a replay.")
        starting_equity = str(configured_capital)
    # The configured slot ceiling is loaded from PAPER_MAX_OPEN_POSITIONS.
    # Position-dependent risk limits are calculated below from the effective slot count.
    if not isinstance(enforce_slot_limit, bool) or not isinstance(enforce_daily_loss_count, bool):
        raise ValueError("slot and daily-loss-count enforcement flags must be boolean")
    if enforce_slot_limit and max_slots is None:
        max_slots = MAX_OPEN_POSITIONS
    if enforce_daily_loss_count and max_daily_losses is None:
        max_daily_losses = MAX_DAILY_LOSSES
    current_max_open_positions = MAX_OPEN_POSITIONS
    current_max_daily_losses = MAX_DAILY_LOSSES

    equity=dec(starting_equity);risk_fraction=dec(risk_pct)/100
    fixed=dec(fixed_cost);slippage=Decimal(0) if gold_master_v2 else dec(slippage_per_share)
    round_trip_cost = _gold_master_v2_round_trip_cost if gold_master_v2 else _round_trip_cost
    daily_loss_fraction=dec(daily_loss_limit_pct)/100
    leverage=Decimal("4.0") if gold_master_v2 else dec(leverage_factor)
    cash_cap=dec(cash_utilization_cap)
    participation_cap=dec(max_participation_pct)
    active_entry_windows = None if entry_windows is None else tuple(entry_windows)
    if active_entry_windows is not None and (
            not active_entry_windows or any(start >= end for start, end in active_entry_windows)):
        raise ValueError("entry_windows must contain valid (start, end) time pairs")
    if entry_windows_by_date is not None and not isinstance(entry_windows_by_date, dict):
        raise ValueError("entry_windows_by_date must be a date-to-windows mapping")
    active_entry_windows_by_date = {}
    for session_key, windows in (entry_windows_by_date or {}).items():
        try:
            parsed_date = datetime.strptime(str(session_key), "%Y-%m-%d").date()
            normalized_windows = tuple(windows)
            if any(start >= end for start, end in normalized_windows):
                raise ValueError("invalid date-specific entry window")
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid entry windows for session {session_key}") from exc
        active_entry_windows_by_date[parsed_date.isoformat()] = normalized_windows
    if (not gold_master_v2 and (not fixed.is_finite() or fixed < 0
            or not slippage.is_finite() or slippage < 0)):
        raise ValueError("fixed_cost and slippage_per_share must be finite and non-negative")
    if not gold_master_v2 and (
            not daily_loss_fraction.is_finite()
            or not Decimal(0)<daily_loss_fraction<=MAX_HISTORICAL_DAILY_LOSS_FRACTION):
        raise ValueError("daily_loss_limit_pct must be >0 and <=10%")
    if (not equity.is_finite() or equity<=0 or not risk_fraction.is_finite()
            or not Decimal(0)<risk_fraction<=MAX_HISTORICAL_RISK_FRACTION):
        raise ValueError("equity must be positive and risk_pct must be >0 and <=5%")
    if (
        not leverage.is_finite()
        or not Decimal(1) <= leverage <= MIS_MAX_LEVERAGE
        or (
            not gold_master_v2
            and (
                not cash_cap.is_finite()
                or not Decimal(0) < cash_cap <= Decimal(1)
                or not participation_cap.is_finite()
                or not Decimal(0) < participation_cap <= MAX_PARTICIPATION_PCT
            )
        )
    ):
        raise ValueError("invalid MIS leverage, margin utilization, or participation limit")
    if (enforce_slot_limit and (
            isinstance(max_slots,bool) or not isinstance(max_slots,int)
            or not 1<=max_slots<=current_max_open_positions)):
        raise ValueError("slot limit must not exceed the configured paper policy")
    effective_position_count = (
        max_slots if enforce_slot_limit else current_max_open_positions
    )
    position_risk_limits = historical_position_scaled_risk_limits(
        effective_position_count
    )
    global_active_stop_risk_pct = position_risk_limits["global_active_stop_risk_pct"]
    weekly_loss_warning_pct = position_risk_limits["weekly_loss_warning_pct"]
    weekly_loss_limit_pct = position_risk_limits["weekly_loss_limit_pct"]
    max_peak_drawdown_pct = position_risk_limits["max_peak_drawdown_pct"]
    if (not gold_master_v2 and enforce_daily_loss_count and (
            isinstance(max_daily_losses,bool) or not isinstance(max_daily_losses,int)
            or not 1<=max_daily_losses<=current_max_daily_losses)):
        raise ValueError("daily-loss count limit must not exceed the configured paper policy")
    from services.exchange_calendar import ensure_nse_calendar_years, nse_session_schedule
    calendar_input_years = set()
    calendar_input_maps = [candles_by_symbol]
    if isinstance(atr_candles_by_symbol, dict):
        calendar_input_maps.append(atr_candles_by_symbol)
    for candle_map in calendar_input_maps:
        for rows in (candle_map or {}).values():
            for candle in rows or []:
                try:
                    stamp = normalize_epoch_seconds(candle["timestamp"])
                    calendar_input_years.add(
                        datetime.fromtimestamp(stamp, timezone.utc).astimezone(IST).year
                    )
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError, OSError):
                    continue

    if holidays is None and special_sessions is None and calendar_years is None:
        exchange_calendar = ensure_nse_calendar_years(calendar_input_years)
        if exchange_calendar.get("available") is not True:
            calendar_reason = str(
                exchange_calendar.get("reason") or "NSE_HOLIDAY_CALENDAR_UNAVAILABLE"
            )
            raise ValueError(
                f"Historical replay requires a verified NSE holiday calendar: {calendar_reason}"
            )
        holidays = exchange_calendar.get("holidays") or set()
        special_sessions = exchange_calendar.get("special_sessions") or {}
        calendar_years = exchange_calendar.get("calendar_years") or []
    elif holidays is None or special_sessions is None or calendar_years is None:
        raise ValueError(
            "EXPLICIT_HISTORICAL_CALENDAR_REQUIRES_HOLIDAYS_SPECIAL_SESSIONS_AND_VERIFIED_YEARS"
        )
    verified_calendar_years = {
        int(year) for year in (calendar_years or [])
        if not isinstance(year, bool)
    }
    if not verified_calendar_years:
        raise ValueError("HISTORICAL_CALENDAR_HAS_NO_VERIFIED_YEAR_COVERAGE")
    observed_calendar_years = set()
    calendar_holidays = holidays
    indexes={}
    session_schedules={}
    timeline_set=set()
    opening_candles_by_timestamp=defaultdict(list)
    rejected_signals=[]
    for symbol,rows in candles_by_symbol.items():
        indexed={}
        for candle in rows:
            try:ts=normalize_epoch_seconds(candle["timestamp"])
            except (KeyError,TypeError,ValueError) as exc:raise ValueError(f"Invalid candle timestamp for {symbol}") from exc
            if ts in indexed:raise ValueError(f"Duplicate candle timestamp for {symbol}")
            local=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST)
            observed_calendar_years.add(local.year)
            session_key = local.date().isoformat()
            schedule = session_schedules.get(session_key)
            if schedule is None:
                schedule = nse_session_schedule(local.date(), calendar_holidays, special_sessions)
            clock = local.time().replace(tzinfo=None)
            if (ts % FIVE_MINUTE_INTERVAL_SECONDS or schedule is None
                    or not (schedule["open_time"] <= clock < schedule["close_time"])
                    or (clock.hour * 60 + clock.minute
                        - (schedule["open_time"].hour * 60 + schedule["open_time"].minute)) % FIVE_MINUTE_INTERVAL_MINUTES):
                raise ValueError(f"Out-of-session or misaligned 5-minute candle for {symbol}: {ts}")
            session_schedules[local.date().isoformat()] = schedule
            o,h,l,cl=[dec(candle[k]) for k in ("open","high","low","close")]
            if min(o,h,l,cl)<=0 or h<max(o,cl) or l>min(o,cl) or h<l:
                raise ValueError(f"Invalid OHLC values for {symbol} at {ts}")
            indexed[ts]=candle
            timeline_set.add(ts)
            opening_candles_by_timestamp[ts].append((symbol, candle))
        if list(indexed)!=sorted(indexed):
            raise ValueError(f"Candles must be chronological for {symbol}")
        indexes[symbol]=indexed
    # Keep portfolio/equity accounting strictly inside candles_by_symbol.
    # ATR alone may consume a wider warm-up-inclusive history so its Wilder seed
    # and every point-in-time value match the actual historical indicator prefix.
    atr_input_by_symbol = (
        candles_by_symbol if atr_candles_by_symbol is None
        else atr_candles_by_symbol
    )
    if not isinstance(atr_input_by_symbol, dict):
        raise ValueError("ATR_CANDLE_SOURCE_MUST_BE_A_SYMBOL_MAPPING")
    for rows in atr_input_by_symbol.values():
        for candle in rows or []:
            stamp = normalize_epoch_seconds(candle["timestamp"])
            observed_calendar_years.add(
                datetime.fromtimestamp(stamp, timezone.utc).astimezone(IST).year
            )
    missing_calendar_years = sorted(observed_calendar_years - verified_calendar_years)
    if missing_calendar_years:
        raise ValueError(
            "HISTORICAL_CALENDAR_DOES_NOT_COVER_INPUT_DATA_YEARS: "
            f"missing={missing_calendar_years}; "
            f"verified={sorted(verified_calendar_years)}"
        )
    atr_by_symbol = _historical_atr_series_with_context(
        indexes, atr_input_by_symbol, STRATEGY_ATR_PERIOD,
        calendar_holidays, special_sessions,
    )
    rejection_counts=defaultdict(int)

    def reject(signal, reason, **details):
        row={"symbol":signal.get("symbol"),
             "side":signal.get("side"),
             "signal_timestamp":signal.get("_signal_timestamp", signal.get("timestamp")),
             "score":signal.get("score"),
             "minimum_score_required":signal.get("minimum_score_required"),
             "market_regime":signal.get("market_regime", signal.get("regime_proxy")),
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
    max_observed_open_positions=0
    daily_losses=defaultdict(int);daily_net=defaultdict(lambda:Decimal(0))
    closed_by_session = defaultdict(lambda: defaultdict(list))
    closed_trade_revision = 0
    daily_exit_governance_cache = {}
    daily_start_equity={};traded_symbols=defaultdict(set);equity_curve=[]
    sector_entries_per_15m = set()
    last_observed_mark_by_symbol = {}
    weekly_start_equity = {}
    weekly_halted = set()
    weekly_warning_weeks = set()
    peak_equity = dec(starting_equity)
    max_peak_drawdown_observed = Decimal(0)
    peak_drawdown_halt_timestamps = []
    peak_drawdown_halted_weeks = set()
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
        marked_positions = [(position, last_observed_mark_by_symbol.get(position["symbol"]))
                            for position in open_trades]
        marked_positions.extend((position, position.get("mark_price"))
                                for position in unresolved_overnight)
        for position, mark in marked_positions:
            if session_date is not None and position["session_date"] != session_date:
                continue
            if mark is None:
                continue
            total += _historical_mark_net_pnl(position, mark, fixed, slippage, gold_master_v2=gold_master_v2)
        return total


    def update_risk_governance(timestamp, bar_end):
        nonlocal peak_equity, max_peak_drawdown_observed
        nonlocal peak_drawdown_was_active
        iso_week = bar_end.date().isocalendar()
        week_key = f"{iso_week.year}-W{iso_week.week:02d}"
        account_unrealized = unrealized_net_pnl()
        account_marked_equity = equity + account_unrealized
        weekly_start_equity.setdefault(week_key, account_marked_equity)
        peak_equity = max(peak_equity, account_marked_equity)
        peak_drawdown_pct = (
            max(Decimal(0), (peak_equity-account_marked_equity)/peak_equity*Decimal(100))
            if peak_equity > 0 else Decimal(0)
        )
        max_peak_drawdown_observed = max(max_peak_drawdown_observed, peak_drawdown_pct)
        peak_drawdown_threshold_breached = peak_drawdown_pct >= max_peak_drawdown_pct
        # A peak-drawdown breach pauses entries only for the ISO week in which
        # the threshold is first crossed. Keep the high-water mark intact, but
        # do not carry the prior week's entry halt into the next trading week.
        if peak_drawdown_threshold_breached and not peak_drawdown_was_active:
            peak_drawdown_halt_timestamps.append(timestamp)
            peak_drawdown_halted_weeks.add(week_key)
        peak_drawdown_was_active = peak_drawdown_threshold_breached
        peak_drawdown_active = week_key in peak_drawdown_halted_weeks
        # Weekly P&L is the change in marked account equity since the
        # first observed bar of this ISO week. This includes realised exits
        # and changes in open-position marks without re-counting any unrealised
        # P&L that was already embedded in the weekly starting baseline.
        week_start_equity = weekly_start_equity[week_key]
        weekly_net = account_marked_equity - week_start_equity
        weekly_loss_pct = (
            max(Decimal(0), -weekly_net)/week_start_equity*Decimal(100)
            if week_start_equity > 0 else Decimal(0)
        )
        if weekly_loss_pct >= weekly_loss_warning_pct:
            weekly_warning_weeks.add(week_key)
        if weekly_loss_pct >= weekly_loss_limit_pct:
            weekly_halted.add(week_key)
        # Five-minute OHLC cannot establish the close order of trades
        # sharing one exit bar. Count all losses in a mixed same-bar group as
        # if they occurred after any wins/breakevens: a conservative upper
        # bound that avoids granting entry authority from invented ordering.
        # Historical replay applies this entry pause within the current NSE
        # session only. A prior session's losing streak must not permanently
        # suppress otherwise eligible signals in later sessions. Exit timestamps
        # are bar-end UTC epochs; convert them to IST before comparing session dates.
        session_date = bar_end.date()
        exits_by_bar = closed_by_session[session_date.isoformat()]
        consecutive_losses = 0
        daily_realized_r = Decimal(0)
        if gold_master_v2:
            # Entries can trigger several governance refreshes on the same bar.
            # Exits are fully processed before the first Gold Master refresh, so
            # reuse the immutable same-bar realized-exit summary for later candidates.
            cache_key = (session_date.isoformat(), timestamp, closed_trade_revision)
            cached_exit_summary = daily_exit_governance_cache.get(cache_key)
            if cached_exit_summary is None:
                # Gold Master kill-switch is based on realized R, not INR-loss counts.
                for exit_bar in sorted(
                    exits_by_bar,
                    key=lambda value: -1 if value is None else int(value),
                    reverse=True,
                ):
                    bar_trades = exits_by_bar[exit_bar]
                    bar_realized = []
                    for trade in bar_trades:
                        realized_value = trade.get("realised_r")
                        if realized_value is None:
                            denominator = dec(trade.get("one_r", 0)) * Decimal(int(trade.get("qty", 0)))
                            realized_value = (
                                dec(trade.get("net_pnl", 0)) / denominator
                                if denominator > 0 else Decimal(0)
                            )
                        bar_realized.append(dec(realized_value))
                        daily_realized_r += dec(realized_value)
                    # Same-bar order is unknowable. Count same-bar losses as the
                    # conservative upper bound, then stop tracing the streak
                    # behind any genuine win. A 0..+0.10R scratch is neutral.
                    consecutive_losses += sum(1 for value in bar_realized if value < 0)
                    if any(value > Decimal("0.10") for value in bar_realized):
                        break
                daily_exit_governance_cache[cache_key] = (
                    consecutive_losses, daily_realized_r
                )
            else:
                consecutive_losses, daily_realized_r = cached_exit_summary
        else:
            for exit_bar in sorted(exits_by_bar, key=lambda value: -1 if value is None else int(value), reverse=True):
                bar_trades = exits_by_bar[exit_bar]
                bar_losses = sum(1 for trade in bar_trades if dec(trade.get("net_pnl", 0)) < 0)
                if bar_losses == 0:
                    break
                consecutive_losses += bar_losses
                if bar_losses < len(bar_trades):
                    break
        return {
            "week_key": week_key,
            "peak_equity": peak_equity,
            "account_marked_equity": account_marked_equity,
            "peak_drawdown_pct": peak_drawdown_pct,
            "peak_drawdown_active": peak_drawdown_active,
            "peak_drawdown_threshold_breached": peak_drawdown_threshold_breached,
            "weekly_loss_pct": weekly_loss_pct,
            "consecutive_losses": consecutive_losses,
            "consecutive_loss_halt": consecutive_losses >= (3 if gold_master_v2 else MAX_CONSECUTIVE_LOSSES),
            "daily_realized_r": daily_realized_r,
            "daily_realized_r_halt": gold_master_v2 and daily_realized_r <= Decimal("-3.0"),
        }

    for ts in timeline:
        bar_end=(datetime.fromtimestamp(ts,timezone.utc)+timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES)).astimezone(IST)
        day=bar_end.date().isoformat()
        session_schedule = session_schedules.get(day) or {}
        session_close = session_schedule.get("close_time")
        effective_eod_cutoff = (
            EOD_CUTOFF if session_schedule.get("kind") == "REGULAR"
            else session_close if session_close is not None
            else EOD_CUTOFF
        )
        # Resolve prior-session positions before incorporating any candle from
        # the new session. Otherwise the first next-session close can overwrite
        # the last verified mark from the position's own session.
        for p in list(open_trades):
            if p["session_date"] < day:
                prior_session_mark = last_observed_mark_by_symbol.get(p["symbol"])
                unresolved_overnight.append({
                    **p,
                    "mark_price": prior_session_mark,
                    "reason": "NO_VERIFIED_EOD_EXIT_CANDLE",
                    "mark_basis": "LAST_OBSERVED_CLOSE_BEFORE_NEXT_SESSION",
                })
                open_trades.remove(p)
        # A missing bar makes the stop path unknowable. Keep the last
        # observed mark and block further entries instead of resuming the
        # position across an unobserved price path.
        for p in list(open_trades):
            previous_bar = p.get("last_processed_bar_timestamp")
            if (ts not in indexes[p["symbol"]] or
                    (previous_bar is not None and not is_next_historical_bar(
                        previous_bar, ts, calendar_holidays, special_sessions))):
                unresolved_overnight.append({
                    **p, "mark_price": last_observed_mark_by_symbol.get(p["symbol"]),
                    "reason": "MISSING_VERIFIED_POSITION_BAR",
                    "mark_basis": "LAST_OBSERVED_CLOSE_BEFORE_DATA_GAP",
                })
                open_trades.remove(p)
        # Start-of-day equity is the whole marked account, including carried
        # positions. Daily P&L below remains scoped to positions opened today,
        # matching the live broker's day-start equity calculation.
        daily_start_equity.setdefault(day, equity + unrealized_net_pnl())
        # The opening print is observable before this bar's high, low or close.
        # Establish the weekly baseline before applying the opening gap.
        if not gold_master_v2:
            update_risk_governance(ts, bar_end)
        # Only visit symbols with a candle at this timestamp. Preserve the
        # original symbol insertion order within each timestamp bucket.
        for symbol, opening_candle in opening_candles_by_timestamp.get(ts, ()):
            last_observed_mark_by_symbol[symbol] = dec(opening_candle["open"])
        if gold_master_v2:
            # Close signals detected on the prior completed bar execute only
            # at this bar's open; they never use the prior close as a fill.
            for position in list(open_trades):
                pending_reason = position.get("pending_exit_reason")
                candle = indexes[position["symbol"]].get(ts)
                if not pending_reason or candle is None:
                    continue
                entry_price = dec(position["entry"])
                raw_exit = dec(candle["open"])
                exit_price = _round_historical_protective_stop(
                    raw_exit, position.get("tick_size"), position["side"]
                )
                quantity = int(position["qty"])
                gross = (
                    (raw_exit - entry_price) * quantity
                    * (1 if position["side"] == "LONG" else -1)
                )
                execution_slippage_cost = abs(raw_exit - exit_price) * Decimal(quantity)
                base_costs, charge_breakdown = round_trip_cost(
                    entry_price, exit_price, quantity, position["side"], fixed, Decimal(0)
                )
                costs = base_costs + execution_slippage_cost
                net = gross - costs
                equity += net
                daily_net[day] += net
                if net < 0:
                    daily_losses[day] += 1
                realized_exit_r = net / (
                    dec(position["one_r"]) * Decimal(quantity)
                )
                position["mae_r"] = str(min(dec(position.get("mae_r", "0")), realized_exit_r))
                closed.append({
                    **position,
                    **exit_excursion_metrics(position, net),
                    "exit": str(exit_price),
                    "exit_reference_price": str(raw_exit),
                    "exit_timestamp": ts,
                    "exit_bar_start_timestamp": ts,
                    "exit_bar_end_timestamp": ts,
                    "exit_time_precision": "NEXT_5M_BAR_OPEN",
                    "gross_pnl": str(gross),
                    "costs": str(costs),
                    "execution_slippage_cost": str(execution_slippage_cost),
                    "exit_execution_slippage_cost": str(execution_slippage_cost),
                    "charge_breakdown": charge_breakdown,
                    "net_pnl": str(net),
                    "exit_reason": pending_reason,
                })
                closed_by_session[day][ts].append(closed[-1])
                closed_trade_revision += 1
                open_trades.remove(position)
                last_observed_mark_by_symbol[position["symbol"]] = exit_price
        if gold_master_v2:
            # A stop crossed by the opening print is observable before entry
            # admission. Realize it now so freed slots and the daily kill-switch
            # are reflected in this same opening decision.
            for position in list(open_trades):
                candle = indexes[position["symbol"]].get(ts)
                if candle is None:
                    continue
                opening_price = dec(candle["open"])
                active_stop = dec(position["stop"])
                gap_stop_hit = (
                    opening_price <= active_stop if position["side"] == "LONG"
                    else opening_price >= active_stop
                )
                if not gap_stop_hit:
                    continue
                entry_price = dec(position["entry"])
                quantity = int(position["qty"])
                exit_price = _round_historical_protective_stop(
                    opening_price, position.get("tick_size"), position["side"]
                )
                gross = (
                    (opening_price - entry_price) * quantity
                    * (1 if position["side"] == "LONG" else -1)
                )
                execution_slippage_cost = abs(opening_price - exit_price) * Decimal(quantity)
                base_costs, charge_breakdown = round_trip_cost(
                    entry_price, exit_price, quantity, position["side"], fixed, Decimal(0)
                )
                costs = base_costs + execution_slippage_cost
                net = gross - costs
                equity += net
                daily_net[day] += net
                if net < 0:
                    daily_losses[day] += 1
                realized_exit_r = net / (
                    dec(position["one_r"]) * Decimal(quantity)
                )
                position["mae_r"] = str(
                    min(dec(position.get("mae_r", "0")), realized_exit_r)
                )
                closed.append({
                    **position,
                    **exit_excursion_metrics(position, net),
                    "exit": str(exit_price),
                    "exit_reference_price": str(opening_price),
                    "exit_timestamp": ts,
                    "exit_bar_start_timestamp": ts,
                    "exit_bar_end_timestamp": ts,
                    "exit_time_precision": "NEXT_5M_BAR_OPEN_GAP_STOP",
                    "gross_pnl": str(gross),
                    "costs": str(costs),
                    "execution_slippage_cost": str(execution_slippage_cost),
                    "exit_execution_slippage_cost": str(execution_slippage_cost),
                    "charge_breakdown": charge_breakdown,
                    "net_pnl": str(net),
                    "exit_reason": "STOP_GAP_AT_OPEN",
                })
                closed_by_session[day][ts].append(closed[-1])
                closed_trade_revision += 1
                open_trades.remove(position)
                last_observed_mark_by_symbol[position["symbol"]] = exit_price
        governance = update_risk_governance(ts, bar_end)
        # Gold Master v2.0 simultaneous candidates are ranked by the fixed
        # ABS(Intraday_Alpha)*RVOL priority score, then symbol for deterministic ties.
        # Opening marks are available now. Later OHLC values cannot affect
        # entry authority, and positions exiting during this bar retain slots.
        entries_this_bar = 0
        for signal in sorted(
            by_time.get(ts, []),
            key=lambda row: (
                -dec(row.get("priority_score") or row.get("candidate_composite_score") or 0),
                str(row.get("symbol", "")),
            ),
        ):
            # Revalue after each simultaneous entry, including its modeled
            # round-trip costs, before considering the next candidate.
            governance = update_risk_governance(ts, bar_end)
            account_equity = governance["account_marked_equity"]
            if gold_master_v2 and entries_this_bar >= 2:
                reject(signal, "MAX_TWO_NEW_ENTRIES_PER_5M_BAR",
                       entries_this_bar=entries_this_bar, limit=2)
                continue
            sector_index_key = signal.get("sector_index_symbol")
            sector_period_key = (
                (str(sector_index_key), int(ts // 900))
                if sector_index_key else None
            )
            if gold_master_v2 and sector_period_key is None:
                reject(signal, "HISTORICAL_SECTOR_INDEX_MAPPING_UNAVAILABLE")
                continue
            if gold_master_v2 and sector_period_key in sector_entries_per_15m:
                reject(signal, "MAX_ONE_ENTRY_PER_SECTOR_PER_15M",
                       sector_index_symbol=sector_index_key,
                       period_start_timestamp=int(ts // 900) * 900)
                continue
            if any(ts not in indexes[p["symbol"]] for p in open_trades):
                reject(signal, "OPEN_POSITION_CURRENT_BAR_UNAVAILABLE", execution_timestamp=ts)
                continue
            if account_equity <= 0:
                reject(signal,"PAPER_ACCOUNT_EQUITY_DEPLETED",
                       account_equity=str(account_equity))
                continue
            if unresolved_overnight:
                reason = ("UNRESOLVED_POSITION_MARKET_DATA_GAP"
                          if any(p.get("reason") == "MISSING_VERIFIED_POSITION_BAR"
                                 for p in unresolved_overnight)
                          else "UNRESOLVED_PRIOR_SESSION_POSITION")
                reject(signal,reason)
                continue
            if not gold_master_v2 and governance["peak_drawdown_active"]:
                reject(signal,"PAPER_PEAK_DRAWDOWN_LIMIT_REACHED",
                       peak_equity=str(governance["peak_equity"]),
                       current_equity=str(governance["account_marked_equity"]),
                       drawdown_pct=str(governance["peak_drawdown_pct"]),
                       limit_pct=str(max_peak_drawdown_pct))
                continue
            if not gold_master_v2 and governance["week_key"] in weekly_halted:
                reject(signal,"WEEKLY_LOSS_LIMIT_REACHED",
                       weekly_loss_pct=str(governance["weekly_loss_pct"]),
                       limit_pct=str(weekly_loss_limit_pct))
                continue
            if governance["daily_realized_r_halt"]:
                reject(signal, "DAILY_REALIZED_LOSS_KILL_SWITCH",
                       daily_realized_r=str(governance["daily_realized_r"]), limit="-3.0R")
                continue
            if governance["consecutive_loss_halt"]:
                reject(signal,"THREE_CONSECUTIVE_LOSSES",
                       consecutive_losses=governance["consecutive_losses"],
                       limit=3 if gold_master_v2 else MAX_CONSECUTIVE_LOSSES,
                       scope="NSE_SESSION", session_date=day)
                continue
            if enforce_slot_limit and len(open_trades)>=max_slots:
                # Preserve the exact occupancy snapshot that denied this entry.
                # Entries are decided at the next bar open, before that bar's
                # OHLC exits are knowable; positions exiting later in this bar
                # cannot retroactively release a slot for this opening decision.
                occupying_positions = sorted(
                    open_trades,
                    key=lambda position: (
                        int(position.get("entry_timestamp", 0)),
                        str(position.get("symbol", "")),
                    ),
                )
                reject(
                    signal,
                    "MAX_OPEN_POSITIONS",
                    open_position_count=len(occupying_positions),
                    max_open_positions=max_slots,
                    open_positions_at_decision=[
                        {
                            "symbol": position.get("symbol"),
                            "side": position.get("side"),
                            "entry_timestamp": position.get("entry_timestamp"),
                            "session_date": position.get("session_date"),
                            "quantity": position.get("qty"),
                            "entry_price": position.get("entry"),
                            "stop_price": position.get("stop"),
                        }
                        for position in occupying_positions
                    ],
                    slot_decision_timestamp=ts,
                    slot_decision_time_ist=datetime.fromtimestamp(
                        ts, timezone.utc
                    ).astimezone(IST).isoformat(),
                    slot_release_semantics="EXITS_DURING_THIS_BAR_RELEASE_SLOTS_FOR_NEXT_BAR_OPEN",
                )
                continue
            if not gold_master_v2 and enforce_daily_loss_count and daily_losses[day]>=max_daily_losses:
                reject(signal,"MAX_DAILY_LOSSES_REACHED")
                continue
            session_pnl = daily_net[day] + unrealized_net_pnl(day)
            if not gold_master_v2 and session_pnl<=-daily_start_equity[day]*daily_loss_fraction:
                reject(signal,"DAILY_NET_LOSS_LIMIT_REACHED",
                       realized_net_pnl=str(daily_net[day]),
                       unrealized_net_pnl=str(unrealized_net_pnl(day)))
                continue
            # The signal is available when its trigger candle closes.
            # ts is the next execution candle's start and therefore the
            # trigger-close timestamp; bar_end would shift this gate by 5 minutes.
            entry_time=datetime.fromtimestamp(ts,timezone.utc).astimezone(IST).time().replace(tzinfo=None)
            permitted_windows = active_entry_windows_by_date.get(
                day,
                ENTRY_WINDOWS if active_entry_windows is None else active_entry_windows,
            )
            if not any(start<=entry_time<end for start,end in permitted_windows):
                reject(signal,"OUTSIDE_ENTRY_WINDOW",execution_time=entry_time.isoformat())
                continue
            symbol=signal["symbol"]
            if symbol not in indexes:
                reject(signal,"SYMBOL_CANDLES_UNAVAILABLE")
                continue
            if not gold_master_v2 and symbol in traded_symbols[day]:
                reject(signal,"SYMBOL_ALREADY_TRADED_TODAY")
                continue
            side=signal.get("side")
            if side not in {"LONG","SHORT"}:
                reject(signal,"INVALID_SIGNAL_SIDE")
                continue
            candle=indexes[symbol][ts]
            reference=dec(signal["entry"]);stop=dec(signal["stop"])
            # Signal is known only after its trigger candle closes. Execute at the
            # next candle open with adverse entry slippage, never at the trigger close.
            raw_open=dec(candle["open"])
            tick_size=signal.get("tick_size")
            if tick_size is None:
                reject(signal,"INSTRUMENT_TICK_SIZE_UNAVAILABLE")
                continue
            try:
                tick=dec(tick_size)
                if (not tick.is_finite() or tick<=0
                        or raw_open%tick!=0 or stop%tick!=0):
                    reject(signal,"HISTORICAL_ENTRY_OR_STOP_NOT_TICK_ALIGNED",
                           tick_size=str(tick_size),raw_open=str(raw_open),
                           stop=str(stop))
                    continue
                adverse_raw_entry=raw_open+slippage if side=="LONG" else raw_open-slippage
                entry=_round_historical_entry_price(adverse_raw_entry,tick,side)
            except (ArithmeticError,TypeError,ValueError):
                reject(signal,"HISTORICAL_ENTRY_TICK_VALIDATION_FAILED",
                       tick_size=str(tick_size))
                continue
            if entry<=0 or stop<=0 or entry==stop:
                reject(signal,"INVALID_ENTRY_OR_STOP")
                continue
            if (side=="LONG" and not stop<entry) or (side=="SHORT" and not entry<stop):
                reject(signal,"INVALID_STOP_DIRECTION")
                continue
            stop_distance=abs(entry-stop)
            try:
                atr14=dec(signal.get("atr14"))
                if gold_master_v2:
                    minimum_stop_distance = atr14
                    maximum_stop_distance = Decimal("1.80") * atr14
                else:
                    minimum_stop_distance=max(
                        atr14,entry*MINIMUM_STOP_DISTANCE_PCT/Decimal("100")
                    )
                    maximum_stop_distance=entry*MAX_STOP_DISTANCE_PCT/Decimal("100")
                if (not atr14.is_finite() or atr14<=0
                        or minimum_stop_distance>maximum_stop_distance):
                    raise ValueError("ATR_OR_STOP_DISTANCE_POLICY_INVALID")
            except (ArithmeticError,TypeError,ValueError):
                reject(signal,"ATR14_UNAVAILABLE_FOR_EXECUTABLE_STOP_VALIDATION")
                continue
            if stop_distance<minimum_stop_distance or stop_distance>maximum_stop_distance:
                reject(signal,"EXECUTABLE_STOP_DISTANCE_OUTSIDE_POLICY",
                       stop_distance=str(stop_distance),
                       minimum_stop_distance=str(minimum_stop_distance),
                       maximum_stop_distance=str(maximum_stop_distance),
                       atr14=str(atr14))
                continue
            stop_distance_pct=stop_distance/entry*100
            if gold_master_v2:
                # Exact v2.0 quantity: risk-budget ceiling and 4x slot-margin ceiling.
                risk_budget = account_equity * risk_fraction
                if stop_distance <= 0 or risk_budget <= 0:
                    reject(signal, "INVALID_DYNAMIC_RISK_OR_STOP_DISTANCE",
                           execution_timestamp=ts, risk_budget=str(risk_budget))
                    continue
                risk_limited_qty = int(
                    (risk_budget / stop_distance).to_integral_value(rounding=ROUND_FLOOR)
                )
                slot_count = max(1, int(effective_position_count))
                slot_capital = account_equity / Decimal(slot_count)
                margin_budget = slot_capital
                margin_limited_qty = int(
                    (slot_capital * Decimal("4.0") / entry).to_integral_value(rounding=ROUND_FLOOR)
                )
                qty = min(risk_limited_qty, margin_limited_qty)
                participation_limited_qty = qty
                quantity_limit_candidates = {
                    "DYNAMIC_RISK": risk_limited_qty,
                    "SLOT_4X_MARGIN": margin_limited_qty,
                }
                quantity_limiting_constraint = "+".join(
                    name for name, limit in quantity_limit_candidates.items()
                    if limit == qty
                )
                if qty < 10:
                    reject(signal, "ANTI_DUST_MINIMUM_10_SHARES_NOT_MET",
                           quantity=qty, risk_limited_quantity=risk_limited_qty,
                           margin_limited_quantity=margin_limited_qty)
                    continue
                gross_notional = entry * Decimal(qty)
                if gross_notional < Decimal("25000"):
                    reject(signal, "ANTI_DUST_MINIMUM_NOTIONAL_NOT_MET",
                           gross_notional=str(gross_notional), minimum_notional="25000",
                           quantity=qty)
                    continue
                proposed_stop_risk = stop_distance * Decimal(qty)
                minimum_actual_risk = max(Decimal("250"), Decimal("0.35") * risk_budget)
                if proposed_stop_risk < minimum_actual_risk:
                    reject(signal, "ANTI_DUST_MINIMUM_ACTUAL_RISK_NOT_MET",
                           actual_risk=str(proposed_stop_risk),
                           minimum_actual_risk=str(minimum_actual_risk),
                           dynamic_risk_inr=str(risk_budget))
                    continue
                estimated_round_trip_cost, estimated_cost_breakdown = round_trip_cost(
                    entry, stop, qty, side, fixed, Decimal(0)
                )
                cost_to_r_pct = (
                    estimated_round_trip_cost / proposed_stop_risk * Decimal(100)
                    if proposed_stop_risk > 0 else Decimal("Infinity")
                )
                if cost_to_r_pct > Decimal("12"):
                    reject(signal, "COST_TO_R_EXCEEDS_12_PERCENT",
                           estimated_round_trip_cost=str(estimated_round_trip_cost),
                           actual_stop_risk=str(proposed_stop_risk),
                           cost_to_r_pct=str(cost_to_r_pct), limit_pct="12")
                    continue
                committed_margin = sum(
                    (
                        dec(position["entry"]) * Decimal(position["qty"]) / Decimal("4.0")
                        for position in open_trades
                    ),
                    Decimal(0),
                )
                available_cash = account_equity - committed_margin * Decimal("1.05")
                required_cash = (gross_notional / Decimal("4.0")) * Decimal("1.05")
                if available_cash < required_cash:
                    reject(signal, "AVAILABLE_CASH_BELOW_105_PERCENT_OF_4X_MARGIN",
                           available_cash=str(available_cash),
                           required_cash=str(required_cash),
                           committed_margin=str(committed_margin),
                           proposed_margin=str(gross_notional / Decimal("4.0")))
                    continue
                risk_budget_utilization_pct = (
                    proposed_stop_risk / risk_budget * Decimal(100)
                )
                trigger_bar = indexes[symbol][signal["_signal_timestamp"]]
                trigger_volume = dec(trigger_bar.get("volume", 0))
                cash_margin_capacity = account_equity
                margin_reserved = gross_notional / Decimal("4.0")
                total_margin_reserved_after_entry = committed_margin + margin_reserved
                margin_utilization_pct = (
                    total_margin_reserved_after_entry / cash_margin_capacity * Decimal(100)
                    if cash_margin_capacity > 0 else Decimal(0)
                )
                existing_stop_risk = sum(
                    (
                        max(
                            Decimal(0),
                            dec(position["entry"]) - dec(position["stop"])
                            if position["side"] == "LONG"
                            else dec(position["stop"]) - dec(position["entry"]),
                        ) * Decimal(position["qty"])
                        for position in open_trades
                    ),
                    Decimal(0),
                )
                active_stop_risk_cap = account_equity * global_active_stop_risk_pct / Decimal(100)
                if existing_stop_risk + proposed_stop_risk > active_stop_risk_cap:
                    reject(
                        signal, "GLOBAL_ACTIVE_STOP_RISK_LIMIT",
                        execution_timestamp=ts,
                        existing_active_stop_risk=str(existing_stop_risk),
                        proposed_stop_risk=str(proposed_stop_risk),
                        active_stop_risk_cap=str(active_stop_risk_cap),
                    )
                    continue
                modeled_stop_fill = stop
                slot_capital_inr = slot_capital
                cash_available_at_entry = available_cash
                cash_required_for_entry = required_cash
                expected_cost_to_stop = estimated_round_trip_cost
                expected_cost_breakdown_to_stop = estimated_cost_breakdown
            else:
                # Enforce the configured minimum and maximum stop-distance
                # percentages before sizing; position sizing and aggregate
                # stop-risk limits provide the additional risk controls.
                risk_budget=account_equity*risk_fraction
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
                    candidate_stop_risk, _, _ = _historical_stop_risk(
                        entry,stop,candidate_qty,side,tick,fixed,slippage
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
                quantity_limit_candidates = {
                    "RISK": risk_limited_qty,
                    "MARGIN": margin_limited_qty,
                    "PARTICIPATION": participation_limited_qty,
                }
                quantity_limiting_constraint = "+".join(
                    name for name, limit in quantity_limit_candidates.items()
                    if limit == qty
                )
                if qty<1:
                    reject(signal,"POSITION_SIZE_ZERO_AFTER_RISK_MARGIN_AND_PARTICIPATION_CAPS",
                           execution_timestamp=ts,risk_budget=str(risk_budget),
                           margin_budget=str(margin_budget),leverage=str(leverage),
                           trigger_bar_volume=str(trigger_volume),
                           participation_cap_pct=str(participation_cap),
                           entry_price=str(entry),stop_distance=str(stop_distance))
                    continue
                proposed_stop_risk, modeled_stop_fill, _ = _historical_stop_risk(
                    entry,stop,qty,side,tick,fixed,slippage
                )
                risk_budget_utilization_pct = (
                    proposed_stop_risk / risk_budget * Decimal(100) if risk_budget > 0 else Decimal(0)
                )
                # Apply the floor only to the final quantity after every sizing cap.
                # Never enlarge a position to satisfy the floor; reject undersized
                # positions while preserving the configured per-trade risk ceiling.
                if risk_budget_utilization_pct < MINIMUM_RISK_UTILIZATION_PCT:
                    reject(
                        signal,
                        "MINIMUM_RISK_UTILIZATION_FLOOR_NOT_MET",
                        execution_timestamp=ts,
                        minimum_risk_utilization_pct=str(MINIMUM_RISK_UTILIZATION_PCT),
                        actual_risk_utilization_pct=str(risk_budget_utilization_pct),
                        proposed_stop_risk=str(proposed_stop_risk),
                        risk_budget=str(risk_budget),
                        final_quantity=qty,
                        risk_limited_quantity=risk_limited_qty,
                        margin_limited_quantity=margin_limited_qty,
                        participation_limited_quantity=participation_limited_qty,
                        quantity_limiting_constraint=quantity_limiting_constraint,
                    )
                    continue
                cash_margin_capacity = account_equity * cash_cap
                margin_reserved = entry * Decimal(qty) / leverage
                total_margin_reserved_after_entry = committed_margin + margin_reserved
                margin_utilization_pct = (
                    total_margin_reserved_after_entry / cash_margin_capacity * Decimal(100)
                    if cash_margin_capacity > 0 else Decimal(0)
                )
                existing_stop_risk=Decimal(0)
                for position in open_trades:
                    p_entry=dec(position["entry"]); p_stop=dec(position["stop"])
                    p_qty=Decimal(position["qty"])
                    residual=max(Decimal(0),p_entry-p_stop) if position["side"]=="LONG" else max(Decimal(0),p_stop-p_entry)
                    if residual<=0:
                        residual=dec(position["one_r"])*RESIDUAL_STOP_RISK_FALLBACK_R
                    effective_risk_stop=(
                        p_entry-residual if position["side"]=="LONG" else p_entry+residual
                    )
                    existing_position_risk, _, _ = _historical_stop_risk(
                        p_entry,effective_risk_stop,int(p_qty),position["side"],
                        dec(position["tick_size"]),fixed,slippage
                    )
                    existing_stop_risk += existing_position_risk
                active_stop_risk_cap=account_equity*global_active_stop_risk_pct/100
                if existing_stop_risk+proposed_stop_risk>active_stop_risk_cap:
                    reject(signal,"GLOBAL_ACTIVE_STOP_RISK_LIMIT",execution_timestamp=ts,
                           existing_active_stop_risk=str(existing_stop_risk),
                           proposed_stop_risk=str(proposed_stop_risk),
                           active_stop_risk_cap=str(active_stop_risk_cap))
                    continue
            if gold_master_v2:
                atr_multiplier, atr_multiplier_basis = None, "GOLD_MASTER_V2_PEAK_R_LADDER"
            else:
                atr_multiplier, atr_multiplier_basis = _historical_atr_trail_multiplier(
                    signal.get("adx14")
                )
            position={
                "symbol":symbol,"side":side,"entry":str(entry),
                "entry_reference_price":str(raw_open),
                "entry_execution_slippage_cost":str(abs(entry-raw_open)*Decimal(qty)),
                "stop":str(stop),
                "initial_stop":str(stop),"one_r":str(abs(entry-stop)),
                "tick_size":signal.get("tick_size"),
                "peak_r":"0","mfe_r":"0","mae_r":"0","time_in_r_buckets":{},
                "bars_in_trade":0,"pending_exit_reason":None,
                "pullback_swing_low":signal.get("pullback_swing_low"),
                "pullback_swing_high":signal.get("pullback_swing_high"),
                "sector_index_symbol":signal.get("sector_index_symbol"),
                "priority_score":signal.get("priority_score"),
                "intraday_alpha":signal.get("intraday_alpha"),
                "rvol":signal.get("rvol"),
                "gold_master_version":"2.0" if gold_master_v2 else None,
                "peak_favorable_price":str(entry),
                "breakeven_stop":None,"trailing_stage":"STRUCTURAL",
                "atr_trail_multiplier":str(atr_multiplier),
                "atr_trail_multiplier_basis":atr_multiplier_basis,
                "atr_trail_adx_at_entry":signal.get("adx14"),
                "stop_history":[{"timestamp":ts,"price":str(stop),"kind":"INITIAL"}],
                "qty":qty,"entry_timestamp":ts,"signal_timestamp":signal["_signal_timestamp"],
                "entry_reference":str(reference),"session_date":day,"regime_proxy":signal.get("regime_proxy","UNCLASSIFIED"),
                "market_regime":signal.get("market_regime",signal.get("regime_proxy","UNCLASSIFIED")),
                "daily_regime_proxy":signal.get("daily_regime_proxy"),
                "indicator_validation_status":(signal.get("indicator_validation") or {}).get("status"),
                "decision_validation_status":(signal.get("decision_validation") or {}).get("status"),
                "entry_parameter_snapshot":signal.get("entry_parameter_snapshot"),
                "entry_decision_evidence":{
                    "score":signal.get("score"),
                    "minimum_score_required":signal.get("minimum_score_required"),
                    "atr14":signal.get("atr14"),
                    "market_regime":signal.get("market_regime",signal.get("regime_proxy")),
                    "daily_regime_proxy":signal.get("daily_regime_proxy"),
                    "regime_confirmations":signal.get("regime_confirmations"),
                    "breadth_pct":signal.get("breadth_pct"),
                    "india_vix":signal.get("india_vix"),
                    "tod_rvol":signal.get("tod_rvol"),
                    "liquidity_score":signal.get("liquidity_score"),
                    "adr_score":signal.get("adr_score"),
                    "candidate_composite_score":signal.get("candidate_composite_score"),
                    "signal_reason":signal.get("signal_reason"),
                    "indicator_validation":signal.get("indicator_validation"),
                    "decision_validation":signal.get("decision_validation"),
                },
                "simultaneous_signal_rank":signal.get("simultaneous_signal_rank"),
                "candidate_composite_score":signal.get("candidate_composite_score"),
                "tod_rvol":signal.get("tod_rvol"),
                "minimum_score_required":signal.get("minimum_score_required"),
                "breadth_pct":signal.get("breadth_pct"),
                "india_vix":signal.get("india_vix"),
                "risk_per_trade_pct_applied":str(dec(risk_pct)),
                "slot_capital_inr":str(slot_capital_inr) if gold_master_v2 else None,
                "cash_available_at_entry":str(cash_available_at_entry) if gold_master_v2 else None,
                "cash_required_for_entry":str(cash_required_for_entry) if gold_master_v2 else None,
                "expected_cost_to_stop":str(expected_cost_to_stop) if gold_master_v2 else None,
                "expected_cost_breakdown_to_stop":expected_cost_breakdown_to_stop if gold_master_v2 else None,
                "cost_to_r_pct_at_entry":str(cost_to_r_pct) if gold_master_v2 else None,
                "risk_budget":str(risk_budget),
                "risk_equity_basis":str(account_equity),
                "risk_budget_utilization_pct":str(risk_budget_utilization_pct),
                "risk_limited_quantity":risk_limited_qty,
                "margin_limited_quantity":margin_limited_qty,
                "participation_limited_quantity":(
                    None if gold_master_v2 else participation_limited_qty
                ),
                "final_quantity":qty,
                "quantity_limiting_constraint":quantity_limiting_constraint,
                "stop_distance_rupees":str(stop_distance),
                "stop_distance_pct":str(stop_distance_pct),
                "atr14_at_signal":str(atr14),
                "minimum_stop_distance_at_execution":str(minimum_stop_distance),
                "trigger_bar_volume":str(trigger_volume),
                "participation_cap_pct":None if gold_master_v2 else str(participation_cap),
                "daily_loss_limit_pct_applied":None if gold_master_v2 else str(dec(daily_loss_limit_pct)),
                "mis_leverage_factor":str(leverage),
                "cash_utilization_cap_pct":None if gold_master_v2 else str(cash_cap*100),
                "margin_budget":str(margin_budget),
                "margin_reserved":str(margin_reserved),
                "committed_margin_before_entry":str(committed_margin),
                "total_margin_reserved_after_entry":str(total_margin_reserved_after_entry),
                "margin_utilization_pct":str(margin_utilization_pct),
                "existing_active_stop_risk":str(existing_stop_risk),
                "aggregate_active_stop_risk_after_entry":str(existing_stop_risk+proposed_stop_risk),
                "aggregate_active_stop_risk_cap":str(active_stop_risk_cap),
                "estimated_stop_risk":str(proposed_stop_risk),
                "modeled_adverse_stop_fill":str(modeled_stop_fill)}
            open_trades.append(position)
            if gold_master_v2:
                entries_this_bar += 1
                sector_entries_per_15m.add(sector_period_key)
            max_observed_open_positions=max(
                max_observed_open_positions, len(open_trades)
            )
            if not gold_master_v2:
                traded_symbols[day].add(symbol)
            entered_signals+=1

        # After all open-time entries are decided, evaluate the bar's OHLC
        # movement for existing and newly opened positions exactly once.
        for p in list(open_trades):
            c=indexes[p["symbol"]].get(ts)
            if not c:continue
            p["last_processed_bar_timestamp"] = ts
            hi,lo=dec(c["high"]),dec(c["low"])
            entry_for_excursion=dec(p["entry"]);risk_for_excursion=dec(p["one_r"])
            stop=dec(p["stop"])
            stop_hit=lo<=stop if p["side"]=="LONG" else hi>=stop
            if stop_hit:
                raw_open=dec(c["open"])
                raw_stop_exit=min(stop,raw_open) if p["side"]=="LONG" else max(stop,raw_open)
                px=_round_historical_protective_stop(
                    raw_stop_exit-slippage if p["side"]=="LONG" else raw_stop_exit+slippage,
                    p.get("tick_size"),p["side"]
                )
                gross=(raw_stop_exit-dec(p["entry"]))*p["qty"]*(1 if p["side"]=="LONG" else -1)
                execution_slippage_cost=abs(raw_stop_exit-px)*Decimal(p["qty"])
                base_costs, charge_breakdown = round_trip_cost(
                    dec(p["entry"]),px,p["qty"],p["side"],fixed,Decimal("0")
                )
                costs=base_costs+execution_slippage_cost
                net=gross-costs;equity+=net;daily_net[day]+=net
                if net<0:daily_losses[day]+=1
                # OHLC cannot establish whether the favourable extreme occurred
                # before or after this stop. Under the stop-first ambiguity rule,
                # do not credit exit-bar MFE; record MAE at the actual stop result.
                realised_exit_r=net/(risk_for_excursion*Decimal(p["qty"]))
                p["mae_r"]=str(min(dec(p.get("mae_r","0")),realised_exit_r))
                closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(px),"exit_reference_price":str(raw_stop_exit),"exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                    "costs":str(costs),"execution_slippage_cost":str(execution_slippage_cost),
                    "exit_execution_slippage_cost":str(execution_slippage_cost),
                    "charge_breakdown":charge_breakdown,"net_pnl":str(net),"exit_reason":"STOP"})
                closed_by_session[day][int(bar_end.timestamp())].append(closed[-1])
                closed_trade_revision += 1
                open_trades.remove(p)
                continue

            # Only positions that survive this bar's stop check can claim the
            # full bar's favourable/adverse extremes as observed excursions.
            favorable_extreme=hi if p["side"]=="LONG" else lo
            adverse_extreme=lo if p["side"]=="LONG" else hi
            favorable_move=(favorable_extreme-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-favorable_extreme)
            adverse_move=(adverse_extreme-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-adverse_extreme)
            favorable_cost=round_trip_cost(entry_for_excursion,favorable_extreme,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            adverse_cost=round_trip_cost(entry_for_excursion,adverse_extreme,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            p["mfe_r"]=str(max(dec(p.get("mfe_r","0")),max(Decimal(0),(favorable_move-favorable_cost)/risk_for_excursion)))
            p["mae_r"]=str(min(dec(p.get("mae_r","0")),min(Decimal(0),(adverse_move-adverse_cost)/risk_for_excursion)))
            close_price=dec(c["close"])
            close_move=(close_price-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-close_price)
            close_cost=round_trip_cost(entry_for_excursion,close_price,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"])
            close_r=(close_move-close_cost)/risk_for_excursion
            bucket=bucket_for_r(close_r)

            favorable=hi if p["side"]=="LONG" else lo
            move=(favorable-entry_for_excursion) if p["side"]=="LONG" else (entry_for_excursion-favorable)
            friction=(round_trip_cost(entry_for_excursion,favorable,p["qty"],p["side"],fixed,slippage)[0]/Decimal(p["qty"]))
            net_peak=(max(Decimal(0), move/risk_for_excursion) if gold_master_v2
                      else max(Decimal(0),(move-friction)/risk_for_excursion))
            p["peak_r"]=max(dec(p["peak_r"]),net_peak)
            previous_favorable_peak=dec(p.get("peak_favorable_price",p["entry"]))
            favorable_peak=(
                max(previous_favorable_peak,hi) if p["side"]=="LONG"
                else min(previous_favorable_peak,lo)
            )
            p["peak_favorable_price"]=str(favorable_peak)

            if gold_master_v2:
                peak_r = dec(p["peak_r"])
                if peak_r < Decimal("0.85"):
                    protected_r = Decimal("-1.00")
                elif peak_r < Decimal("1.20"):
                    protected_r = Decimal("-0.35")
                elif peak_r < Decimal("1.55"):
                    protected_r = Decimal("0.10")
                elif peak_r < Decimal("2.00"):
                    protected_r = Decimal("1.00")
                elif peak_r < Decimal("2.50"):
                    protected_r = Decimal("1.55")
                elif peak_r < Decimal("3.00"):
                    protected_r = Decimal("2.05")
                else:
                    protected_r = peak_r - Decimal("0.45")
                raw_candidate = (
                    entry_for_excursion + protected_r * risk_for_excursion
                    if p["side"] == "LONG"
                    else entry_for_excursion - protected_r * risk_for_excursion
                )
                trailing_tick = Decimal("0.05")
                trailing_rounding = (
                    ROUND_FLOOR if p["side"] == "LONG" else ROUND_CEILING
                )
                candidate = (
                    (dec(raw_candidate) / trailing_tick).to_integral_value(
                        rounding=trailing_rounding
                    ) * trailing_tick
                )
                old_stop = dec(p["stop"])
                improvement = (
                    candidate - old_stop if p["side"] == "LONG"
                    else old_stop - candidate
                )
                minimum_step = max(
                    Decimal("0.25") * risk_for_excursion, Decimal("0.15")
                )
                tightens = (
                    candidate > old_stop if p["side"] == "LONG"
                    else candidate < old_stop
                )
                if (
                    tightens and improvement >= minimum_step
                    and bar_end.time().replace(tzinfo=None) < effective_eod_cutoff
                ):
                    p["stop"] = str(candidate)
                    p["trailing_stage"] = f"PEAK_R_PROTECT_{protected_r}"
                    p.setdefault("stop_history", []).append({
                        "timestamp": ts,
                        "effective_from_timestamp": ts + FIVE_MINUTE_INTERVAL_SECONDS,
                        "price": str(candidate),
                        "kind": "PEAK_R_LADDER",
                        "activation": "NEXT_5M_BAR",
                        "peak_r": str(peak_r),
                        "protected_r": str(protected_r),
                        "minimum_improvement_points": str(minimum_step),
                    })
                p["bars_in_trade"] = int(p.get("bars_in_trade", 0)) + 1
                close_for_early_exit = dec(c["close"])
                close_move_for_early_exit = (
                    close_for_early_exit - entry_for_excursion
                    if p["side"] == "LONG"
                    else entry_for_excursion - close_for_early_exit
                )
                close_r_gross = close_move_for_early_exit / risk_for_excursion
                if (
                    peak_r < Decimal("1.20")
                    and bar_end.time().replace(tzinfo=None) < effective_eod_cutoff
                ):
                    swing_low = _d(p.get("pullback_swing_low"))
                    swing_high = _d(p.get("pullback_swing_high"))
                    structural_kill = (
                        swing_low is not None and close_for_early_exit < swing_low
                        if p["side"] == "LONG" else
                        swing_high is not None and close_for_early_exit > swing_high
                    )
                    stagnation_kill = (
                        int(p["bars_in_trade"]) >= 4
                        and peak_r < Decimal("0.40")
                        and close_r_gross < Decimal("-0.15")
                    )
                    if structural_kill:
                        p["pending_exit_reason"] = "POST_ENTRY_STRUCTURAL_CLOSE_KILL"
                        p["pending_exit_signal_timestamp"] = ts
                    elif stagnation_kill:
                        p["pending_exit_reason"] = "FOUR_BAR_STAGNATION_EXIT"
                        p["pending_exit_signal_timestamp"] = ts
            else:
                # Stage 2: require a completed-bar CLOSE at net +0.85R before
                # protecting the trade at cost-inclusive breakeven. The stop is
                # modeled against charges, fixed adjustment and adverse exit
                # slippage, then becomes active only on the next 5m bar.
                if (p.get("breakeven_stop") is None
                        and close_r >= HISTORICAL_BREAKEVEN_TRIGGER_R
                        and bar_end.time().replace(tzinfo=None)<effective_eod_cutoff):
                    breakeven = _historical_cost_aware_breakeven_stop(
                        entry_for_excursion, p["qty"], p["side"], p["tick_size"],
                        fixed, slippage,
                    )
                    if breakeven is not None:
                        candidate=breakeven["stop_price"]
                        old=dec(p["stop"])
                        candidate_tightens=(
                            candidate>old if p["side"]=="LONG" else candidate<old
                        )
                        if candidate_tightens:
                            p["stop"]=str(candidate)
                            p["breakeven_stop"]=str(candidate)
                            p["trailing_stage"]="BREAKEVEN"
                            p.setdefault("stop_history", []).append({
                                "timestamp":ts,
                                "effective_from_timestamp":ts+FIVE_MINUTE_INTERVAL_SECONDS,
                                "price":str(candidate),
                                "kind":"BREAKEVEN",
                                "activation":"NEXT_5M_BAR",
                                "trigger_close_net_r":str(close_r),
                                "modeled_exit_fill":str(breakeven["modeled_exit_fill"]),
                                "modeled_net_pnl":str(breakeven["modeled_net_pnl"]),
                            })
    
                # Stage 3: after cost-aware breakeven is secured and lifetime net peak
                # reaches +1.5R, apply Wilder ATR(14) using the multiplier fixed
                # from the signal's entry-time 15m ADX. The multiplier never changes
                # during the trade; only the protective stop ratchets tighter.
                breakeven_stop=p.get("breakeven_stop")
                current_atr=atr_by_symbol.get(p["symbol"],{}).get(ts)
                if (breakeven_stop is not None
                        and dec(p["peak_r"]) >= HISTORICAL_ATR_TRAIL_ACTIVATION_R
                        and current_atr is not None and current_atr.is_finite()
                        and current_atr>0
                        and bar_end.time().replace(tzinfo=None)<effective_eod_cutoff):
                    multiplier=dec(p["atr_trail_multiplier"])
                    raw_candidate=(
                        favorable_peak-current_atr*multiplier
                        if p["side"]=="LONG"
                        else favorable_peak+current_atr*multiplier
                    )
                    # Once cost-aware breakeven is reached, ATR trailing may
                    # never move the stop back into a modeled net-loss region.
                    floor=dec(breakeven_stop)
                    if p["side"]=="LONG":
                        raw_candidate=max(raw_candidate,floor)
                    else:
                        raw_candidate=min(raw_candidate,floor)
                    candidate=_round_historical_protective_stop(
                        raw_candidate,p.get("tick_size"),p["side"]
                    )
                    old=dec(p["stop"])
                    improvement=candidate-old if p["side"]=="LONG" else old-candidate
                    minimum_step=max(
                        risk_for_excursion*TRAILING_STOP_MINIMUM_IMPROVEMENT_R,
                        TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS,
                    )
                    candidate_tightens=candidate>old if p["side"]=="LONG" else candidate<old
                    # A candidate from this completed bar is never tested against
                    # the same bar's earlier OHLC range.
                    if candidate_tightens and improvement>=minimum_step:
                        p["stop"]=str(candidate)
                        p["trailing_stage"]="ATR_TRAIL"
                        p.setdefault("stop_history", []).append({
                            "timestamp":ts,
                            "effective_from_timestamp":ts+FIVE_MINUTE_INTERVAL_SECONDS,
                            "price":str(candidate),
                            "kind":"ATR_TRAIL",
                            "activation":"NEXT_5M_BAR",
                            "atr14":str(current_atr),
                            "atr_multiplier":str(multiplier),
                            "atr_multiplier_basis":p.get("atr_trail_multiplier_basis"),
                            "adx14_at_entry":p.get("atr_trail_adx_at_entry"),
                            "favorable_peak_price":str(favorable_peak),
                            "peak_net_r":str(p["peak_r"]),
                        })
                if p in open_trades and bar_end.time().replace(tzinfo=None)>=effective_eod_cutoff:
                    buckets=p.setdefault("time_in_r_buckets",{})
                    buckets[bucket]=round(float(buckets.get(bucket,0.0))+float(FIVE_MINUTE_INTERVAL_SECONDS),3)
                    entry=dec(p["entry"])
                    raw_exit_reference=dec(c["close"])
                    px=_round_historical_protective_stop(
                        raw_exit_reference-slippage if p["side"]=="LONG" else raw_exit_reference+slippage,
                        p.get("tick_size"),p["side"]
                    )
                    gross=(raw_exit_reference-entry)*p["qty"]*(1 if p["side"]=="LONG" else -1)
                    execution_slippage_cost=abs(raw_exit_reference-px)*Decimal(p["qty"])
                    base_costs, charge_breakdown = round_trip_cost(
                        entry,px,p["qty"],p["side"],fixed,Decimal("0")
                    )
                    costs=base_costs+execution_slippage_cost
                    net=gross-costs;equity+=net;daily_net[day]+=net
                    if net<0:daily_losses[day]+=1
                    # Include the actual adverse EOD fill in MAE when slippage makes
                    # it worse than the candle's observed low/high extreme.
                    realised_exit_r=net/(dec(p["one_r"])*Decimal(p["qty"]))
                    p["mae_r"]=str(min(dec(p.get("mae_r","0")),realised_exit_r))
                    closed.append({**p,**exit_excursion_metrics(p,net),"exit":str(px),
                        "exit_reference_price":str(raw_exit_reference),
                        "exit_timestamp":int(bar_end.timestamp()),"exit_bar_start_timestamp":ts,"exit_bar_end_timestamp":int(bar_end.timestamp()),"exit_time_precision":"FIVE_MINUTE_BAR_INTERVAL","gross_pnl":str(gross),
                        "costs":str(costs),"execution_slippage_cost":str(execution_slippage_cost),
                        "exit_execution_slippage_cost":str(execution_slippage_cost),
                        "charge_breakdown":charge_breakdown,"net_pnl":str(net),
                        "exit_reason":"EOD_SQUARE_OFF"})
                    closed_by_session[day][int(bar_end.timestamp())].append(closed[-1])
                    closed_trade_revision += 1
                    open_trades.remove(p)
            if p in open_trades:
                buckets=p.setdefault("time_in_r_buckets",{})
                buckets[bucket]=round(float(buckets.get(bucket,0.0))+float(FIVE_MINUTE_INTERVAL_SECONDS),3)
        # Update marks only after every entry at this bar's open and every
        # structural-stop/trailing-stop/EOD decision using this bar's subsequent OHLC movement.
        for symbol, indexed in indexes.items():
            candle_at_time = indexed.get(ts)
            if candle_at_time is not None:
                last_observed_mark_by_symbol[symbol] = dec(candle_at_time["close"])
        open_unrealized = unrealized_net_pnl()
        marked_equity = equity + open_unrealized
        # Recompute risk state at the completed bar close for accurate weekly
        # halt and peak-drawdown reporting, including the final replay candle.
        # Entry decisions for this bar have already used the pre-bar snapshot.
        closing_governance = update_risk_governance(int(bar_end.timestamp()), bar_end)
        daily_session_pnl = daily_net[day] + unrealized_net_pnl(day)
        daily_loss_pct = (
            max(Decimal(0), -daily_session_pnl) / daily_start_equity[day] * Decimal(100)
            if daily_start_equity[day] > 0 else Decimal(0)
        )
        daily_loss_halted = (
            daily_session_pnl <= -daily_start_equity[day] * daily_loss_fraction
            if daily_start_equity[day] > 0 else True
        )
        equity_curve.append({"timestamp":ts,"bar_end_timestamp":int(bar_end.timestamp()),
            "equity":str(marked_equity),"realized_equity":str(equity),
            "unrealized_net_pnl":str(open_unrealized),
            "daily_net_pnl":str(daily_session_pnl),
            "daily_loss_pct":str(daily_loss_pct),
            "daily_loss_halted":None if gold_master_v2 else daily_loss_halted,
            "daily_loss_count_halted":None if gold_master_v2 else (enforce_daily_loss_count and daily_losses[day] >= max_daily_losses),
            "daily_realized_r":str(closing_governance["daily_realized_r"]) if gold_master_v2 else None,
            "daily_realized_r_halted":closing_governance["daily_realized_r_halt"] if gold_master_v2 else None,
            "open_positions":len(open_trades),
            "peak_drawdown_pct":str(closing_governance["peak_drawdown_pct"]),
            "peak_drawdown_active":None if gold_master_v2 else closing_governance["peak_drawdown_active"],
            "peak_drawdown_threshold_breached":closing_governance["peak_drawdown_threshold_breached"],
            "weekly_loss_pct":str(closing_governance["weekly_loss_pct"]),
            "weekly_loss_halted":None if gold_master_v2 else (closing_governance["week_key"] in weekly_halted),
            "consecutive_losses":closing_governance["consecutive_losses"],
            "consecutive_loss_halt":closing_governance["consecutive_loss_halt"]})
    # A replay can end before a verified EOD square-off candle exists. Preserve
    # the last in-sample mark and classify those positions as unresolved rather
    # than leaving them in the ordinary open-trade bucket.
    for position in list(open_trades):
        unresolved_overnight.append({
            **position,
            "mark_price": last_observed_mark_by_symbol.get(position["symbol"]),
            "reason": "NO_VERIFIED_EOD_EXIT_CANDLE_AT_END_OF_REPLAY",
            "mark_basis": "LAST_OBSERVED_CLOSE_IN_REPLAY",
        })
        open_trades.remove(position)
    wins=sum(1 for x in closed if dec(x["net_pnl"])>0)
    losses=sum(1 for x in closed if dec(x["net_pnl"])<0)
    breakeven_trades=sum(1 for x in closed if dec(x["net_pnl"])==0)
    exit_reason_breakdown=dict(sorted(
        (reason,sum(1 for trade in closed if str(trade.get("exit_reason") or "UNKNOWN")==reason))
        for reason in {str(trade.get("exit_reason") or "UNKNOWN") for trade in closed}
    ))
    gross_profit=sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])>0),Decimal(0))
    gross_loss=-sum((dec(x["net_pnl"]) for x in closed if dec(x["net_pnl"])<0),Decimal(0))
    peak=dec(starting_equity);max_dd=Decimal(0)
    for row in equity_curve:
        v=dec(row["equity"]);peak=max(peak,v)
        if peak>0:max_dd=max(max_dd,(peak-v)/peak*100)
    avg_win=gross_profit/Decimal(wins) if wins else Decimal(0)
    avg_loss=gross_loss/Decimal(losses) if losses else Decimal(0)
    expectancy=sum((dec(x["net_pnl"]) for x in closed),Decimal(0))/Decimal(len(closed)) if closed else Decimal(0)
    stop_exits=sum(1 for x in closed if x.get("exit_reason") in {"STOP","STOP_GAP_AT_OPEN","TRAILING_STOP_SAME_BAR","ENTRY_BAR_STOP"})
    breakeven_stop_exits=sum(
        1 for trade in closed if _final_active_stop_kind(trade)=="BREAKEVEN"
    )
    atr_trailing_stop_exits=sum(
        1 for trade in closed if _final_active_stop_kind(trade)=="ATR_TRAIL"
    )
    trailing_stop_exits=sum(
        1 for trade in closed
        if trade.get("exit_reason")=="TRAILING_STOP_SAME_BAR"
        or _final_active_stop_kind(trade) in {"BREAKEVEN","ATR_TRAIL","PEAK_R_LADDER"}
    )
    eod_exits=sum(1 for x in closed if x.get("exit_reason")=="EOD_SQUARE_OFF")
    # R is consistently measured against the original entry-to-initial-stop
    # price distance, matching trade-level realised_r and excursion analytics.
    r_values=[]
    for trade in closed:
        raw_r=trade.get("realised_r")
        if raw_r is None:
            continue
        try:
            parsed_r=dec(raw_r)
            if parsed_r.is_finite():
                r_values.append(parsed_r)
        except (TypeError,ValueError,ArithmeticError):
            continue
    expectancy_r=sum(r_values,Decimal(0))/Decimal(len(r_values)) if r_values else Decimal(0)
    # Keep a separate cost-inclusive planned-risk ratio for sizing/risk-budget
    # reconciliation; it is not the same denominator as the strategy's 1R.
    cost_inclusive_r_values=[]
    for trade in closed:
        try:
            planned_risk=dec(trade.get("estimated_stop_risk",0))
            net_result=dec(trade.get("net_pnl",0))
            if planned_risk.is_finite() and planned_risk>0 and net_result.is_finite():
                ratio = net_result / planned_risk
                if ratio.is_finite():
                    cost_inclusive_r_values.append(ratio)
        except (TypeError,ValueError,ArithmeticError):
            continue
    cost_inclusive_r_coverage_count=len(cost_inclusive_r_values)
    cost_inclusive_r_missing_count=max(0,len(closed)-cost_inclusive_r_coverage_count)
    expectancy_on_estimated_stop_risk=(
        sum(cost_inclusive_r_values,Decimal(0))/Decimal(len(cost_inclusive_r_values))
        if closed and cost_inclusive_r_missing_count==0 else None
    )
    gross_pnl_total=sum((dec(x.get("gross_pnl",0)) for x in closed),Decimal(0))
    total_estimated_costs=sum((dec(x.get("costs",0)) for x in closed),Decimal(0))
    entry_slippage_positions = closed + open_trades + unresolved_overnight
    total_entry_execution_slippage_cost = sum(
        (dec(x.get("entry_execution_slippage_cost", 0)) for x in entry_slippage_positions),
        Decimal(0),
    )
    total_exit_execution_slippage_cost = sum(
        (dec(x.get("exit_execution_slippage_cost", x.get("execution_slippage_cost", 0))) for x in closed),
        Decimal(0),
    )
    total_execution_slippage_cost = (
        total_entry_execution_slippage_cost + total_exit_execution_slippage_cost
    )
    charge_fields=("brokerage","exchange_transaction_charges","clearing_charges",
                   "sebi_turnover_fee","nse_ipft","stt","stamp_duty","gst","execution_buffer")
    charge_breakdown_totals={
        name:str(sum((dec(x.get("charge_breakdown",{}).get(name,0)) for x in closed),Decimal(0)))
        for name in charge_fields
    }
    total_itemised_charges=sum((dec(value) for value in charge_breakdown_totals.values()),Decimal(0))
    ending_unrealized = unrealized_net_pnl()
    ending_marked_equity = equity + ending_unrealized
    ending_reserved_notional = sum(
        (dec(position["entry"])*Decimal(position["qty"])
         for position in unresolved_overnight),Decimal(0)
    )
    ending_reserved_margin = sum(
        (dec(position["entry"])*Decimal(position["qty"])
         /dec(position.get("mis_leverage_factor","1"))
         for position in unresolved_overnight),Decimal(0)
    )
    ending_margin_capacity = max(Decimal(0),ending_marked_equity*cash_cap)
    ending_margin_utilization_pct = (
        ending_reserved_margin/ending_margin_capacity*Decimal(100)
        if ending_margin_capacity>0 else None
    )
    unresolved_positions=[]
    for position in unresolved_overnight:
        row=dict(position)
        entry_price=dec(position["entry"])
        quantity=int(position["qty"])
        side=position["side"]
        leverage_factor=dec(position.get("mis_leverage_factor","1"))
        row["reserved_notional"]=str(entry_price*Decimal(quantity))
        row["reserved_margin"]=str(entry_price*Decimal(quantity)/leverage_factor)
        mark_value=position.get("mark_price")
        if mark_value is not None:
            mark_price=dec(mark_value)
            mark_gross=(mark_price-entry_price)*quantity*(1 if side=="LONG" else -1)
            mark_net=_historical_mark_net_pnl(
                position, mark_price, fixed, slippage, gold_master_v2=gold_master_v2
            )
            row["mark_to_market_gross_pnl"]=str(mark_gross)
            row["mark_to_market_estimated_exit_costs"]=str(mark_gross-mark_net)
            row["mark_to_market_net_pnl"]=str(mark_net)
            mark_exit_fill = _round_historical_protective_stop(
                mark_price-slippage if side=="LONG" else mark_price+slippage,
                position["tick_size"],side
            )
            mark_cost_function = (
                _gold_master_v2_round_trip_cost if gold_master_v2 else round_trip_cost
            )
            row["mark_to_market_charge_breakdown"]=mark_cost_function(
                entry_price, mark_exit_fill, quantity, side, fixed, Decimal(0)
            )[1]
            row["mark_status"]="MARKED_TO_LAST_OBSERVED_CLOSE"
        else:
            row["mark_to_market_gross_pnl"]=None
            row["mark_to_market_estimated_exit_costs"]=None
            row["mark_to_market_net_pnl"]=None
            row["mark_to_market_charge_breakdown"]=None
            row["mark_status"]="NO_VERIFIED_MARK"
        unresolved_positions.append(row)

    # Persist a canonical per-trade accounting audit. Entry slippage is already
    # embedded in the adverse entry fill; exit slippage is a separate cost.
    accounting_reconciliation_counts = {"PASS": 0, "FAIL": 0, "INCOMPLETE": 0}
    charge_fields_for_audit = (
        "brokerage", "exchange_transaction_charges", "clearing_charges",
        "sebi_turnover_fee", "nse_ipft", "stt", "stamp_duty", "gst", "execution_buffer",
    )
    for trade in closed:
        gross = dec(trade.get("gross_pnl", 0))
        costs = dec(trade.get("costs", 0))
        net = dec(trade.get("net_pnl", 0))
        entry_fill = dec(trade.get("entry", 0))
        exit_reference = trade.get("exit_reference_price")
        quantity = int(trade.get("qty", 0))
        side_sign = Decimal(1) if trade.get("side") == "LONG" else Decimal(-1)
        expected_gross = None
        if exit_reference is not None and quantity > 0 and entry_fill.is_finite():
            expected_gross = (
                (dec(exit_reference) - entry_fill) * Decimal(quantity) * side_sign
            )
        gross_ok = expected_gross is not None and expected_gross == gross
        net_ok = gross - costs == net
        breakdown = trade.get("charge_breakdown") or {}
        itemised_charges = sum(
            (dec(breakdown.get(name, 0)) for name in charge_fields_for_audit),
            Decimal(0),
        )
        exit_slippage = dec(
            trade.get("exit_execution_slippage_cost", trade.get("execution_slippage_cost", 0))
        )
        expected_costs = itemised_charges + fixed + exit_slippage
        costs_ok = expected_costs == costs
        accounting_status = (
            "PASS" if gross_ok and net_ok and costs_ok
            else "INCOMPLETE" if expected_gross is None
            else "FAIL"
        )
        accounting_reconciliation_counts[accounting_status] += 1
        trade["cost_inclusive_r"] = None
        trade["cost_inclusive_r_status"] = "UNAVAILABLE_NONPOSITIVE_PLANNED_STOP_RISK"
        try:
            planned_stop_risk = dec(trade.get("estimated_stop_risk"))
            if (
                planned_stop_risk.is_finite() and planned_stop_risk > 0
                and net.is_finite()
            ):
                ratio = net / planned_stop_risk
                if ratio.is_finite():
                    trade["cost_inclusive_r"] = str(ratio)
                    trade["cost_inclusive_r_status"] = "VALID"
        except (TypeError, ValueError, ArithmeticError):
            pass
        trade["accounting_reconciliation"] = {
            "status": accounting_status,
            "gross_pnl": {
                "status": "PASS" if gross_ok else "FAIL" if expected_gross is not None else "INCOMPLETE",
                "reported": str(gross),
                "recomputed_from_entry_fill_and_exit_reference": (
                    str(expected_gross) if expected_gross is not None else None
                ),
            },
            "estimated_costs": {
                "status": "PASS" if costs_ok else "FAIL",
                "reported": str(costs),
                "itemised_charges": str(itemised_charges),
                "fixed_round_trip_adjustment": str(fixed),
                "exit_slippage_included": str(exit_slippage),
                "recomputed": str(expected_costs),
                "entry_slippage_accounting": "EMBEDDED_IN_ACTUAL_ENTRY_FILL_NOT_ADDED_AGAIN",
            },
            "net_pnl": {
                "status": "PASS" if net_ok else "FAIL",
                "reported": str(net),
                "recomputed_gross_less_estimated_costs": str(gross - costs),
            },
        }

    # Performance reporting uses closed trades only for realised trade metrics.
    # Mean R is complete-sample only: missing trade R values must not silently
    # shrink the denominator and make the strategy look better or worse.
    realised_r_coverage_count=len(r_values)
    realised_r_missing_count=max(0,len(closed)-realised_r_coverage_count)
    mean_realised_r=(
        expectancy_r if closed and realised_r_missing_count==0 else None
    )
    winning_r_values=[
        dec(trade["realised_r"]) for trade in closed
        if dec(trade.get("net_pnl",0))>0 and trade.get("realised_r") is not None
    ]
    losing_r_values=[
        dec(trade["realised_r"]) for trade in closed
        if dec(trade.get("net_pnl",0))<0 and trade.get("realised_r") is not None
    ]
    average_winning_realised_r=(
        sum(winning_r_values,Decimal(0))/Decimal(len(winning_r_values))
        if winning_r_values and realised_r_missing_count==0 else None
    )
    average_losing_realised_r=(
        sum(losing_r_values,Decimal(0))/Decimal(len(losing_r_values))
        if losing_r_values and realised_r_missing_count==0 else None
    )
    payoff_ratio_r=(
        average_winning_realised_r/abs(average_losing_realised_r)
        if average_winning_realised_r is not None
        and average_losing_realised_r is not None
        and average_losing_realised_r!=0 else None
    )

    # Mark-to-market drawdown in currency is needed for recovery factor.
    (max_drawdown_amount, max_drawdown_peak_equity, max_drawdown_trough_equity,
     max_drawdown_peak_timestamp, max_drawdown_trough_timestamp) = _historical_max_drawdown_event(
        equity_curve, starting_equity
    )
    realised_net_profit=equity-dec(starting_equity)
    mark_to_market_net_profit=ending_marked_equity-dec(starting_equity)
    return_on_starting_capital_pct=(
        realised_net_profit/dec(starting_equity)*Decimal(100)
        if dec(starting_equity)>0 else None
    )
    mark_to_market_return_pct=(
        mark_to_market_net_profit/dec(starting_equity)*Decimal(100)
        if dec(starting_equity)>0 else None
    )
    # Numerator and denominator use the same marked-to-market basis.
    recovery_factor=(
        mark_to_market_net_profit/max_drawdown_amount
        if max_drawdown_amount>0 else None
    )

    gross_profit_before_costs=sum(
        (max(Decimal(0),dec(trade.get("gross_pnl",0))) for trade in closed),
        Decimal(0),
    )
    estimated_cost_consumption_pct=(
        total_estimated_costs/gross_profit_before_costs*Decimal(100)
        if gross_profit_before_costs>0 else None
    )

    holding_durations_seconds=[
        int(trade["exit_timestamp"])-int(trade["entry_timestamp"])
        for trade in closed
        if trade.get("entry_timestamp") is not None
        and trade.get("exit_timestamp") is not None
        and int(trade["exit_timestamp"])>=int(trade["entry_timestamp"])
    ]
    average_holding_minutes=(
        sum(holding_durations_seconds)/len(holding_durations_seconds)/60
        if holding_durations_seconds else None
    )
    sorted_holding_durations=sorted(holding_durations_seconds)
    if sorted_holding_durations:
        middle=len(sorted_holding_durations)//2
        median_holding_minutes=(
            sorted_holding_durations[middle]/60
            if len(sorted_holding_durations)%2
            else (sorted_holding_durations[middle-1]+sorted_holding_durations[middle])/120
        )
    else:
        median_holding_minutes=None

    # Streaks are grouped by five-minute exit bar. OHLC cannot reveal the
    # order of trades sharing a bar, so same-bar winners/losses are grouped
    # conservatively and reported as an upper-bound streak.
    exits_by_timestamp=defaultdict(list)
    for trade in closed:
        exits_by_timestamp[trade.get("exit_timestamp")].append(trade)
    current_loss_streak=current_win_streak=0
    max_consecutive_losses=max_consecutive_wins=0
    for exit_timestamp in sorted(
        exits_by_timestamp,
        key=lambda value:-1 if value is None else int(value),
    ):
        bar_trades=exits_by_timestamp[exit_timestamp]
        bar_wins=sum(1 for trade in bar_trades if dec(trade.get("net_pnl",0))>0)
        bar_losses=sum(1 for trade in bar_trades if dec(trade.get("net_pnl",0))<0)
        bar_nonlosses=len(bar_trades)-bar_losses
        bar_nonwins=len(bar_trades)-bar_wins
        # For the loss-streak upper bound, assume any wins/breakevens in this
        # bar occurred before its losses. For the win-streak upper bound,
        # independently assume losses/breakevens occurred before its wins.
        if bar_nonlosses:
            current_loss_streak=0
        if bar_losses:
            current_loss_streak+=bar_losses
            max_consecutive_losses=max(max_consecutive_losses,current_loss_streak)
        if bar_nonwins:
            current_win_streak=0
        if bar_wins:
            current_win_streak+=bar_wins
            max_consecutive_wins=max(max_consecutive_wins,current_win_streak)

    # Calculate the maximum conservative loss streak within each NSE session.
    # This is distinct from the all-replay streak above and matches the halt scope.
    session_exit_groups=defaultdict(lambda: defaultdict(list))
    for exit_timestamp, bar_trades in exits_by_timestamp.items():
        if exit_timestamp is None:
            continue
        session_key=datetime.fromtimestamp(int(exit_timestamp),timezone.utc).astimezone(IST).date().isoformat()
        session_exit_groups[session_key][exit_timestamp].extend(bar_trades)
    max_consecutive_losses_session=0
    for session_bars in session_exit_groups.values():
        session_streak=0
        for exit_bar in sorted(session_bars, key=lambda value:int(value)):
            bar_trades=session_bars[exit_bar]
            bar_losses=sum(1 for trade in bar_trades if dec(trade.get("net_pnl",0))<0)
            if len(bar_trades)-bar_losses:
                session_streak=0
            if bar_losses:
                session_streak+=bar_losses
                max_consecutive_losses_session=max(max_consecutive_losses_session,session_streak)

    # Daily risk-adjusted metrics use one final marked-equity observation per
    # actual NSE session; no synthetic missing sessions or returns are added.
    daily_equity={}
    for row in equity_curve:
        timestamp=row.get("bar_end_timestamp",row.get("timestamp"))
        if timestamp is None:
            continue
        session_day=datetime.fromtimestamp(int(timestamp),timezone.utc).astimezone(IST).date().isoformat()
        daily_equity[session_day]=dec(row["equity"])
    daily_returns=[]
    previous_daily_equity=dec(starting_equity)
    for session_day in sorted(daily_equity):
        current_daily_equity=daily_equity[session_day]
        if previous_daily_equity>0:
            daily_returns.append((current_daily_equity-previous_daily_equity)/previous_daily_equity)
        previous_daily_equity=current_daily_equity
    sharpe_ratio=sortino_ratio=None
    risk_adjusted_status="INSUFFICIENT_DAILY_OBSERVATIONS"
    if len(daily_returns)>=MINIMUM_RISK_ADJUSTED_DAILY_OBSERVATIONS:
        average_daily_return=sum(daily_returns,Decimal(0))/Decimal(len(daily_returns))
        squared_deviations=[
            (value-average_daily_return)**2 for value in daily_returns
        ]
        sample_variance=(
            sum(squared_deviations,Decimal(0))/Decimal(len(daily_returns)-1)
        )
        if sample_variance>0:
            sharpe_ratio=(
                average_daily_return/sample_variance.sqrt()
                *Decimal(RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS).sqrt()
            )
        downside_squared=[
            min(value,Decimal(0))**2 for value in daily_returns
        ]
        downside_deviation=(
            sum(downside_squared,Decimal(0))/Decimal(len(daily_returns))
        ).sqrt()
        if downside_deviation>0:
            sortino_ratio=(
                average_daily_return/downside_deviation
                *Decimal(RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS).sqrt()
            )
        risk_adjusted_status="CALCULATED" if sharpe_ratio is not None or sortino_ratio is not None else "ZERO_VARIANCE_OR_NO_DOWNSIDE"

    # Month-end marked equity captures both realised and still-open position
    # valuation. Closed-trade net P&L is separately disclosed per exit month.
    month_end_equity={}
    for session_day,value in daily_equity.items():
        month_key=session_day[:7]
        month_end_equity[month_key]=value
    monthly_closed_pnl=defaultdict(Decimal)
    monthly_closed_counts=defaultdict(int)
    for trade in closed:
        exit_timestamp=trade.get("exit_timestamp")
        if exit_timestamp is None:
            continue
        month_key=datetime.fromtimestamp(int(exit_timestamp),timezone.utc).astimezone(IST).strftime("%Y-%m")
        monthly_closed_pnl[month_key]+=dec(trade.get("net_pnl",0))
        monthly_closed_counts[month_key]+=1
    monthly_performance=[]
    previous_month_end=dec(starting_equity)
    for month_key in sorted(month_end_equity):
        month_end=month_end_equity[month_key]
        month_change=month_end-previous_month_end
        month_return=(
            month_change/previous_month_end*Decimal(100)
            if previous_month_end>0 else None
        )
        monthly_performance.append({
            "month":month_key,
            "starting_marked_equity":str(previous_month_end),
            "ending_marked_equity":str(month_end),
            "mark_to_market_net_change":str(month_change),
            "mark_to_market_return_pct":str(month_return) if month_return is not None else None,
            "closed_trade_net_pnl":str(monthly_closed_pnl.get(month_key,Decimal(0))),
            "closed_trades":monthly_closed_counts.get(month_key,0),
            "profitable_month":month_change>0,
            "month_result":"PROFITABLE" if month_change>0 else "LOSING" if month_change<0 else "BREAKEVEN",
            "basis":"MONTH_END_MARKED_EQUITY_WITH_CLOSED_TRADE_PNL_SHOWN_SEPARATELY",
        })
        previous_month_end=month_end
    profitable_months=sum(1 for row in monthly_performance if dec(row["mark_to_market_net_change"])>0)
    losing_months=sum(1 for row in monthly_performance if dec(row["mark_to_market_net_change"])<0)
    breakeven_months=sum(1 for row in monthly_performance if dec(row["mark_to_market_net_change"])==0)

    generated_signal_count=sum(1 for signal in signals if signal.get("status")=="SIGNAL")
    rejected_signal_count=len(rejected_signals)
    unresolved_position_count=len(unresolved_positions)
    final_outcome_reconciliation={
        "generated_signals":generated_signal_count,
        "entered_signals":entered_signals,
        "rejected_signals":rejected_signal_count,
        "closed_trades":len(closed),
        "unresolved_positions":unresolved_position_count,
        "signals_without_disposition":max(0,generated_signal_count-entered_signals-rejected_signal_count),
        "signal_disposition_delta":generated_signal_count-entered_signals-rejected_signal_count,
        "entered_positions_without_terminal_outcome":entered_signals-len(closed)-unresolved_position_count,
    }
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
    # Publish closed trades in chronological entry order. This sorts the report data
    # itself, not only the dashboard presentation; it does not affect simulation
    # decisions, equity accounting, or any trade outcome.
    closed.sort(key=lambda trade: (
        int(trade.get("entry_timestamp") or 0),
        int(trade.get("exit_timestamp") or 0),
        str(trade.get("symbol") or ""),
        str(trade.get("side") or ""),
    ))
    return {"mode":"HISTORICAL_RESEARCH_ONLY",
      "trailing_stop_policy": (
          {
              "model": "GOLD_MASTER_V2_PEAK_R_PROTECTION_LADDER",
              "tiers": [
                  {"peak_r_below": "0.85", "protect_r": "-1.00"},
                  {"peak_r_from": "0.85", "peak_r_below": "1.20", "protect_r": "-0.35"},
                  {"peak_r_from": "1.20", "peak_r_below": "1.55", "protect_r": "0.10"},
                  {"peak_r_from": "1.55", "peak_r_below": "2.00", "protect_r": "1.00"},
                  {"peak_r_from": "2.00", "peak_r_below": "2.50", "protect_r": "1.55"},
                  {"peak_r_from": "2.50", "peak_r_below": "3.00", "protect_r": "2.05"},
                  {"peak_r_from": "3.00", "protect_r": "PEAK_R_MINUS_0.45"},
              ],
              "minimum_ratchet_improvement": "max(0.25*R_points,0.15)",
              "tick_rounding": "0.05",
              "activation": "NEXT_5M_BAR",
              "early_exit_activation": "COMPLETED_BAR_CLOSE_EXECUTE_NEXT_BAR_OPEN",
          }
          if gold_master_v2 else
          {
              "model":"STRUCTURAL_TO_COST_AWARE_BREAKEVEN_TO_SINGLE_ATR_CHANDELIER",
              "breakeven_trigger_close_net_r":str(HISTORICAL_BREAKEVEN_TRIGGER_R),
              "atr_trail_activation_net_peak_r":str(HISTORICAL_ATR_TRAIL_ACTIVATION_R),
              "atr_period":STRATEGY_ATR_PERIOD,
              "entry_minimum_adx_15m":str(HISTORICAL_MINIMUM_ADX_15M),
              "atr_multiplier":str(HISTORICAL_ATR_TRAIL_MULTIPLIER),
              "stop_activation":"NEXT_COMPLETED_5M_BAR",
              "breakeven_cost_basis":"ITEMISED_ROUND_TRIP_CHARGES_PLUS_FIXED_ADJUSTMENT_AND_ADVERSE_EXIT_SLIPPAGE",
              "atr_basis":"POINT_IN_TIME_WILDER_ATR_FROM_COMPLETED_5M_OHLC",
          }
      ),
      "breakeven_stop_exits":breakeven_stop_exits,
      "atr_trailing_stop_exits":atr_trailing_stop_exits,
      "trailing_stop_exits":trailing_stop_exits,
      "eod_exits":eod_exits,
      "excursion_summary":excursion_summary,"starting_equity":str(starting_equity),"ending_equity":str(equity),
      "ending_equity_mark_to_market":str(ending_marked_equity),
      "ending_unrealized_net_pnl":str(ending_unrealized),
      "ending_reserved_notional":str(ending_reserved_notional),
      "ending_reserved_margin":str(ending_reserved_margin),
      "ending_margin_capacity":str(ending_margin_capacity),
      "ending_margin_utilization_pct":(
          str(ending_margin_utilization_pct)
          if ending_margin_utilization_pct is not None else None
      ),
      "closed_trades":len(closed),"open_at_end":len(open_trades)+len(unresolved_overnight),
      "wins":wins,"losses":losses,"breakeven_trades":breakeven_trades,
      "exit_reason_breakdown":exit_reason_breakdown,
      "unresolved_position_count":unresolved_position_count,
      "unresolved_positions":unresolved_positions,
      "final_outcome_reconciliation":final_outcome_reconciliation,
      "accounting_reconciliation_summary":{
          "closed_trade_count":len(closed),
          "passed":accounting_reconciliation_counts["PASS"],
          "failed":accounting_reconciliation_counts["FAIL"],
          "incomplete":accounting_reconciliation_counts["INCOMPLETE"],
          "policy":("GROSS_USES_ACTUAL_ENTRY_FILL_AND_EXIT_REFERENCE; COSTS_USE_GOLD_MASTER_V2_FORMULA_MIN_40_0_0006_TURNOVER_PLUS_0_00033_TURNOVER_PLUS_0_10_PER_SHARE; TICK_FILL_ADJUSTMENT_RECONCILED_SEPARATELY" if gold_master_v2 else "GROSS_USES_ACTUAL_ENTRY_FILL_AND_EXIT_REFERENCE; COSTS_INCLUDE_ITEMISED_CHARGES_FIXED_ADJUSTMENT_AND_EXIT_SLIPPAGE; ENTRY_SLIPPAGE_IS_EMBEDDED_IN_ENTRY_FILL"),
      },
      "gross_pnl_total":str(gross_pnl_total),
      "total_estimated_costs":str(total_estimated_costs),
      "total_execution_slippage_cost":str(total_execution_slippage_cost),
      "total_entry_execution_slippage_cost":str(total_entry_execution_slippage_cost),
      "total_exit_execution_slippage_cost":str(total_exit_execution_slippage_cost),
      "total_itemised_charges":str(total_itemised_charges),
      "total_charges":str(total_estimated_costs),
      "net_pnl_total":str(gross_pnl_total-total_estimated_costs),
      "charge_breakdown_totals":charge_breakdown_totals,
      "unresolved_overnight":unresolved_overnight,"rejected_signals":rejected_signals,
      "win_rate_pct":str(Decimal(wins)/len(closed)*100) if closed else None,
      "profit_factor":(
          str(gross_profit/gross_loss) if gross_loss else
          str(Decimal("Infinity")) if gross_profit else None
      ),
      "average_win_net":str(avg_win) if wins else None,
      "average_loss_net":str(avg_loss) if losses else None,
      "expectancy_net_per_trade":str(expectancy) if closed else None,
      "expectancy_r":str(expectancy_r) if closed and realised_r_missing_count==0 else None,
      "mean_realised_r":str(mean_realised_r) if mean_realised_r is not None else None,
      "realised_r_coverage_count":realised_r_coverage_count,
      "realised_r_missing_count":realised_r_missing_count,
      "cost_inclusive_r_coverage_count":cost_inclusive_r_coverage_count,
      "cost_inclusive_r_missing_count":cost_inclusive_r_missing_count,
      "average_winning_realised_r":str(average_winning_realised_r) if average_winning_realised_r is not None else None,
      "average_losing_realised_r":str(average_losing_realised_r) if average_losing_realised_r is not None else None,
      "payoff_ratio_r":str(payoff_ratio_r) if payoff_ratio_r is not None else None,
      "max_drawdown_amount":str(max_drawdown_amount),
      "max_drawdown_event":{
          "peak_equity":str(max_drawdown_peak_equity),
          "trough_equity":str(max_drawdown_trough_equity),
          "drawdown_amount":str(max_drawdown_amount),
          "peak_bar_end_timestamp":max_drawdown_peak_timestamp,
          "trough_bar_end_timestamp":max_drawdown_trough_timestamp,
          "peak_basis":"STARTING_EQUITY" if max_drawdown_peak_timestamp is None else "COMPLETED_5M_MARKED_EQUITY",
          "sampling":"COMPLETED_5M_BAR_CLOSE_MARKS_ONLY",
      },
      "recovery_factor":str(recovery_factor) if recovery_factor is not None else None,
      "realised_return_on_starting_capital_pct":str(return_on_starting_capital_pct) if return_on_starting_capital_pct is not None else None,
      "mark_to_market_return_on_starting_capital_pct":str(mark_to_market_return_pct) if mark_to_market_return_pct is not None else None,
      "gross_profit_before_costs":str(gross_profit_before_costs),
      "estimated_cost_consumption_pct_of_gross_profit":str(estimated_cost_consumption_pct) if estimated_cost_consumption_pct is not None else None,
      "average_holding_minutes":str(average_holding_minutes) if average_holding_minutes is not None else None,
      "median_holding_minutes":str(median_holding_minutes) if median_holding_minutes is not None else None,
      "holding_duration_trade_count":len(holding_durations_seconds),
      "holding_duration_basis":"ENTRY_BAR_OPEN_TO_EXIT_BAR_END_UPPER_BOUND; EXACT_INTRABAR_EXIT_TIME_UNKNOWN",
      "holding_duration_uncertainty_minutes":FIVE_MINUTE_INTERVAL_MINUTES,
      "max_consecutive_wins":max_consecutive_wins,
      "max_consecutive_losses":max_consecutive_losses,
      "max_consecutive_losses_overall":max_consecutive_losses,
      "max_consecutive_losses_session":max_consecutive_losses_session,
      "consecutive_loss_metrics_basis":"EXIT_ORDER_UPPER_BOUND; SAME_BAR_LOSSES_ASSUMED_AFTER_WINS; SESSION_METRIC_RESETS_AT_NSE_SESSION_BOUNDARY",
      "streak_ordering_assumption":"CONSERVATIVE_WITHIN_FIVE_MINUTE_EXIT_BAR",
      "monthly_performance":monthly_performance,
      "profitable_months":profitable_months,
      "losing_months":losing_months,
      "breakeven_months":breakeven_months,
      "risk_adjusted_metrics":{
          "status":risk_adjusted_status,
          "daily_observations":len(daily_returns),
          "minimum_daily_observations":MINIMUM_RISK_ADJUSTED_DAILY_OBSERVATIONS,
          "annual_trading_sessions":RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS,
          "sharpe_ratio":str(sharpe_ratio) if sharpe_ratio is not None else None,
          "sortino_ratio":str(sortino_ratio) if sortino_ratio is not None else None,
          "return_basis":"DAILY_MARKED_TO_MARKET_EQUITY_RETURNS",
          "risk_free_rate_assumption":"ZERO",
          "sortino_target_return_assumption":"ZERO",
      },
      "expectancy_on_estimated_stop_risk":(
          str(expectancy_on_estimated_stop_risk)
          if closed and cost_inclusive_r_missing_count==0 else None
      ),
      "stop_exits":stop_exits,"trailing_stop_exits":trailing_stop_exits,
      "max_drawdown_pct":str(max_dd),
      "drawdown_basis":"MARK_TO_MARKET_NET_OF_ESTIMATED_EXIT_CHARGES",
      "drawdown_sampling_basis":"COMPLETED_5M_BAR_CLOSE_MARKS; INTRABAR_EQUITY_DRAWDOWN_NOT_RECONSTRUCTED",
      "risk_governance":{
        "daily_loss_control":("GOLD_MASTER_V2_REALIZED_PNL_R_LESS_OR_EQUAL_MINUS_3_OR_THREE_CONSECUTIVE_TRUE_LOSSES" if gold_master_v2 else "APPLIED_FROM_REPLAY_START_WITH_ZERO_PRIOR_DAILY_LOSS_COUNT_ASSUMPTION"),
        "weekly_loss_baseline":("DIAGNOSTIC_ONLY_NOT_USED_FOR_GOLD_MASTER_V2_ENTRY_GATES" if gold_master_v2 else "PRIOR_OBSERVED_MARK_BEFORE_FIRST_OPEN_OF_EACH_ISO_WEEK"),
        "peak_drawdown_control":("DIAGNOSTIC_ONLY_NOT_USED_FOR_GOLD_MASTER_V2_ENTRY_GATES" if gold_master_v2 else "WEEK_SCOPED_ENTRY_HALT_ON_THRESHOLD_CROSSING; REARMED_ONLY_AFTER_DRAWDOWN_RECOVERS_BELOW_LIMIT; PRIOR_WEEK_HALT_EXPIRES_AT_NEXT_ISO_WEEK"),
        "configured_max_open_positions":MAX_OPEN_POSITIONS,
        "effective_max_open_positions":max_slots if enforce_slot_limit else None,
        "position_count_scaling_basis":{
            "baseline_positions":HISTORICAL_BASELINE_POSITION_COUNT,
            "effective_positions":effective_position_count,
            "scale":str(position_risk_limits["position_count_scale"]),
        },
        "global_active_stop_risk_pct":str(global_active_stop_risk_pct),
        "consecutive_true_loss_limit": 3 if gold_master_v2 else MAX_CONSECUTIVE_LOSSES,
        "minimum_risk_utilization_pct":(
            None if gold_master_v2 else str(MINIMUM_RISK_UTILIZATION_PCT)
        ),
        "risk_utilization_basis":(
            "GOLD_MASTER_V2_ACTUAL_STOP_RISK_DIVIDED_BY_DYNAMIC_RISK_INR"
            if gold_master_v2 else
            "FINAL_COST_INCLUSIVE_STOP_RISK_DIVIDED_BY_PER_TRADE_RISK_BUDGET_AFTER_RISK_MARGIN_AND_PARTICIPATION_CAPS"
        ),
        "weekly_loss_warning_pct":None if gold_master_v2 else str(weekly_loss_warning_pct),
        "weekly_loss_limit_pct":None if gold_master_v2 else str(weekly_loss_limit_pct),
        "weekly_warning_weeks":[] if gold_master_v2 else sorted(weekly_warning_weeks),
        "weekly_halted_weeks":[] if gold_master_v2 else sorted(weekly_halted),
        "max_peak_drawdown_limit_pct":None if gold_master_v2 else str(max_peak_drawdown_pct),
        "max_peak_drawdown_observed_pct":str(max_peak_drawdown_observed),
        "peak_drawdown_halt_timestamps":[] if gold_master_v2 else peak_drawdown_halt_timestamps,
        "peak_drawdown_halted_weeks":[] if gold_master_v2 else sorted(peak_drawdown_halted_weeks),
        "consecutive_loss_control":("GOLD_MASTER_V2_SESSION_SCOPED_TRUE_LOSSES_SCRATCH_0_TO_PLUS_0_10R_NEUTRAL" if gold_master_v2 else "SESSION_SCOPED_FROM_REPLAY_START_WITH_ZERO_PRIOR_SESSION_STREAK_ASSUMPTION"),
        "consecutive_loss_scope": "NSE_SESSION_FOR_ENTRY_HALT; OVERALL_REPLAY_STREAK_REPORTED_SEPARATELY",
        "consecutive_loss_ordering": "CONSERVATIVE_WITHIN_BAR_LOSSES_ASSUMED_LAST",
        "consecutive_loss_halt_threshold": 3 if gold_master_v2 else MAX_CONSECUTIVE_LOSSES,
      },
      "trades":closed,"equity_curve":equity_curve,
      "position_capacity_diagnostics":{
        "enforcement_enabled":enforce_slot_limit,
        "configured_limit":max_slots if enforce_slot_limit else None,
        "environment_configured_limit":MAX_OPEN_POSITIONS if enforce_slot_limit else None,
        "max_simultaneous_open_positions_observed":max_observed_open_positions,
        "max_open_positions_rejection_count":rejection_counts.get("MAX_OPEN_POSITIONS", 0),
        "rejection_snapshot_fields":[
            "open_position_count",
            "max_open_positions",
            "open_positions_at_decision",
            "slot_decision_timestamp",
            "slot_decision_time_ist",
            "slot_release_semantics",
        ],
        "decision_basis":"OPEN_POSITIONS_AT_NEXT_5M_BAR_OPEN_BEFORE_CURRENT_BAR_OHLC",
        "slot_release_semantics":"AN_EXIT_DURING_A_BAR_RELEASES_CAPACITY_FOR_THE_NEXT_BAR_OPEN_NOT_THE_CURRENT_BAR_OPEN",
      },
      "signal_diagnostics":{
        "generated":sum(1 for x in signals if x.get("status")=="SIGNAL"),
        "entered":entered_signals,"rejected":len(rejected_signals),
        "closed":len(closed),"open_at_end":len(open_trades)+len(unresolved_overnight),
        "rejections_by_reason":dict(sorted(rejection_counts.items())),
      },
      "cost_assumptions": (
          {
              "model": "GOLD_MASTER_V2_EXPLICIT_ROUND_TRIP_COST",
              "formula": "MIN(40,0.0006*TURNOVER)+(0.00033*TURNOVER)+(0.10*QTY)",
              "brokerage_cap_inr": "40",
              "brokerage_rate": "0.0006",
              "exchange_cost_rate": "0.00033",
              "execution_buffer_per_share_inr": "0.10",
              "turnover": "(ACTUAL_ENTRY_FILL+ACTUAL_EXIT_FILL)*QTY",
              "additional_fixed_adjustment_inr": "0",
              "additional_slippage_per_share": "0",
              "note": "Gold Master v2.0 explicit cost formula. Historical spread and broker-specific additional fees are not separately reconstructed."
          }
          if gold_master_v2 else
          {
              "model":"FYERS_NSE_EQUITY_INTRADAY_ITEMISED",
              "brokerage":"0.03% per executed order capped at ₹20",
              "includes":["brokerage","NSE transaction charges","STT sell side","GST","SEBI turnover fee","stamp duty buy side","NSE IPFT"],
              "fixed_round_trip_adjustment":str(fixed),"slippage_per_share_per_side":str(slippage),
              "slippage_source":"HISTORICAL_SLIPPAGE_PER_SHARE environment variable (default ₹0.05); scenario assumption, not measured historical spread",
              "fixed_cost_adjustment_unit":"RUPEES_PER_ROUND_TRIP_TRADE",
              "entry_slippage_accounting":"EMBEDDED_IN_ADVERSE_TICK_ALIGNED_ENTRY_FILL; NOT_ADDED_AGAIN_TO_TOTAL_ESTIMATED_COSTS",
              "exit_slippage_accounting":"ADVERSE_EXIT_FILL_ADJUSTMENT; INCLUDED_IN_TOTAL_ESTIMATED_COSTS",
              "note":"Estimated from FYERS published NSE equity intraday rates plus the explicitly configured adverse slippage assumption. Entry and exit fills are penalized; paise rounding and contract-note clearing adjustments may differ. Reconcile actual broker charges against FYERS contract notes."
          }
      ),
      "warning": (
          "Gold Master v2.0 historical-only replay. Entries use completed 5-minute triggers and the actual next-bar open; the entry window is 09:30-15:00 IST and regular-session square-off is 15:15 IST. The portfolio applies the v2.0 realized-R kill-switch, four-times slot sizing, anti-dust, cost-to-R, active stop-risk, per-bar and per-sector limits, and the peak-R stop ladder. OHLC cannot reveal intrabar event ordering, so protective stops are evaluated before favourable excursions. A stop or early-exit update detected at a completed close is effective from the next 5-minute bar. Positions without a verified square-off candle remain unresolved. Exact broker 09:00 margin-sync outcomes and timestamped intraday exchange circuit-band flex events are not reconstructed."
          if gold_master_v2 else
          "Replay uses supplied timestamped signals. Weekly loss is measured as the change in marked equity from the mark preceding the first observed opening of each ISO week; daily loss is measured from the first observed session equity. Peak drawdown and weekly halt state are refreshed after each completed bar, including the final bar, while entry authority uses the pre-bar snapshot. Entries execute at the next 5-minute bar open with adverse slippage, before that bar's subsequent OHLC exits are evaluated. Existing positions retain their slots and risk capacity through the opening decision; exits later in the same bar cannot retroactively free capacity for another entry at that bar's open. Entry governance uses the current bar's opening prices and the latest available marks for other positions; missing current bars block new entries. The entry candle high/low is then evaluated for initial and newly activated trailing stops. Entry-window eligibility uses the trigger candle close. 15:12 IST EOD cutoffs are approximated at 5-minute candle close; stop ambiguity is resolved conservatively using the stop fill first. Positions lacking a verified EOD candle are marked unresolved, never assigned a fabricated exit. Excursion MFE/MAE use bar extremes; time-in-R buckets count only complete 5-minute observations through bar close, while intrabar exit bars are excluded because their exact holding duration is unknowable from OHLC."
      )
}
