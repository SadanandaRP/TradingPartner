"""Independent, research-only strategy discovery over verified historical candles.

This module deliberately does not call the production strategy engine. It builds
alternative point-in-time signal families from completed 5m OHLCV prefixes,
then evaluates them with the same conservative portfolio simulator and costs.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from zoneinfo import ZoneInfo

from core.time_utils import normalize_epoch_seconds, epoch_ist_date, epoch_datetime
from services.strategy_engine import dec, ema, rsi, adx, atr, vwap, relative_volume
from services.historical_replay_policy import (
    ENTRY_WINDOWS, HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT,
    DISCOVERY_EMA_FAST_PERIOD, DISCOVERY_EMA_SLOW_PERIOD, DISCOVERY_EMA_TREND_PERIOD,
    DISCOVERY_MINIMUM_SERIES_BARS, DISCOVERY_MINIMUM_SESSIONS,
    DISCOVERY_RSI_PERIOD, DISCOVERY_ADX_PERIOD, DISCOVERY_ATR_PERIOD,
    DISCOVERY_RVOL_PERIOD, DISCOVERY_OPENING_RANGE_BARS, DISCOVERY_MINIMUM_HISTORY_BARS,
    DISCOVERY_ADX_FLOORS, DISCOVERY_DONCHIAN_CONFIGS, DISCOVERY_RVOL_FLOORS,
    DISCOVERY_RSI_LEVELS, DISCOVERY_EXIT_MODES, DISCOVERY_STOP_ATR_MULTIPLE,
    DISCOVERY_MINIMUM_STOP_PCT, DISCOVERY_MAXIMUM_STOP_PCT, DISCOVERY_TARGET_R,
    DISCOVERY_DEFAULT_ADX_FLOOR, DISCOVERY_RSI_TREND_LONG_MIN,
    DISCOVERY_RSI_TREND_SHORT_MAX, DISCOVERY_RSI_VWAP_LONG_MIN,
    DISCOVERY_RSI_VWAP_SHORT_MAX, DISCOVERY_RSI_SCALE_MAX,
    DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES, DISCOVERY_SCORE_BASE, DISCOVERY_SCORE_MAX,
    DISCOVERY_EMA_ADX_CAP, DISCOVERY_EMA_ADX_SCALE,
    DISCOVERY_EMA_ALIGNMENT_CAP, DISCOVERY_EMA_ALIGNMENT_SCALE,
    DISCOVERY_EMA_RSI_CAP, DISCOVERY_EMA_RSI_SCALE,
    DISCOVERY_DONCHIAN_EXTENSION_CAP, DISCOVERY_DONCHIAN_EXTENSION_SCALE,
    DISCOVERY_DONCHIAN_RVOL_CAP, DISCOVERY_DONCHIAN_RVOL_SCALE,
    DISCOVERY_DONCHIAN_ADX_CAP, DISCOVERY_DONCHIAN_ADX_SCALE,
    DISCOVERY_VWAP_RECLAIM_CAP, DISCOVERY_VWAP_RECLAIM_SCALE,
    DISCOVERY_VWAP_RVOL_CAP, DISCOVERY_VWAP_RVOL_SCALE,
    DISCOVERY_VWAP_ALIGNMENT_CAP, DISCOVERY_VWAP_ALIGNMENT_SCALE,
    DISCOVERY_RSI_REVERSAL_CAP, DISCOVERY_RSI_REVERSAL_SCALE,
    DISCOVERY_RSI_PENETRATION_CAP, DISCOVERY_RSI_PENETRATION_SCALE,
    DISCOVERY_OPENING_EXTENSION_CAP, DISCOVERY_OPENING_EXTENSION_SCALE,
    DISCOVERY_OPENING_RVOL_CAP, DISCOVERY_OPENING_RVOL_SCALE,
    FIVE_MINUTE_INTERVAL_SECONDS, DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES,
    DISCOVERY_SCORE_QUANTIZATION,
    DISCOVERY_DEVELOPMENT_FRACTION, DISCOVERY_VALIDATION_END_FRACTION,
    MINIMUM_DISCOVERY_DEVELOPMENT_TRADES, MINIMUM_DISCOVERY_VALIDATION_TRADES,
    MINIMUM_DISCOVERY_HOLDOUT_TRADES,
)

IST = ZoneInfo("Asia/Kolkata")


def _session_time(row):
    return epoch_datetime(row["timestamp"]).astimezone(IST).time().replace(tzinfo=None)


def _features(rows):
    closes = [dec(x["close"]) for x in rows]
    ema9, ema21, ema50 = ema(closes, DISCOVERY_EMA_FAST_PERIOD), ema(closes, DISCOVERY_EMA_SLOW_PERIOD), ema(closes, DISCOVERY_EMA_TREND_PERIOD)
    rsi14, adx14, atr14 = rsi(closes, DISCOVERY_RSI_PERIOD), adx(rows, DISCOVERY_ADX_PERIOD), atr(rows, DISCOVERY_ATR_PERIOD)
    vwap_values, rvol = vwap(rows), relative_volume(rows, DISCOVERY_RVOL_PERIOD)
    session_vwap = vwap_values
    opening_ranges = []
    active_day = None
    opening_high = opening_low = None
    opening_count = 0
    for row in rows:
        day = epoch_ist_date(row["timestamp"])
        if day != active_day:
            active_day = day
            opening_high = opening_low = None
            opening_count = 0
        # Snapshot only bars already completed before this trigger candle.
        opening_ranges.append((opening_high, opening_low, opening_count))
        if opening_count < DISCOVERY_OPENING_RANGE_BARS:
            high, low = dec(row["high"]), dec(row["low"])
            opening_high = high if opening_high is None else max(opening_high, high)
            opening_low = low if opening_low is None else min(opening_low, low)
            opening_count += 1
    return {
        "close": closes, "ema9": ema9, "ema21": ema21, "ema50": ema50,
        "rsi": rsi14, "adx": adx14, "atr": atr14, "vwap": session_vwap,
        "rvol": rvol, "opening_range": opening_ranges,
    }


def _candidate_specs():
    """Small, explicit, auditable discovery space; no arbitrary black-box search."""
    specs = []
    for adx_floor in DISCOVERY_ADX_FLOORS:
        specs.append({
            "id": f"EMA_TREND_ADX_{adx_floor}",
            "family": "EMA_TREND_CROSS",
            "params": {"adx_min": adx_floor, "fast_ema": DISCOVERY_EMA_FAST_PERIOD, "slow_ema": DISCOVERY_EMA_SLOW_PERIOD},
        })
    for lookback, rvol_floor in DISCOVERY_DONCHIAN_CONFIGS:
        specs.append({
            "id": f"DONCHIAN_{lookback}_RVOL_{rvol_floor}",
            "family": "DONCHIAN_BREAKOUT",
            "params": {"lookback": lookback, "rvol_min": rvol_floor, "adx_min": DISCOVERY_DEFAULT_ADX_FLOOR},
        })
    for rvol_floor in DISCOVERY_RVOL_FLOORS:
        specs.append({
            "id": f"VWAP_RECLAIM_RVOL_{rvol_floor}",
            "family": "VWAP_RECLAIM",
            "params": {"rvol_min": rvol_floor},
        })
    for rsi_level in DISCOVERY_RSI_LEVELS:
        specs.append({
            "id": f"RSI_REVERSAL_{rsi_level}",
            "family": "RSI_MEAN_REVERSION",
            "params": {"oversold": rsi_level, "overbought": DISCOVERY_RSI_SCALE_MAX-rsi_level},
        })
    for rvol_floor in DISCOVERY_RVOL_FLOORS:
        specs.append({
            "id": f"OPENING_RANGE_RVOL_{rvol_floor}",
            "family": "OPENING_RANGE_BREAKOUT",
            "params": {"opening_bars": DISCOVERY_OPENING_RANGE_BARS, "rvol_min": rvol_floor},
        })
    expanded = []
    for spec in specs:
        for exit_mode in DISCOVERY_EXIT_MODES:
            expanded.append({
                "id": spec["id"] + "_" + exit_mode,
                "family": spec["family"],
                "params": {**spec["params"], "stop_atr_multiple": str(DISCOVERY_STOP_ATR_MULTIPLE),
                           "minimum_stop_pct": str(DISCOVERY_MINIMUM_STOP_PCT), "maximum_stop_pct": str(DISCOVERY_MAXIMUM_STOP_PCT),
                           "target_r": str(DISCOVERY_TARGET_R), "exit_mode": exit_mode},
            })
    return expanded


def _signal_side(spec, i, rows, f):
    if i < DISCOVERY_MINIMUM_HISTORY_BARS or i == 0:
        return None
    c, p = f["close"][i], f["close"][i-1]
    e9, e21, e50 = f["ema9"][i], f["ema21"][i], f["ema50"][i]
    pe9, pe21 = f["ema9"][i-1], f["ema21"][i-1]
    rv, ax, rsi_now, rsi_prev = f["rvol"][i], f["adx"][i], f["rsi"][i], f["rsi"][i-1]
    vw, pvw = f["vwap"][i], f["vwap"][i-1]
    if any(x is None for x in (e9, e21, e50, rv, ax, rsi_now, rsi_prev, vw, pvw)):
        return None
    family, params = spec["family"], spec["params"]
    if family == "EMA_TREND_CROSS":
        if ax < Decimal(str(params["adx_min"])):
            return None
        if pe9 <= pe21 and e9 > e21 and c > e50 and rsi_now >= DISCOVERY_RSI_TREND_LONG_MIN:
            return "LONG"
        if pe9 >= pe21 and e9 < e21 and c < e50 and rsi_now <= DISCOVERY_RSI_TREND_SHORT_MAX:
            return "SHORT"
    elif family == "DONCHIAN_BREAKOUT":
        n = int(params["lookback"])
        prior_high = max(dec(x["high"]) for x in rows[i-n:i])
        prior_low = min(dec(x["low"]) for x in rows[i-n:i])
        if rv >= Decimal(str(params["rvol_min"])) and ax >= Decimal(str(params["adx_min"])):
            if c > prior_high and c > e21:
                return "LONG"
            if c < prior_low and c < e21:
                return "SHORT"
    elif family == "VWAP_RECLAIM":
        if rv < Decimal(str(params["rvol_min"])):
            return None
        if p <= pvw and c > vw and e9 > e21 and rsi_now >= DISCOVERY_RSI_VWAP_LONG_MIN:
            return "LONG"
        if p >= pvw and c < vw and e9 < e21 and rsi_now <= DISCOVERY_RSI_VWAP_SHORT_MAX:
            return "SHORT"
    elif family == "RSI_MEAN_REVERSION":
        oversold = Decimal(str(params["oversold"]))
        overbought = Decimal(str(params["overbought"]))
        if rsi_prev < oversold and rsi_now >= oversold and c < e21:
            return "LONG"
        if rsi_prev > overbought and rsi_now <= overbought and c > e21:
            return "SHORT"
    elif family == "OPENING_RANGE_BREAKOUT":
        high, low, opening_count = f["opening_range"][i]
        if opening_count < int(params["opening_bars"]) or rv < Decimal(str(params["rvol_min"])):
            return None
        if high is not None and c > high:
            return "LONG"
        if low is not None and c < low:
            return "SHORT"
    return None


def _signal_priority_score(spec, i, rows, f, side):
    """Causal family-specific priority for same-bar allocation; not an entry filter."""
    family, params = spec["family"], spec["params"]
    close, volatility = f["close"][i], f["atr"][i]
    if volatility is None or volatility <= 0:
        return Decimal(0)
    rv, ax = f["rvol"][i] or Decimal(0), f["adx"][i] or Decimal(0)
    e9, e21 = f["ema9"][i], f["ema21"][i]
    rsi_now = f["rsi"][i]
    score = DISCOVERY_SCORE_BASE
    if family == "EMA_TREND_CROSS":
        alignment = max(Decimal(0), (e9-e21 if side == "LONG" else e21-e9) / volatility)
        rsi_alignment = max(Decimal(0), (rsi_now-DISCOVERY_RSI_TREND_LONG_MIN if side == "LONG" else DISCOVERY_RSI_TREND_SHORT_MAX-rsi_now))
        score += min(DISCOVERY_EMA_ADX_CAP, max(Decimal(0), ax-Decimal(str(params["adx_min"]))) * DISCOVERY_EMA_ADX_SCALE)
        score += min(DISCOVERY_EMA_ALIGNMENT_CAP, alignment * DISCOVERY_EMA_ALIGNMENT_SCALE)
        score += min(DISCOVERY_EMA_RSI_CAP, rsi_alignment * DISCOVERY_EMA_RSI_SCALE)
    elif family == "DONCHIAN_BREAKOUT":
        n = int(params["lookback"])
        boundary = max(dec(x["high"]) for x in rows[i-n:i]) if side == "LONG" else min(dec(x["low"]) for x in rows[i-n:i])
        extension = max(Decimal(0), (close-boundary if side == "LONG" else boundary-close) / volatility)
        score += min(DISCOVERY_DONCHIAN_EXTENSION_CAP, extension * DISCOVERY_DONCHIAN_EXTENSION_SCALE)
        score += min(DISCOVERY_DONCHIAN_RVOL_CAP, rv * DISCOVERY_DONCHIAN_RVOL_SCALE)
        score += min(DISCOVERY_DONCHIAN_ADX_CAP, ax * DISCOVERY_DONCHIAN_ADX_SCALE)
    elif family == "VWAP_RECLAIM":
        vw = f["vwap"][i]
        reclaim = max(Decimal(0), (close-vw if side == "LONG" else vw-close) / volatility)
        alignment = max(Decimal(0), (e9-e21 if side == "LONG" else e21-e9) / volatility)
        score += min(DISCOVERY_VWAP_RECLAIM_CAP, reclaim * DISCOVERY_VWAP_RECLAIM_SCALE)
        score += min(DISCOVERY_VWAP_RVOL_CAP, rv * DISCOVERY_VWAP_RVOL_SCALE)
        score += min(DISCOVERY_VWAP_ALIGNMENT_CAP, alignment * DISCOVERY_VWAP_ALIGNMENT_SCALE)
    elif family == "RSI_MEAN_REVERSION":
        threshold = Decimal(str(params["oversold"] if side == "LONG" else params["overbought"]))
        previous = f["rsi"][i-1]
        reversal = max(Decimal(0), (rsi_now-threshold if side == "LONG" else threshold-rsi_now))
        penetration = max(Decimal(0), (threshold-previous if side == "LONG" else previous-threshold))
        score += min(DISCOVERY_RSI_REVERSAL_CAP, reversal * DISCOVERY_RSI_REVERSAL_SCALE)
        score += min(DISCOVERY_RSI_PENETRATION_CAP, penetration * DISCOVERY_RSI_PENETRATION_SCALE)
    elif family == "OPENING_RANGE_BREAKOUT":
        high, low, _ = f["opening_range"][i]
        boundary = high if side == "LONG" else low
        extension = max(Decimal(0), (close-boundary if side == "LONG" else boundary-close) / volatility)
        score += min(DISCOVERY_OPENING_EXTENSION_CAP, extension * DISCOVERY_OPENING_EXTENSION_SCALE)
        score += min(DISCOVERY_OPENING_RVOL_CAP, rv * DISCOVERY_OPENING_RVOL_SCALE)
    return max(Decimal(0), min(DISCOVERY_SCORE_MAX, score)).quantize(DISCOVERY_SCORE_QUANTIZATION)


def _build_candidate_signals(candles_by_symbol, tick_sizes, spec, allowed_dates, feature_cache=None):
    from services.exchange_calendar import load_nse_holidays, nse_session_schedule
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        raise ValueError("VERIFIED_NSE_CALENDAR_REQUIRED_FOR_STRATEGY_DISCOVERY")
    holidays = calendar.get("holidays") or set()
    special_sessions = calendar.get("special_sessions") or {}
    signals = []
    skipped = defaultdict(int)
    for symbol, raw_rows in candles_by_symbol.items():
        cached = (feature_cache or {}).get(symbol)
        if cached:
            rows, f = cached
        else:
            rows = sorted(raw_rows, key=lambda x: normalize_epoch_seconds(x["timestamp"]))
            f = _features(rows)
        if len(rows) < DISCOVERY_MINIMUM_SERIES_BARS:
            skipped["INSUFFICIENT_WARMUP"] += 1
            continue
        try:
            tick = dec(tick_sizes.get(symbol) or "0")
        except (TypeError, ValueError, ArithmeticError):
            tick = Decimal(0)
        if tick <= 0:
            skipped["TICK_SIZE_UNAVAILABLE"] += 1
            continue
        for i in range(DISCOVERY_MINIMUM_HISTORY_BARS, len(rows)-1):
            row = rows[i]
            stamp = normalize_epoch_seconds(row["timestamp"])
            if epoch_ist_date(stamp).isoformat() not in allowed_dates:
                continue
            # Match the simulator: entry-window eligibility is evaluated
            # when the next 5m candle opens, i.e. when the trigger bar has closed.
            execution_time = epoch_datetime(
                stamp + FIVE_MINUTE_INTERVAL_SECONDS
            ).astimezone(IST).time().replace(tzinfo=None)
            schedule = nse_session_schedule(epoch_ist_date(stamp), holidays, special_sessions)
            if schedule is None:
                skipped["UNVERIFIED_OR_NON_SESSION_DATE"] += 1
                continue
            if schedule["kind"] == "REGULAR":
                window_open = ENTRY_WINDOWS[0][0]
                window_close = ENTRY_WINDOWS[0][1]
            else:
                # Short special sessions need a smaller warm-up and end buffer;
                # keep the first three opening-range bars out of signal generation.
                opening = schedule["open_time"]
                closing = schedule["close_time"]
                window_open = (datetime.combine(epoch_ist_date(stamp), opening)
                               + timedelta(minutes=DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES)).time()
                window_close = (datetime.combine(epoch_ist_date(stamp), closing)
                                - timedelta(minutes=DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES)).time()
            if not (window_open <= execution_time < window_close):
                continue
            side = _signal_side(spec, i, rows, f)
            if side is None:
                continue
            close, volatility = dec(row["close"]), f["atr"][i]
            if volatility is None or volatility <= 0:
                skipped["ATR_UNAVAILABLE"] += 1
                continue
            stop_atr_multiple = Decimal(str(spec["params"].get("stop_atr_multiple", str(DISCOVERY_STOP_ATR_MULTIPLE))))
            minimum_stop_pct = Decimal(str(spec["params"].get("minimum_stop_pct", str(DISCOVERY_MINIMUM_STOP_PCT))))
            maximum_stop_pct = Decimal(str(spec["params"].get("maximum_stop_pct", str(DISCOVERY_MAXIMUM_STOP_PCT))))
            distance = max(volatility * stop_atr_multiple, close * minimum_stop_pct / Decimal(100))
            if distance > close * maximum_stop_pct / Decimal(100):
                skipped["STOP_DISTANCE_OVER_1_50_PERCENT"] += 1
                continue
            stop_raw = close - distance if side == "LONG" else close + distance
            target_r = Decimal(str(spec["params"].get("target_r", str(DISCOVERY_TARGET_R))))
            target_raw = close + distance * target_r if side == "LONG" else close - distance * target_r
            stop_round = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
            target_round = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
            stop = (stop_raw / tick).to_integral_value(rounding=stop_round) * tick
            target = (target_raw / tick).to_integral_value(rounding=target_round) * tick
            if stop <= 0 or target <= 0:
                skipped["INVALID_TICK_ROUNDED_LEVELS"] += 1
                continue
            priority_score = _signal_priority_score(spec, i, rows, f, side)
            signals.append({
                "symbol": symbol, "status": "SIGNAL", "side": side,
                "timestamp": stamp, "entry": str(close), "stop": str(stop),
                "target": str(target), "tick_size": str(tick),
                "atr14": str(volatility),
                "score": str(priority_score),
                "candidate_composite_score": str(priority_score),
                "runway_r": "2.0",
                "regime_proxy": "DISCOVERY_UNCLASSIFIED",
                "signal_reason": spec["family"],
            })
    signals.sort(key=lambda x: (x["timestamp"], x["symbol"]))
    return signals, dict(skipped)


def _metrics(backtest):
    trades = list(backtest.get("trades") or [])
    count = len(trades)
    if not count:
        return {
            "trades": 0, "win_rate_pct": None, "average_net_r": None,
            "expectancy_net_per_trade": None, "profit_factor": None,
            "max_drawdown_pct": None, "average_win_r": None, "average_loss_r": None,
        }
    # Keep discovery R consistent with backtest trade-level realised_r:
    # net P&L divided by original entry-to-initial-stop price risk.
    # estimated_stop_risk includes cost allowance and is a separate sizing metric.
    r_values = []
    missing_realised_r = 0
    invalid_realised_r = 0
    for trade in trades:
        raw_r = trade.get("realised_r")
        if raw_r is None:
            missing_realised_r += 1
            continue
        try:
            value = dec(raw_r)
            if not value.is_finite():
                invalid_realised_r += 1
                continue
            r_values.append(value)
        except (TypeError, ValueError, ArithmeticError):
            invalid_realised_r += 1
    complete_r_coverage = not missing_realised_r and not invalid_realised_r
    wins = [x for x in r_values if x > 0]
    losses = [-x for x in r_values if x < 0]
    return {
        "trades": count,
        "realised_r_coverage_count": len(r_values),
        "missing_realised_r": missing_realised_r,
        "invalid_realised_r": invalid_realised_r,
        "win_rate_pct": (
            str(Decimal(len(wins)) * 100 / Decimal(count))
            if complete_r_coverage else None
        ),
        "average_net_r": (
            str(sum(r_values, Decimal(0)) / Decimal(count))
            if complete_r_coverage else None
        ),
        "expectancy_net_per_trade": backtest.get("expectancy_net_per_trade"),
        "profit_factor": backtest.get("profit_factor"),
        "max_drawdown_pct": backtest.get("max_drawdown_pct"),
        "average_win_r": str(sum(wins, Decimal(0)) / Decimal(len(wins))) if wins and complete_r_coverage else None,
        "average_loss_r": str(sum(losses, Decimal(0)) / Decimal(len(losses))) if losses and complete_r_coverage else None,
    }


def _evaluate_period(candles_by_symbol, signals, simulation_kwargs, target_mode):
    from services.backtest import simulate_trades
    from services.exchange_calendar import load_nse_holidays, nse_session_schedule
    if not signals:
        return _metrics({}), {"signals": 0, "rejected": 0}
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        raise ValueError("VERIFIED_NSE_CALENDAR_REQUIRED_FOR_DISCOVERY_SIMULATION")
    holidays = calendar.get("holidays") or set()
    special_sessions = calendar.get("special_sessions") or {}
    entry_windows_by_date = {}
    for rows in candles_by_symbol.values():
        for candle in rows:
            session_date = epoch_ist_date(candle["timestamp"])
            session_key = session_date.isoformat()
            if session_key in entry_windows_by_date:
                continue
            schedule = nse_session_schedule(session_date, holidays, special_sessions)
            if schedule is None:
                entry_windows_by_date[session_key] = ()
                continue
            if schedule["kind"] == "REGULAR":
                entry_windows_by_date[session_key] = ENTRY_WINDOWS
            else:
                opening = schedule["open_time"]
                closing = schedule["close_time"]
                window_open = (
                    datetime.combine(session_date, opening)
                    + timedelta(minutes=DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES)
                ).time()
                window_close = (
                    datetime.combine(session_date, closing)
                    - timedelta(minutes=DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES)
                ).time()
                entry_windows_by_date[session_key] = (
                    ((window_open, window_close),) if window_open < window_close else ()
                )
    result = simulate_trades(
        candles_by_symbol, signals, **simulation_kwargs, fixed_cost="0",
        target_mode=target_mode, enforce_slot_limit=False,
        enforce_daily_loss_count=False, entry_windows_by_date=entry_windows_by_date,
    )
    return _metrics(result), {
        "signals": len(signals),
        "rejected": len(result.get("rejected_signals") or []),
    }


def discover_strategies(candles_by_symbol, tick_sizes, *, simulation_kwargs=None,
                        progress_callback=None, coverage_context=None,
                        evaluation_session_dates=None):
    """Rank candidates on development sessions, then report untouched later windows."""
    from services.paper_risk_config import historical_simulation_kwargs
    kwargs = dict(simulation_kwargs or historical_simulation_kwargs())
    kwargs.pop("max_slots", None)
    kwargs.pop("max_daily_losses", None)
    kwargs.pop("enforce_slot_limit", None)
    kwargs.pop("enforce_daily_loss_count", None)
    kwargs.setdefault("slippage_per_share", str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT))

    all_available_dates = sorted({
        epoch_ist_date(row["timestamp"]).isoformat()
        for rows in candles_by_symbol.values() for row in rows
    })
    if evaluation_session_dates is None:
        all_dates = all_available_dates
    else:
        requested_dates = {
            value.isoformat() if hasattr(value, "isoformat") else str(value)
            for value in evaluation_session_dates
        }
        # Keep the full candle prefix for point-in-time feature warm-up, but
        # form development/validation/holdout partitions only from selected
        # evaluation sessions. Warm-up sessions must never become outcomes.
        all_dates = [
            session_date for session_date in all_available_dates
            if session_date in requested_dates
        ]
    warmup_sessions_excluded = len(set(all_available_dates) - set(all_dates))
    if len(all_dates) < DISCOVERY_MINIMUM_SESSIONS:
        return {
            "status": "INSUFFICIENT_HISTORY",
            "sessions_available": len(all_dates),
            "minimum_sessions": DISCOVERY_MINIMUM_SESSIONS,
            "candidates_tested": 0,
            "warning": f"At least {DISCOVERY_MINIMUM_SESSIONS} distinct NSE sessions are required for chronological discovery.",
            "entry_authorized": False, "live_orders_enabled": False,
        }
    train_end = max(1, int(len(all_dates) * float(DISCOVERY_DEVELOPMENT_FRACTION)))
    validation_end = max(train_end + 1, int(len(all_dates) * float(DISCOVERY_VALIDATION_END_FRACTION)))
    validation_end = min(validation_end, len(all_dates)-1)
    train_dates = set(all_dates[:train_end])
    validation_dates = set(all_dates[train_end:validation_end])
    holdout_dates = set(all_dates[validation_end:])
    if not validation_dates or not holdout_dates:
        return {
            "status": "INSUFFICIENT_HISTORY", "sessions_available": len(all_dates),
            "minimum_sessions": DISCOVERY_MINIMUM_SESSIONS, "candidates_tested": 0,
            "warning": "Chronological validation and locked holdout windows could not be formed.",
            "entry_authorized": False, "live_orders_enabled": False,
        }

    date_sets = {
        "development": train_dates,
        "validation": validation_dates,
        "locked_holdout": holdout_dates,
    }
    partitioned = {
        label: {
            symbol: [row for row in rows if epoch_ist_date(row["timestamp"]).isoformat() in dates]
            for symbol, rows in candles_by_symbol.items()
        }
        for label, dates in date_sets.items()
    }
    specs = _candidate_specs()
    # Indicator features are immutable prefix calculations. Compute once per
    # symbol and reuse across every candidate instead of recalculating 12 times.
    feature_cache = {}
    for symbol, raw_rows in candles_by_symbol.items():
        ordered = sorted(raw_rows, key=lambda x: normalize_epoch_seconds(x["timestamp"]))
        feature_cache[symbol] = (ordered, _features(ordered))
    results = []
    total = len(specs)
    for index, spec in enumerate(specs, start=1):
        if progress_callback:
            progress_callback({
                "candidate_index": index, "candidates_total": total,
                "candidate": spec["id"],
                "detail": f"Testing independent candidate {spec['id']} ({index}/{total})",
            })
        full_signals, skipped = _build_candidate_signals(
            candles_by_symbol, tick_sizes, spec, set(all_dates), feature_cache=feature_cache
        )
        period_results = {}
        for label, allowed in date_sets.items():
            signals = [row for row in full_signals
                       if epoch_ist_date(row["timestamp"]).isoformat() in allowed]
            period_candles = {
                symbol: rows for symbol, rows in partitioned[label].items() if rows
            }
            # Do not allow a signal to execute using a candle outside its own
            # chronological partition.
            available = {
                (symbol, normalize_epoch_seconds(row["timestamp"]))
                for symbol, rows in period_candles.items() for row in rows
            }
            signals = [row for row in signals
                       if (row["symbol"], normalize_epoch_seconds(row["timestamp"]) + FIVE_MINUTE_INTERVAL_SECONDS) in available]
            metrics, counts = _evaluate_period(
                period_candles, signals, kwargs, spec["params"]["exit_mode"]
            )
            period_results[label] = {**metrics, **counts}
        results.append({
            "id": spec["id"], "family": spec["family"], "parameters": spec["params"],
            "development": period_results["development"],
            "validation": period_results["validation"],
            "locked_holdout": period_results["locked_holdout"],
            "signal_generation_skips": skipped,
        })

    # Selection uses development data only. Validation/holdout are evidence,
    # never ranking inputs. A low sample count cannot produce a recommendation.
    eligible = [row for row in results
                if row["development"]["trades"] >= MINIMUM_DISCOVERY_DEVELOPMENT_TRADES
                and row["development"]["average_net_r"] is not None]
    eligible.sort(
        key=lambda row: (
            Decimal(row["development"]["average_net_r"]),
            Decimal(str(row["development"]["profit_factor"] or 0)),
            -Decimal(str(row["development"]["max_drawdown_pct"] or 100)),
        ),
        reverse=True,
    )
    for rank, row in enumerate(eligible, start=1):
        row["development_rank"] = rank
    selected = eligible[0] if eligible else None
    coverage_context = dict(coverage_context or {})
    coverage_complete = coverage_context.get("complete") is True
    robust = bool(
        coverage_complete
        and selected
        and Decimal(str(selected["development"]["average_net_r"])) > 0
        and selected["validation"]["trades"] >= MINIMUM_DISCOVERY_VALIDATION_TRADES
        and selected["locked_holdout"]["trades"] >= MINIMUM_DISCOVERY_HOLDOUT_TRADES
        and selected["validation"]["average_net_r"] is not None
        and Decimal(str(selected["validation"]["average_net_r"])) > 0
        and selected["locked_holdout"]["average_net_r"] is not None
        and Decimal(str(selected["locked_holdout"]["average_net_r"])) > 0
    )
    discovery_status = (
        "CANDIDATE_PASSED_BASIC_CHRONOLOGICAL_CHECKS" if robust else
        "CANDIDATE_ON_INCOMPLETE_COVERAGE" if selected and not coverage_complete else
        "CANDIDATES_FOUND_BUT_NOT_VALIDATED" if selected else
        "NO_CANDIDATE_WITH_MINIMUM_DEVELOPMENT_SAMPLE"
    )
    return {
        "status": discovery_status,
        "coverage": {
            "status": "COMPLETE" if coverage_complete else
                      str(coverage_context.get("status") or "UNKNOWN"),
            "complete": coverage_complete,
            "symbols_expected": coverage_context.get("symbols_expected"),
            "symbols_with_valid_intraday": coverage_context.get("symbols_with_valid_intraday"),
            "symbols_with_valid_daily": coverage_context.get("symbols_with_valid_daily"),
            "symbols_missing_or_invalid": coverage_context.get("symbols_missing_or_invalid") or [],
            "note": (
                "Robustness status requires complete expected-universe daily and intraday history. "
                "Subset results remain exploratory and cannot be labelled robust."
            ),
        },
        "sessions": {
            "total": len(all_dates),
            "evaluation_window_start": all_dates[0],
            "evaluation_window_end": all_dates[-1],
            "warmup_sessions_excluded": warmup_sessions_excluded,
            "development": len(train_dates),
            "validation": len(validation_dates), "locked_holdout": len(holdout_dates),
            "development_start": all_dates[0],
            "development_end": all_dates[train_end-1],
            "validation_start": all_dates[train_end],
            "validation_end": all_dates[validation_end-1],
            "locked_holdout_start": all_dates[validation_end],
            "locked_holdout_end": all_dates[-1],
        },
        "candidates_tested": len(results),
        "candidate_space": {
            "families": ["EMA_TREND_CROSS", "DONCHIAN_BREAKOUT", "VWAP_RECLAIM",
                         "RSI_MEAN_REVERSION", "OPENING_RANGE_BREAKOUT"],
            "exit_modes": ["TRAILING_STOP_EOD", "FIXED_TARGET"],
            "parameter_variants": total,
            "selection_metric": "DEVELOPMENT_AVERAGE_NET_R_WITH_PROFIT_FACTOR_AND_DRAWDOWN_TIEBREAK",
            "holdout_usage": "POST_RANKING_CONFIRMATION; HOLDOUT_METRICS_FOR_ALL_CANDIDATES_ARE_DISPLAYED_FOR_AUDIT_ONLY; DO_NOT_SELECT_FROM_HOLDOUT",
        },
        "selected_candidate": selected,
        "leaderboard": sorted(results, key=lambda row: row.get("development_rank", 9999))[:10],
        "recommendation": (
            "Candidate passed minimum sample and positive mean net-R checks in development, validation and locked holdout with complete expected-universe history. This is a screening result only, not proof of robust profitability or deployment readiness."
            if robust else
            "No candidate is validated for adoption. Incomplete or unknown universe coverage prevents a robustness claim; treat subset rankings as exploratory."
        ),
        "method": "PREFIX_ONLY_COMPLETED_5M_FEATURES_CHRONOLOGICAL_60_20_20",
        "simulation_assumptions": {
            "max_concurrent_positions": None,
            "maximum_daily_losses": None,
            "slot_and_daily_loss_count_governance": "DISABLED_FOR_INDEPENDENT_CANDIDATE_RESEARCH",
            "other_risk_controls": (
                "PER_TRADE_RISK_MARGIN_PARTICIPATION_AGGREGATE_STOP_RISK_DAILY_LOSS_PERCENTAGE_WEEKLY_LOSS_PEAK_DRAWDOWN_AND_CONSECUTIVE_LOSS_CONTROLS_REMAIN_ENABLED"
            ),
            "interpretation": (
                "Candidate metrics omit concurrent-slot and daily losing-trade-count halts, "
                "but retain other simulator risk, margin, and participation controls. They "
                "are not deployable portfolio performance estimates."
            ),
        },
        "limitations": [
            "Independent discovery simulations deliberately omit the concurrent-slot limit and maximum daily losing-trade-count halt. Other simulator risk, margin, participation, daily percentage-loss, weekly-loss, drawdown, and consecutive-loss controls remain enabled.",
            "This is an independent research signal generator, not a replica of the production scanner.",
            "Only five interpretable intraday strategy families and a small declared parameter grid are searched; it is not an exhaustive search of all possible strategies.",
            "Historical bid/ask spread, depth, queue position, intraday VIX/breadth, and broker-specific fills are unavailable.",
            "OHLC ambiguity is handled by the existing conservative backtest simulator; no synthetic candles are used.",
            "The locked holdout is reported once per run but repeated research runs can eventually overfit it; reserve a newer unseen period for final confirmation.",
            "A candidate needs at least 20 trades in each out-of-sample split to pass the preliminary robustness gate; 30+ trades per split and multiple market regimes are preferable.",
        ],
        "entry_authorized": False, "live_orders_enabled": False,
    }
