"""Independent, research-only strategy discovery over verified historical candles.

This module deliberately does not call the production strategy engine. It builds
alternative point-in-time signal families from completed 5m OHLCV prefixes,
then evaluates them with the same conservative portfolio simulator and costs.
"""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from zoneinfo import ZoneInfo

from core.time_utils import normalize_epoch_seconds, epoch_ist_date, epoch_datetime
from services.strategy_engine import dec, ema, rsi, adx, atr, vwap, relative_volume

IST = ZoneInfo("Asia/Kolkata")


def _session_time(row):
    return epoch_datetime(row["timestamp"]).astimezone(IST).time().replace(tzinfo=None)


def _features(rows):
    closes = [dec(x["close"]) for x in rows]
    ema9, ema21, ema50 = ema(closes, 9), ema(closes, 21), ema(closes, 50)
    rsi14, adx14, atr14 = rsi(closes, 14), adx(rows, 14), atr(rows, 14)
    vwap_values, rvol = vwap(rows), relative_volume(rows, 20)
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
        if opening_count < 3:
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
    for adx_floor in (16, 20, 24):
        specs.append({
            "id": f"EMA_TREND_ADX_{adx_floor}",
            "family": "EMA_TREND_CROSS",
            "params": {"adx_min": adx_floor, "fast_ema": 9, "slow_ema": 21},
        })
    for lookback, rvol_floor in ((12, 1.2), (20, 1.5)):
        specs.append({
            "id": f"DONCHIAN_{lookback}_RVOL_{rvol_floor}",
            "family": "DONCHIAN_BREAKOUT",
            "params": {"lookback": lookback, "rvol_min": rvol_floor, "adx_min": 16},
        })
    for rvol_floor in (1.0, 1.3):
        specs.append({
            "id": f"VWAP_RECLAIM_RVOL_{rvol_floor}",
            "family": "VWAP_RECLAIM",
            "params": {"rvol_min": rvol_floor},
        })
    for rsi_level in (25, 30, 35):
        specs.append({
            "id": f"RSI_REVERSAL_{rsi_level}",
            "family": "RSI_MEAN_REVERSION",
            "params": {"oversold": rsi_level, "overbought": 100-rsi_level},
        })
    for rvol_floor in (1.0, 1.3):
        specs.append({
            "id": f"OPENING_RANGE_RVOL_{rvol_floor}",
            "family": "OPENING_RANGE_BREAKOUT",
            "params": {"opening_bars": 3, "rvol_min": rvol_floor},
        })
    expanded = []
    for spec in specs:
        for exit_mode in ("TRAILING_STOP_EOD", "FIXED_TARGET"):
            expanded.append({
                "id": spec["id"] + "_" + exit_mode,
                "family": spec["family"],
                "params": {**spec["params"], "stop_atr_multiple": 1.2,
                           "minimum_stop_pct": 0.45, "maximum_stop_pct": 1.5,
                           "target_r": 2, "exit_mode": exit_mode},
            })
    return expanded


def _signal_side(spec, i, rows, f):
    if i < 51 or i == 0:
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
        if pe9 <= pe21 and e9 > e21 and c > e50 and rsi_now >= 50:
            return "LONG"
        if pe9 >= pe21 and e9 < e21 and c < e50 and rsi_now <= 50:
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
        if p <= pvw and c > vw and e9 > e21 and rsi_now >= 48:
            return "LONG"
        if p >= pvw and c < vw and e9 < e21 and rsi_now <= 52:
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
    score = Decimal(50)
    if family == "EMA_TREND_CROSS":
        alignment = max(Decimal(0), (e9-e21 if side == "LONG" else e21-e9) / volatility)
        rsi_alignment = max(Decimal(0), (rsi_now-50 if side == "LONG" else 50-rsi_now))
        score += min(Decimal(20), max(Decimal(0), ax-Decimal(str(params["adx_min"]))) * Decimal(".8"))
        score += min(Decimal(15), alignment * Decimal(20))
        score += min(Decimal(10), rsi_alignment * Decimal(".5"))
    elif family == "DONCHIAN_BREAKOUT":
        n = int(params["lookback"])
        boundary = max(dec(x["high"]) for x in rows[i-n:i]) if side == "LONG" else min(dec(x["low"]) for x in rows[i-n:i])
        extension = max(Decimal(0), (close-boundary if side == "LONG" else boundary-close) / volatility)
        score += min(Decimal(20), extension * Decimal(20))
        score += min(Decimal(15), rv * Decimal(7))
        score += min(Decimal(10), ax * Decimal(".35"))
    elif family == "VWAP_RECLAIM":
        vw = f["vwap"][i]
        reclaim = max(Decimal(0), (close-vw if side == "LONG" else vw-close) / volatility)
        alignment = max(Decimal(0), (e9-e21 if side == "LONG" else e21-e9) / volatility)
        score += min(Decimal(20), reclaim * Decimal(20))
        score += min(Decimal(15), rv * Decimal(8))
        score += min(Decimal(10), alignment * Decimal(15))
    elif family == "RSI_MEAN_REVERSION":
        threshold = Decimal(str(params["oversold"] if side == "LONG" else params["overbought"]))
        previous = f["rsi"][i-1]
        reversal = max(Decimal(0), (rsi_now-threshold if side == "LONG" else threshold-rsi_now))
        penetration = max(Decimal(0), (threshold-previous if side == "LONG" else previous-threshold))
        score += min(Decimal(25), reversal * Decimal("1.5"))
        score += min(Decimal(15), penetration * Decimal(".75"))
    elif family == "OPENING_RANGE_BREAKOUT":
        high, low, _ = f["opening_range"][i]
        boundary = high if side == "LONG" else low
        extension = max(Decimal(0), (close-boundary if side == "LONG" else boundary-close) / volatility)
        score += min(Decimal(25), extension * Decimal(25))
        score += min(Decimal(15), rv * Decimal(8))
    return max(Decimal(0), min(Decimal(100), score)).quantize(Decimal(".01"))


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
        if len(rows) < 80:
            skipped["INSUFFICIENT_WARMUP"] += 1
            continue
        try:
            tick = dec(tick_sizes.get(symbol) or "0")
        except (TypeError, ValueError, ArithmeticError):
            tick = Decimal(0)
        if tick <= 0:
            skipped["TICK_SIZE_UNAVAILABLE"] += 1
            continue
        for i in range(51, len(rows)-1):
            row = rows[i]
            stamp = normalize_epoch_seconds(row["timestamp"])
            if epoch_ist_date(stamp).isoformat() not in allowed_dates:
                continue
            local_time = _session_time(row)
            schedule = nse_session_schedule(epoch_ist_date(stamp), holidays, special_sessions)
            if schedule is None:
                skipped["UNVERIFIED_OR_NON_SESSION_DATE"] += 1
                continue
            if schedule["kind"] == "REGULAR":
                window_open = datetime.strptime("09:45", "%H:%M").time()
                window_close = datetime.strptime("14:45", "%H:%M").time()
            else:
                # Short special sessions need a smaller warm-up and end buffer;
                # keep the first three opening-range bars out of signal generation.
                opening = schedule["open_time"]
                closing = schedule["close_time"]
                window_open = (datetime.combine(epoch_ist_date(stamp), opening)
                               + __import__("datetime").timedelta(minutes=15)).time()
                window_close = (datetime.combine(epoch_ist_date(stamp), closing)
                                - __import__("datetime").timedelta(minutes=15)).time()
            if not (window_open <= local_time < window_close):
                continue
            side = _signal_side(spec, i, rows, f)
            if side is None:
                continue
            close, volatility = dec(row["close"]), f["atr"][i]
            if volatility is None or volatility <= 0:
                skipped["ATR_UNAVAILABLE"] += 1
                continue
            stop_atr_multiple = Decimal(str(spec["params"].get("stop_atr_multiple", 1.2)))
            minimum_stop_pct = Decimal(str(spec["params"].get("minimum_stop_pct", 0.45)))
            maximum_stop_pct = Decimal(str(spec["params"].get("maximum_stop_pct", 1.5)))
            distance = max(volatility * stop_atr_multiple, close * minimum_stop_pct / Decimal(100))
            if distance > close * maximum_stop_pct / Decimal(100):
                skipped["STOP_DISTANCE_OVER_1_50_PERCENT"] += 1
                continue
            stop_raw = close - distance if side == "LONG" else close + distance
            target_r = Decimal(str(spec["params"].get("target_r", 2)))
            target_raw = close + distance * target_r if side == "LONG" else close - distance * target_r
            stop_round = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
            target_round = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
            stop = (stop_raw / tick).to_integral_value(rounding=stop_round) * tick
            target = (target_raw / tick).to_integral_value(rounding=target_round) * tick
            if stop <= 0 or target <= 0:
                skipped["INVALID_TICK_ROUNDED_LEVELS"] += 1
                continue
            signals.append({
                "symbol": symbol, "status": "SIGNAL", "side": side,
                "timestamp": stamp, "entry": str(close), "stop": str(stop),
                "target": str(target), "score": str(_signal_priority_score(spec, i, rows, f, side)), "runway_r": "2.0",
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
    r_values = []
    for trade in trades:
        risk = dec(trade.get("estimated_stop_risk") or 0)
        r_values.append(dec(trade.get("net_pnl") or 0) / risk if risk > 0 else Decimal(0))
    wins = [x for x in r_values if x > 0]
    losses = [-x for x in r_values if x < 0]
    return {
        "trades": count,
        "win_rate_pct": str(Decimal(len(wins)) * 100 / Decimal(count)),
        "average_net_r": str(sum(r_values, Decimal(0)) / Decimal(count)),
        "expectancy_net_per_trade": backtest.get("expectancy_net_per_trade"),
        "profit_factor": backtest.get("profit_factor"),
        "max_drawdown_pct": backtest.get("max_drawdown_pct"),
        "average_win_r": str(sum(wins, Decimal(0)) / Decimal(len(wins))) if wins else None,
        "average_loss_r": str(sum(losses, Decimal(0)) / Decimal(len(losses))) if losses else None,
    }


def _evaluate_period(candles_by_symbol, signals, simulation_kwargs, target_mode):
    from services.backtest import simulate_trades
    if not signals:
        return _metrics({}), {"signals": 0, "rejected": 0}
    result = simulate_trades(
        candles_by_symbol, signals, **simulation_kwargs, fixed_cost="0",
        target_mode=target_mode,
    )
    return _metrics(result), {
        "signals": len(signals),
        "rejected": len(result.get("rejected_signals") or []),
    }


def discover_strategies(candles_by_symbol, tick_sizes, *, simulation_kwargs=None,
                        progress_callback=None, coverage_context=None):
    """Rank candidates on development sessions, then report untouched later windows."""
    from services.paper_risk_config import historical_simulation_kwargs
    kwargs = dict(simulation_kwargs or historical_simulation_kwargs())
    kwargs.pop("max_slots", None)
    kwargs.pop("max_daily_losses", None)
    kwargs.setdefault("slippage_per_share", "0.05")

    all_dates = sorted({
        epoch_ist_date(row["timestamp"]).isoformat()
        for rows in candles_by_symbol.values() for row in rows
    })
    if len(all_dates) < 15:
        return {
            "status": "INSUFFICIENT_HISTORY",
            "sessions_available": len(all_dates),
            "minimum_sessions": 15,
            "candidates_tested": 0,
            "warning": "At least 15 distinct NSE sessions are required for chronological discovery.",
            "entry_authorized": False, "live_orders_enabled": False,
        }
    train_end = max(1, int(len(all_dates) * 0.60))
    validation_end = max(train_end + 1, int(len(all_dates) * 0.80))
    validation_end = min(validation_end, len(all_dates)-1)
    train_dates = set(all_dates[:train_end])
    validation_dates = set(all_dates[train_end:validation_end])
    holdout_dates = set(all_dates[validation_end:])
    if not validation_dates or not holdout_dates:
        return {
            "status": "INSUFFICIENT_HISTORY", "sessions_available": len(all_dates),
            "minimum_sessions": 15, "candidates_tested": 0,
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
                       if (row["symbol"], normalize_epoch_seconds(row["timestamp"]) + 300) in available]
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
                if row["development"]["trades"] >= 5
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
        and selected["validation"]["trades"] >= 20
        and selected["locked_holdout"]["trades"] >= 20
        and Decimal(str(selected["validation"]["average_net_r"] or "-999")) > 0
        and Decimal(str(selected["locked_holdout"]["average_net_r"] or "-999")) > 0
    )
    discovery_status = (
        "ROBUST_CANDIDATE_FOUND" if robust else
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
            "total": len(all_dates), "development": len(train_dates),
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
        },
        "selected_candidate": selected,
        "leaderboard": sorted(results, key=lambda row: row.get("development_rank", 9999))[:10],
        "recommendation": (
            "Candidate passed minimum development, validation and locked-holdout sample gates with positive average net R in both later periods and complete expected-universe history."
            if robust else
            "No candidate is validated for adoption. Incomplete or unknown universe coverage prevents a robustness claim; treat subset rankings as exploratory."
        ),
        "method": "PREFIX_ONLY_COMPLETED_5M_FEATURES_CHRONOLOGICAL_60_20_20",
        "limitations": [
            "This is an independent research signal generator, not a replica of the production scanner.",
            "Only five interpretable intraday strategy families and a small declared parameter grid are searched; it is not an exhaustive search of all possible strategies.",
            "Historical bid/ask spread, depth, queue position, intraday VIX/breadth, and broker-specific fills are unavailable.",
            "OHLC ambiguity is handled by the existing conservative backtest simulator; no synthetic candles are used.",
            "The locked holdout is reported once per run but repeated research runs can eventually overfit it; reserve a newer unseen period for final confirmation.",
            "A candidate needs at least 20 trades in each out-of-sample split to pass the preliminary robustness gate; 30+ trades per split and multiple market regimes are preferable.",
        ],
        "entry_authorized": False, "live_orders_enabled": False,
    }
