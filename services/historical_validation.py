"""Point-in-time historical strategy replay and validation helpers.

This module consumes completed FYERS candles only. Every decision is evaluated
from a prefix ending at the trigger candle; future candles are used only by the
execution simulator after a signal has been timestamped.
"""
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from services.strategy_engine import evaluate_setup, aggregate_15m, dec
from services.market_context import relative_strength_score, time_of_day_relative_volume
from services.scan_validation import validate_candles, evaluate_two_r_outcome, summarize_two_r_outcomes
from core.time_utils import normalize_epoch_seconds, epoch_ist_date, epoch_datetime

IST = ZoneInfo("Asia/Kolkata")


def _daily_before(rows, session_date):
    return [x for x in rows if epoch_ist_date(x["timestamp"]) < session_date]


def _daily_context(rows, session_date):
    if len(rows) < 21:
        return None
    # Do not silently carry an old daily snapshot forward as if it were the
    # immediately preceding completed exchange session.
    if (session_date - epoch_ist_date(rows[-1]["timestamp"])).days > 4:
        return None
    sample = rows[-14:]
    ranges = [dec(x["high"]) - dec(x["low"]) for x in sample]
    adr = sum(ranges, Decimal(0)) / Decimal(len(ranges))
    previous = rows[-1]
    return adr, [previous["high"], previous["low"]]


def _same_session(rows, session_date):
    return [x for x in rows if epoch_ist_date(x["timestamp"]) == session_date]

def filter_nse_session_candles(candles_by_symbol, holidays):
    """Remove provider bars dated outside an NSE cash-market session.

    Misaligned timestamps are data-integrity errors and are rejected, not
    rounded. Excluded weekend/holiday/out-of-hours rows are counted so the
    historical report exposes provider data contamination.
    """
    from datetime import time as clock_time

    filtered = {}
    diagnostics = {"input_candles": 0, "accepted_candles": 0,
                   "excluded_non_session_candles": 0, "excluded_by_symbol": {},
                   "excluded_samples": []}
    for symbol, rows in candles_by_symbol.items():
        accepted = []
        excluded = 0
        for row in rows:
            ts = normalize_epoch_seconds(row["timestamp"])
            if ts % 300:
                raise ValueError(f"Misaligned 5-minute candle for {symbol}: {ts}")
            local = datetime.fromtimestamp(ts, timezone.utc).astimezone(IST)
            session_day = local.date()
            in_session = clock_time(9, 15) <= local.time().replace(tzinfo=None) <= clock_time(15, 25)
            trading_day = session_day.weekday() < 5 and session_day.isoformat() not in holidays
            diagnostics["input_candles"] += 1
            if not trading_day or not in_session:
                excluded += 1
                if len(diagnostics["excluded_samples"]) < 20:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": ts,
                        "local_time": local.isoformat(),
                        "reason": "NON_NSE_TRADING_DAY" if not trading_day else "OUTSIDE_NSE_CASH_SESSION",
                    })
                continue
            accepted.append(row)
        filtered[symbol] = accepted
        if excluded:
            diagnostics["excluded_by_symbol"][symbol] = excluded
        diagnostics["accepted_candles"] += len(accepted)
        diagnostics["excluded_non_session_candles"] += excluded
    return filtered, diagnostics




def _classify_daily_regime(index_daily):
    if len(index_daily) < 21:
        return "INSUFFICIENT_CONTEXT"
    old = dec(index_daily[-21]["close"])
    last = dec(index_daily[-1]["close"])
    change = (last / old - 1) * 100 if old > 0 else Decimal(0)
    if change >= Decimal("1.5"):
        return "BULLISH_DAILY_PROXY"
    if change <= Decimal("-1.5"):
        return "BEARISH_DAILY_PROXY"
    return "SIDEWAYS_DAILY_PROXY"


def _historical_symbol_worker(payload):
    """Process-isolated replay for one symbol; returns data only."""
    symbol, candles, daily, tick_size, index_daily, minimum_score = payload
    return generate_point_in_time_signals(
        {symbol: candles}, {symbol: daily}, {symbol: tick_size}, index_daily,
        minimum_score=minimum_score, progress_callback=None, _allow_process_pool=False)


def generate_point_in_time_signals(candles_by_symbol, daily_by_symbol, tick_sizes,
                                   index_daily, *, minimum_score=75, progress_callback=None,
                                   _allow_process_pool=True):
    """Replay the existing setup engine at each completed 5m close, without look-ahead.

    Historical spread/depth, live breadth, VIX and production regime are not
    reconstructed. Scores use the strategy's conservative 0.08% spread ceiling.
    """
    signals = []
    diagnostics = {"symbols_requested": len(candles_by_symbol), "symbols_valid": 0,
                   "bars_evaluated": 0, "signals": 0, "symbols_skipped": {},
                   "candidate_funnel": {"bars_seen": 0, "setup_evaluations": 0,
                       "setup_status_counts": {}, "rejections_by_stage": {},
                       "setup_failure_counts": {}, "setup_stage_totals": {
                           "windows_tested": 0, "directional_impulses": 0,
                           "pullbacks_in_range": 0, "directional_trigger_bars": 0,
                           "valid_triggers": 0, "score_passes": 0,
                           "runway_passes": 0, "stop_distance_failures": 0,
                           "runway_failures": 0, "level_validation_failures": 0,
                       }},
                   "regime_proxy_method": "POINT_IN_TIME_PRIOR_COMPLETED_DAILY_BARS"}
    from services.market_data import WATCHLIST
    max_symbols = len(WATCHLIST)
    if len(candles_by_symbol) > max_symbols:
        raise ValueError(
            f"Historical replay is limited to the configured universe ({max_symbols} symbols)."
        )
    total_symbols = max(1, len(candles_by_symbol))
    # Historical symbol replays are independent. Use a small process pool for
    # CPU-bound Python work (threads would contend on the GIL); merge results
    # in the parent process so diagnostics/progress remain race-free.
    if _allow_process_pool and len(candles_by_symbol) > 1:
        items = list(candles_by_symbol.items())
        tasks = [(symbol, raw5, daily_by_symbol.get(symbol, []),
                  tick_sizes.get(symbol), index_daily, minimum_score)
                 for symbol, raw5 in items]
        completed = 0
        combined = []
        try:
            with ProcessPoolExecutor(max_workers=min(2, len(tasks))) as pool:
                futures = {pool.submit(_historical_symbol_worker, task): task[0] for task in tasks}
                for future in as_completed(futures):
                    symbol = futures[future]
                    result = future.result()
                    combined.append(result)
                    completed += 1
                    if progress_callback:
                        part = result["diagnostics"]
                        progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": symbol,
                            "symbols_completed": completed, "symbols_total": total_symbols,
                            "bars_evaluated": sum(x["diagnostics"]["bars_evaluated"] for x in combined),
                            "detail": f"Completed {symbol} ({completed}/{total_symbols})"})
        except Exception:
            # Process startup, serialization and worker failures are platform-
            # dependent (notably Windows spawn); retry the complete replay in
            # process so no partially merged result escapes.
            # Fall back to the exact sequential implementation, not a partial result.
            return generate_point_in_time_signals(
                candles_by_symbol, daily_by_symbol, tick_sizes, index_daily,
                minimum_score=minimum_score, progress_callback=progress_callback,
                _allow_process_pool=False)
        for part in combined:
            signals.extend(part["signals"])
            diag = part["diagnostics"]
            diagnostics["symbols_valid"] += diag["symbols_valid"]
            diagnostics["bars_evaluated"] += diag["bars_evaluated"]
            diagnostics["symbols_skipped"].update(diag["symbols_skipped"])
            for key, value in diag.get("candidate_funnel", {}).items():
                if isinstance(value, dict):
                    target = diagnostics["candidate_funnel"].setdefault(key, {})
                    for name, count in value.items():
                        target[name] = target.get(name, 0) + count
                else:
                    diagnostics["candidate_funnel"][key] = diagnostics["candidate_funnel"].get(key, 0) + value
        signals.sort(key=lambda x: (x["timestamp"], x["symbol"]))
        diagnostics["signals"] = len(signals)
        if progress_callback:
            progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": None,
                "symbols_completed": total_symbols, "symbols_total": total_symbols,
                "bars_evaluated": diagnostics["bars_evaluated"],
                "detail": f"Point-in-time replay complete · {diagnostics['bars_evaluated']} evaluated bars"})
        return {"signals": signals, "diagnostics": diagnostics,
                "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
                "limitations": [
                    "Historical bid/ask, L2 depth and executable liquidity are unavailable; the 0.08% maximum spread is used as a conservative score input, not as an observed spread.",
                    "Historical live breadth, India VIX intraday regime, production regime hysteresis and historical portfolio risk observations are not reconstructed.",
                    "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL filters are evaluated point-in-time, but sector-cap ranking is not replayed as a synchronized cross-sectional rank at every historical bar.",
                    "The replay uses the 75-point baseline threshold; production's weak-regime adaptive 82-point threshold is not historically reconstructed.",
                    "The per-signal regime label is calculated only from NIFTY daily candles completed before that signal session; it is a simple 20-session proxy, not the production intraday regime filter.",
                ],
                "entry_authorized": False, "live_orders_enabled": False}
    for symbol_index, (symbol, raw5) in enumerate(candles_by_symbol.items(), start=1):
        if progress_callback:
            progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": symbol,
                "symbols_completed": symbol_index - 1, "symbols_total": total_symbols,
                "bars_evaluated": diagnostics["bars_evaluated"],
                "detail": f"Preparing replay for {symbol} ({symbol_index}/{total_symbols})"})
        rows = sorted(raw5, key=lambda x: normalize_epoch_seconds(x["timestamp"]))
        check = validate_candles(rows, interval_seconds=300)
        if not check["valid"]:
            diagnostics["symbols_skipped"][symbol] = "INVALID_5M_CANDLE_SERIES"
            continue
        daily = sorted(daily_by_symbol.get(symbol, []),
                       key=lambda x: normalize_epoch_seconds(x["timestamp"]))
        daily_check = validate_candles(daily)
        if not daily_check["valid"] or len(daily) < 21:
            diagnostics["symbols_skipped"][symbol] = "INSUFFICIENT_OR_INVALID_DAILY_HISTORY"
            continue
        tick = tick_sizes.get(symbol)
        if tick is None or dec(tick) <= 0:
            diagnostics["symbols_skipped"][symbol] = "VERIFIED_TICK_SIZE_MISSING"
            continue
        diagnostics["symbols_valid"] += 1
        symbol_bars_evaluated = 0
        # Prepare immutable daily/index context once per exchange session.
        # Keep the 5m prefix and complete 15m bars incrementally rather than
        # rebuilding/aggregating the entire history for every trigger bar.
        session_context = {}
        prefix = []
        prefix15 = []
        session_rows = []
        active_session = None
        session_high = None
        session_low = None
        funnel = diagnostics["candidate_funnel"]
        stage_rejections = funnel["rejections_by_stage"]
        setup_status_counts = funnel["setup_status_counts"]

        def reject_stage(reason):
            stage_rejections[reason] = stage_rejections.get(reason, 0) + 1

        for i, candle in enumerate(rows):
            trigger = candle
            prefix.append(candle)
            funnel["bars_seen"] += 1
            session_date = epoch_ist_date(candle["timestamp"])
            if session_date != active_session:
                active_session = session_date
                session_rows = []
                session_high = None
                session_low = None
                session_context.setdefault(session_date, None)
            session_rows.append(candle)
            candle_high = dec(candle["high"])
            candle_low = dec(candle["low"])
            session_high = candle_high if session_high is None else max(session_high, candle_high)
            session_low = candle_low if session_low is None else min(session_low, candle_low)
            if len(prefix) >= 3:
                completed_15m = aggregate_15m(prefix[-3:])
                if completed_15m:
                    prefix15.extend(completed_15m)
            if i < 40 or len(session_rows) < 5:
                reject_stage("INSUFFICIENT_5M_WARMUP_OR_SESSION_BARS")
                continue
            context = session_context[session_date]
            if context is None:
                prior_daily = _daily_before(daily, session_date)
                daily_context = _daily_context(prior_daily, session_date)
                if daily_context is None:
                    session_context[session_date] = False
                    reject_stage("DAILY_CONTEXT_UNAVAILABLE")
                    continue
                adr_abs, obstacles = daily_context
                index_asof = _daily_before(index_daily, session_date)
                rs20 = relative_strength_score(prior_daily, index_asof, 20)
                rs5 = relative_strength_score(prior_daily, index_asof, 5)
                if rs20 is None or rs5 is None:
                    session_context[session_date] = False
                    reject_stage("RELATIVE_STRENGTH_CONTEXT_UNAVAILABLE")
                    continue
                adr_pct = sum(((dec(x["high"]) - dec(x["low"])) / dec(x["close"]) * 100
                               for x in prior_daily[-14:]), Decimal(0)) / Decimal(14)
                avg_turnover = sum((dec(x["close"]) * dec(x["volume"])
                                    for x in prior_daily[-20:]), Decimal(0)) / Decimal(20)
                prior_close = dec(prior_daily[-1]["close"])
                day_open = dec(session_rows[0]["open"])
                gap_pct = abs(day_open - prior_close) / prior_close * 100 if prior_close > 0 else Decimal(100)
                context = {
                    "adr_abs": adr_abs, "obstacles": obstacles,
                    "relative_strength": (rs20 + rs5) / Decimal(2),
                    "adr_pct": adr_pct, "average_turnover": avg_turnover,
                    "gap_pct": gap_pct, "day_open": day_open,
                }
                session_context[session_date] = context
            if context is False:
                reject_stage("SESSION_CONTEXT_INVALID")
                continue
            if len(prefix15) < 30:
                reject_stage("15M_WARMUP_INSUFFICIENT")
                continue
            current_close = dec(candle["close"])
            day_range = session_high - session_low
            if not Decimal("150") <= current_close <= Decimal("3500"):
                reject_stage("PRICE_OUT_OF_RANGE")
                continue
            if context["average_turnover"] < Decimal("50000000"):
                reject_stage("AVERAGE_TURNOVER_BELOW_FLOOR")
                continue
            if context["adr_pct"] < Decimal("1.5"):
                reject_stage("ADR_BELOW_FLOOR")
                continue
            if context["gap_pct"] > max(Decimal("3.5"), Decimal("2") * context["adr_pct"]):
                reject_stage("OPENING_GAP_EXCEEDED")
                continue
            tod_rvol = time_of_day_relative_volume(
                prefix, lookback=20, allow_partial_current_session=True)
            if tod_rvol is None:
                reject_stage("TIME_OF_DAY_RVOL_UNAVAILABLE")
                continue
            spread = Decimal(".08")
            turnover_component = min(Decimal(100), context["average_turnover"] / Decimal("50000000") * 100)
            spread_component = max(Decimal(0), Decimal(100) - spread / Decimal(".08") * 100)
            liquidity = turnover_component * Decimal(".70") + spread_component * Decimal(".30")
            result = evaluate_setup(
                symbol, prefix, prefix15, tick_size=tick, obstacles=context["obstacles"],
                adr_abs=context["adr_abs"], day_range=day_range, day_open=context["day_open"],
                relative_strength=context["relative_strength"], liquidity=liquidity,
                spread_pct=str(spread), minimum_score=minimum_score,
                session_candles=session_rows, time_of_day_rvol=tod_rvol)
            funnel["setup_evaluations"] += 1
            setup_status = str(result.get("status") or "UNKNOWN")
            setup_status_counts[setup_status] = setup_status_counts.get(setup_status, 0) + 1
            setup_detail = result.get("setup_diagnostics") or {}
            for metric in funnel["setup_stage_totals"]:
                value = setup_detail.get(metric, 0)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    funnel["setup_stage_totals"][metric] += int(value)
            diagnostics["bars_evaluated"] += 1
            symbol_bars_evaluated += 1
            if progress_callback and (symbol_bars_evaluated == 1 or symbol_bars_evaluated % 25 == 0):
                progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": symbol,
                    "symbols_completed": symbol_index - 1, "symbols_total": total_symbols,
                    "symbol_bars_evaluated": symbol_bars_evaluated,
                    "bars_evaluated": diagnostics["bars_evaluated"],
                    "detail": f"Replaying {symbol} ({symbol_index}/{total_symbols}) · {symbol_bars_evaluated} evaluated bars"})
            if result.get("status") != "SIGNAL":
                reason = str(
                    setup_detail.get("failure_reason")
                    or result.get("reason")
                    or result.get("rejection_reason")
                    or setup_status
                )
                failed_stage = str(setup_detail.get("failed_stage") or "SETUP")
                failure_key = failed_stage + ":" + reason
                failures = funnel["setup_failure_counts"]
                failures[failure_key] = failures.get(failure_key, 0) + 1
                reject_stage("SETUP:" + failure_key)
                continue
            signal_ts = normalize_epoch_seconds(trigger["timestamp"])
            signals.append({
                "symbol": symbol, "status": "SIGNAL", "side": result["side"],
                "timestamp": signal_ts, "entry": result["entry_reference"],
                "stop": result["stop_loss"], "target": result["target_price"],
                "score": result.get("score"), "runway_r": result.get("runway_r"),
                "tick_size": str(tick),
                "regime_proxy": _classify_daily_regime(_daily_before(index_daily, session_date)),
                "signal_reason": "POINT_IN_TIME_STRATEGY_ENGINE_REPLAY",
            })
    signals.sort(key=lambda x: (x["timestamp"], x["symbol"]))
    if progress_callback:
        progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": None,
            "symbols_completed": total_symbols, "symbols_total": total_symbols,
            "bars_evaluated": diagnostics["bars_evaluated"],
            "detail": f"Point-in-time replay complete · {diagnostics['bars_evaluated']} evaluated bars"})
    diagnostics["signals"] = len(signals)
    return {"signals": signals, "diagnostics": diagnostics,
            "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
            "limitations": [
                "Historical bid/ask, L2 depth and executable liquidity are unavailable; the 0.08% maximum spread is used as a conservative score input, not as an observed spread.",
                "Historical live breadth, India VIX intraday regime, production regime hysteresis and historical portfolio risk observations are not reconstructed.",
                "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL filters are evaluated point-in-time, but sector-cap ranking is not replayed as a synchronized cross-sectional rank at every historical bar.",
                "The replay uses the 75-point baseline threshold; production's weak-regime adaptive 82-point threshold is not historically reconstructed.",
                "The daily regime label is a simple 20-session NIFTY proxy, not the production intraday regime filter.",
            ],
            "entry_authorized": False, "live_orders_enabled": False}


def regime_breakdown(trades):
    grouped = defaultdict(list)
    for trade in trades:
        grouped[str(trade.get("regime_proxy") or "UNCLASSIFIED")].append(trade)
    result = {}
    for regime, rows in sorted(grouped.items()):
        values = [dec(x["net_pnl"]) for x in rows]
        wins = [x for x in values if x > 0]
        losses = [-x for x in values if x < 0]
        result[regime] = {
            "trades": len(rows),
            "win_rate_pct": str(Decimal(len(wins)) / len(rows) * 100),
            "net_pnl": str(sum(values, Decimal(0))),
            "profit_factor": str(sum(wins, Decimal(0)) / sum(losses, Decimal(0))
                                 if losses else Decimal("Infinity") if wins else Decimal(0)),
        }
    return result


def _historical_two_r_outcomes(candles_by_symbol, signals, *, slippage_per_share="0.05"):
    """Measure +2R-before-initial-stop from next-bar simulated entry, independently of portfolio fills.

    Entry is the next completed 5m bar open with adverse entry slippage. The
    execution bar is included because entry occurs at its open. This is a
    price-path study, not a take-profit simulation or net profitability claim.
    """
    from datetime import timezone
    slippage = dec(slippage_per_share)
    outcomes = []
    skipped = defaultdict(int)
    for signal in signals:
        symbol = signal.get("symbol")
        rows = candles_by_symbol.get(symbol, [])
        by_stamp = {normalize_epoch_seconds(row["timestamp"]): row for row in rows}
        try:
            signal_ts = normalize_epoch_seconds(signal["timestamp"])
            execution_ts = signal_ts + 300
            execution_bar = by_stamp.get(execution_ts)
            if execution_bar is None:
                skipped["NO_NEXT_BAR_FOR_EXECUTION"] += 1
                continue
            side = str(signal.get("side", "")).upper()
            raw_open = dec(execution_bar["open"])
            entry = raw_open + slippage if side == "LONG" else raw_open - slippage
            if entry <= 0:
                skipped["INVALID_SLIPPAGE_ADJUSTED_ENTRY"] += 1
                continue
            local = datetime.fromtimestamp(execution_ts, timezone.utc).astimezone(IST)
            minute = local.hour * 60 + local.minute - (9 * 60 + 15)
            bucket_start = 9 * 60 + 15 + max(0, minute // 30) * 30
            bucket_end = min(bucket_start + 30, 15 * 60 + 30)
            bucket = f"{bucket_start // 60:02d}:{bucket_start % 60:02d}-{bucket_end // 60:02d}:{bucket_end % 60:02d}"
            outcome_signal = {
                "symbol": symbol, "side": side, "entry_price": str(entry),
                "stop_loss": signal["stop"], "signal_timestamp": signal_ts,
                "entry_time_bucket": bucket,
                "market_regime": signal.get("regime_proxy"),
            }
            result = evaluate_two_r_outcome(
                outcome_signal, rows, costs_per_share=0)
            result["execution_timestamp"] = execution_ts
            result["entry_slippage_per_share"] = str(slippage)
            outcomes.append(result)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            skipped["INVALID_SIGNAL_OR_CANDLE_DATA"] += 1
    summary = summarize_two_r_outcomes(outcomes)
    summary["signals_evaluated"] = len(outcomes)
    summary["signals_skipped"] = sum(skipped.values())
    summary["skip_reasons"] = dict(skipped)
    summary["method"] = "NEXT_5M_OPEN_WITH_ADVERSE_ENTRY_SLIPPAGE_PRICE_ONLY"
    summary["costs_included"] = False
    summary["warning"] = (
        "This measures whether price reached +2R before the initial stop; "
        "it excludes brokerage, taxes, exit slippage and portfolio constraints. "
        "It is not a net win rate, take-profit execution, or profitability estimate."
    )
    return summary


def parameter_sensitivity(candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, *,
                          progress_callback=None, replay_at_70=None, entry_windows=None):
    """Compare 70/75/80 thresholds from one lowest-threshold point-in-time replay.

    A signal scoring at least 70 is also eligible for the 75 and 80 subsets
    when its recorded score clears those thresholds. Reusing the same scored
    signals avoids replaying every candle three additional times.
    """
    from services.backtest import simulate_trades
    from services.paper_risk_config import historical_simulation_kwargs
    def replay_progress(info):
        if progress_callback:
            progress_callback({**info, "threshold": 70, "threshold_index": 1,
                "thresholds_total": 3,
                "detail": f"Threshold 70 · {info.get('detail', '')}"})

    replay = replay_at_70 or generate_point_in_time_signals(
        candles_by_symbol, daily_by_symbol, tick_sizes, index_daily,
        minimum_score=70, progress_callback=replay_progress)
    base_signals = replay.get("signals", [])
    runs = {}
    for threshold_index, threshold in enumerate((70, 75, 80), start=1):
        if progress_callback:
            progress_callback({"stage": "SENSITIVITY_AND_RECONCILIATION",
                "threshold": threshold, "threshold_index": threshold_index,
                "thresholds_total": 3,
                "detail": f"Simulating threshold {threshold} from cached score results ({threshold_index}/3)"})
        selected = [row for row in base_signals
                    if dec(row.get("score", 0)) >= Decimal(threshold)]
        simulation_options = {**historical_simulation_kwargs(), "fixed_cost": "0"}
        if entry_windows is not None:
            simulation_options["entry_windows"] = entry_windows
        backtest = simulate_trades(candles_by_symbol, selected, **simulation_options)
        runs[str(threshold)] = {
            "signals": len(selected),
            "bars_evaluated": replay["diagnostics"]["bars_evaluated"],
            "symbols_valid": replay["diagnostics"]["symbols_valid"],
            "closed_trades": backtest.get("closed_trades", 0),
            "ending_equity": backtest.get("ending_equity"),
            "win_rate_pct": backtest.get("win_rate_pct"),
            "profit_factor": backtest.get("profit_factor"),
            "max_drawdown_pct": backtest.get("max_drawdown_pct"),
            "two_r_before_initial_stop": _historical_two_r_outcomes(
                candles_by_symbol, selected,
                slippage_per_share=historical_simulation_kwargs().get("slippage_per_share", "0.05")),
        }
    return {"baseline_threshold": "75", "thresholds": runs,
            "replay_passes": 1,
            "warning": "Sensitivity is diagnostic only. All thresholds use one score-70 point-in-time replay; do not select a threshold from the same sample used to report performance."}


def compare_paper_to_backtest(paper_positions, backtest_trades):
    """Match closed paper positions to historical replay trades by symbol, side and IST date."""
    def date_of(value):
        try:
            return epoch_ist_date(value)
        except (TypeError, ValueError, OverflowError):
            try:
                return epoch_datetime(value).astimezone(IST).date()
            except Exception:
                return None
    paper = [p for p in paper_positions if str(p.get("status", "")).upper() == "CLOSED"]
    bt = list(backtest_trades)
    matches = []
    used = set()
    for p in paper:
        pdate = date_of(p.get("closed_at") or p.get("exit_timestamp"))
        found = None
        for i, trade in enumerate(bt):
            if i in used:
                continue
            tdate = date_of(trade.get("exit_timestamp") or trade.get("entry_timestamp"))
            if (p.get("symbol") == trade.get("symbol") and
                str(p.get("side", "")).upper() == str(trade.get("side", "")).upper() and
                pdate is not None and pdate == tdate):
                found = (i, trade)
                break
        if found:
            used.add(found[0])
            matches.append({"symbol": p.get("symbol"), "side": p.get("side"),
                "paper_net_pnl": str(p.get("net_pnl", p.get("realized_net_pnl", "0"))),
                "backtest_net_pnl": str(found[1].get("net_pnl")),
                "paper_position_id": p.get("id") or p.get("position_id")})
    return {"paper_closed_trades": len(paper), "matched": len(matches),
            "unmatched_paper_trades": len(paper) - len(matches), "matches": matches,
            "warning": "Date/symbol/side matches are observational, not causal equivalence; paper fills, costs and live market conditions differ."}
