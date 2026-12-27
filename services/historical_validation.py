"""Point-in-time historical strategy replay and validation helpers.

This module consumes completed FYERS candles only. Every decision is evaluated
from a prefix ending at the trigger candle; future candles are used only by the
execution simulator after a signal has been timestamped.
"""
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from services.strategy_engine import (
    evaluate_setup, aggregate_15m, confirmed_intraday_structure, dec,
)
from services.market_context import (
    relative_strength_score, time_of_day_relative_volume_diagnostic,
    liquidity_score_from_average_turnover, adr_score_from_average_range_pct,
)
from services.scanner import composite_score
from services.scan_validation import (
    validate_candles, evaluate_two_r_outcome, summarize_two_r_outcomes,
    validate_setup_decision,
)
from core.time_utils import normalize_epoch_seconds, epoch_ist_date, epoch_datetime
from services.historical_replay_policy import (
    BASELINE_SCORE_THRESHOLD, WEAK_REGIME_SCORE_THRESHOLD, SENSITIVITY_SCORE_THRESHOLDS,
    DAILY_REGIME_PROXY_CHANGE_PCT,
    REQUIRED_PRIOR_DAILY_SESSIONS,
    ADR_LOOKBACK_SESSIONS, TURNOVER_LOOKBACK_SESSIONS, TIME_OF_DAY_RVOL_SESSIONS,
    INDICATOR_WARMUP_5M_BARS, SESSION_WARMUP_5M_BARS,
    MINIMUM_15M_CONTEXT_BARS, FIVE_MINUTE_BARS_PER_15M,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES, COVERAGE_GAP_SAMPLE_LIMIT,
    RELATIVE_STRENGTH_LONG_LOOKBACK,
    RELATIVE_STRENGTH_SHORT_LOOKBACK, PROGRESS_BAR_REPORT_INTERVAL,
    HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT, OUTCOME_TIME_BUCKET_MINUTES,
    PRICE_ONLY_DIAGNOSTIC_COSTS_PER_SHARE, NSE_REGULAR_SESSION_OPEN_MINUTES,
    NSE_REGULAR_SESSION_CLOSE_MINUTES, EOD_CUTOFF,
    historical_simulation_kwargs,
)

IST = ZoneInfo("Asia/Kolkata")


def _daily_before(rows, session_date):
    return [x for x in rows if epoch_ist_date(x["timestamp"]) < session_date]


def _daily_context(rows, session_date, holidays=None, special_sessions=None):
    """Return daily context only when the 21 prior NSE sessions are present."""
    if len(rows) < REQUIRED_PRIOR_DAILY_SESSIONS:
        return None
    holiday_dates = {str(value) for value in (holidays or set())}
    expected = []
    day = session_date
    while len(expected) < REQUIRED_PRIOR_DAILY_SESSIONS:
        day -= timedelta(days=1)
        from services.exchange_calendar import nse_session_schedule
        if nse_session_schedule(day, holidays, special_sessions) is not None:
            expected.append(day)
    expected.reverse()
    actual = [epoch_ist_date(row["timestamp"]) for row in rows[-REQUIRED_PRIOR_DAILY_SESSIONS:]]
    if actual != expected:
        return None
    sample = rows[-ADR_LOOKBACK_SESSIONS:]
    ranges = [dec(x["high"]) - dec(x["low"]) for x in sample]
    adr = sum(ranges, Decimal(0)) / Decimal(ADR_LOOKBACK_SESSIONS)
    previous = rows[-1]
    obstacle_evidence = [
        {"timeframe": "1D", "kind": "PRIOR_DAILY_HIGH", "timestamp": previous.get("timestamp"),
         "price": str(dec(previous["high"])), "source": "COMPLETED_PRIOR_DAILY_CANDLE"},
        {"timeframe": "1D", "kind": "PRIOR_DAILY_LOW", "timestamp": previous.get("timestamp"),
         "price": str(dec(previous["low"])), "source": "COMPLETED_PRIOR_DAILY_CANDLE"},
    ]
    # Mirror the live scanner's confirmed daily swing-level construction.
    start = max(2, len(rows) - 42)
    for index in range(start, len(rows) - 2):
        high = dec(rows[index]["high"])
        low = dec(rows[index]["low"])
        left = rows[index - 2:index]
        right = rows[index + 1:index + 3]
        if (all(high > dec(item["high"]) for item in left)
                and all(high >= dec(item["high"]) for item in right)):
            obstacle_evidence.append({
                "timeframe": "1D", "kind": "CONFIRMED_DAILY_SWING_HIGH",
                "timestamp": rows[index].get("timestamp"), "price": str(high),
                "source": "COMPLETED_PRIOR_DAILY_CANDLES",
            })
        if (all(low < dec(item["low"]) for item in left)
                and all(low <= dec(item["low"]) for item in right)):
            obstacle_evidence.append({
                "timeframe": "1D", "kind": "CONFIRMED_DAILY_SWING_LOW",
                "timestamp": rows[index].get("timestamp"), "price": str(low),
                "source": "COMPLETED_PRIOR_DAILY_CANDLES",
            })
    # Only completed weeks before the current session's ISO week are obstacles.
    current_week = session_date.isocalendar()[:2]
    weekly = {}
    for row in rows:
        row_week = epoch_ist_date(row["timestamp"]).isocalendar()[:2]
        if row_week >= current_week:
            continue
        bucket = weekly.setdefault(row_week, {
            "high": dec(row["high"]), "low": dec(row["low"]),
        })
        bucket["high"] = max(bucket["high"], dec(row["high"]))
        bucket["low"] = min(bucket["low"], dec(row["low"]))
    if weekly:
        completed_week = weekly[max(weekly)]
        completed_week_key = max(weekly)
        obstacle_evidence.extend([
            {"timeframe": "1W", "kind": "COMPLETED_WEEKLY_HIGH",
             "timestamp": None, "price": str(completed_week["high"]),
             "source": f"COMPLETED_PRIOR_WEEK:{completed_week_key[0]}-W{completed_week_key[1]:02d}"},
            {"timeframe": "1W", "kind": "COMPLETED_WEEKLY_LOW",
             "timestamp": None, "price": str(completed_week["low"]),
             "source": f"COMPLETED_PRIOR_WEEK:{completed_week_key[0]}-W{completed_week_key[1]:02d}"},
        ])
    return adr, obstacle_evidence


def _same_session(rows, session_date):
    return [x for x in rows if epoch_ist_date(x["timestamp"]) == session_date]


def _expected_regular_rvol_sessions(session_date, holidays, special_sessions, count=TIME_OF_DAY_RVOL_SESSIONS):
    """Select comparable regular sessions; special shortened sessions are not RVOL baselines."""
    from services.exchange_calendar import previous_nse_session, nse_session_schedule
    result = []
    cursor = session_date
    while len(result) < count:
        cursor = previous_nse_session(cursor, holidays or set(), special_sessions or {})
        schedule = nse_session_schedule(cursor, holidays or set(), special_sessions or {})
        if schedule and schedule.get("kind") == "REGULAR":
            result.append(cursor.isoformat())
    return list(reversed(result))

def filter_nse_session_candles(candles_by_symbol, holidays, special_sessions=None):
    """Keep only verified 5m candles inside the date-specific NSE cash session."""
    from datetime import time as clock_time
    from services.exchange_calendar import nse_session_schedule

    filtered = {}
    diagnostics = {"input_candles": 0, "accepted_candles": 0,
                   "excluded_non_session_candles": 0, "excluded_invalid_candles": 0,
                   "excluded_by_symbol": {}, "invalid_by_symbol": {},
                   "misaligned_by_symbol": {}, "excluded_samples": []}
    for symbol, rows in candles_by_symbol.items():
        accepted = []
        excluded = 0
        excluded_non_session = 0
        excluded_invalid = 0
        for row in rows:
            diagnostics["input_candles"] += 1
            try:
                ts = normalize_epoch_seconds(row["timestamp"])
                local = datetime.fromtimestamp(ts, timezone.utc).astimezone(IST)
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                excluded += 1
                excluded_invalid += 1
                diagnostics["invalid_by_symbol"][symbol] = (
                    diagnostics["invalid_by_symbol"].get(symbol, 0) + 1
                )
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": None,
                        "local_time": None, "reason": "INVALID_CANDLE_TIMESTAMP",
                    })
                continue
            if ts % FIVE_MINUTE_INTERVAL_SECONDS:
                excluded += 1
                excluded_invalid += 1
                diagnostics["misaligned_by_symbol"][symbol] = (
                    diagnostics["misaligned_by_symbol"].get(symbol, 0) + 1
                )
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": ts,
                        "local_time": local.isoformat(), "reason": "MISALIGNED_5M_TIMESTAMP",
                    })
                continue
            schedule = nse_session_schedule(local.date(), holidays, special_sessions)
            clock = local.time().replace(tzinfo=None)
            in_session = bool(
                schedule
                and schedule["open_time"] <= clock
                and clock < schedule["close_time"]
                and (clock.hour * 60 + clock.minute
                     - (schedule["open_time"].hour * 60 + schedule["open_time"].minute)) % FIVE_MINUTE_INTERVAL_MINUTES == 0
            )
            if not in_session:
                excluded += 1
                excluded_non_session += 1
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": ts,
                        "local_time": local.isoformat(),
                        "reason": "NON_NSE_TRADING_DAY_OR_UNVERIFIED_SPECIAL_SESSION"
                                  if schedule is None else "OUTSIDE_NSE_CASH_SESSION",
                    })
                continue
            accepted.append(row)
        filtered[symbol] = accepted
        if excluded:
            diagnostics["excluded_by_symbol"][symbol] = excluded
        if excluded_invalid:
            diagnostics["excluded_invalid_candles"] += excluded_invalid
        diagnostics["accepted_candles"] += len(accepted)
        diagnostics["excluded_non_session_candles"] += excluded_non_session
    return filtered, diagnostics




def _classify_daily_regime(index_daily):
    if len(index_daily) < REQUIRED_PRIOR_DAILY_SESSIONS:
        return "INSUFFICIENT_CONTEXT"
    old = dec(index_daily[-REQUIRED_PRIOR_DAILY_SESSIONS]["close"])
    last = dec(index_daily[-1]["close"])
    change = (last / old - 1) * 100 if old > 0 else Decimal(0)
    if change >= DAILY_REGIME_PROXY_CHANGE_PCT:
        return "BULLISH_DAILY_PROXY"
    if change <= -DAILY_REGIME_PROXY_CHANGE_PCT:
        return "BEARISH_DAILY_PROXY"
    return "SIDEWAYS_DAILY_PROXY"



def _apply_historical_candidate_ranking(signals):
    """Apply the live scanner's final deterministic ranking within each 5m cycle."""
    grouped = defaultdict(list)
    for signal in signals:
        grouped[int(signal["timestamp"])].append(signal)
    ranked = []
    for timestamp in sorted(grouped):
        rows = sorted(
            grouped[timestamp],
            key=lambda row: (
                -dec(row.get("candidate_composite_score") or 0),
                -dec(row.get("tod_rvol") or 0),
                str(row.get("symbol") or ""),
            ),
        )
        for rank, row in enumerate(rows, start=1):
            ranked.append({**row, "simultaneous_signal_rank": rank})
    return ranked


def _historical_symbol_worker(payload):
    """Process-isolated replay for one symbol; returns data only."""
    symbol, candles, daily, tick_size, index_daily, minimum_score, evaluation_dates, holidays, special_sessions, market_context_timeline = payload
    return generate_point_in_time_signals(
        {symbol: candles}, {symbol: daily}, {symbol: tick_size}, index_daily,
        minimum_score=minimum_score, progress_callback=None, _allow_process_pool=False,
        evaluation_session_dates=evaluation_dates, holidays=holidays,
        special_sessions=special_sessions, market_context_timeline=market_context_timeline)


def _empty_directional_setup_funnel():
    fields = (
        "attempts", "impulse_windows", "pullback_passes",
        "trigger_direction_passes", "previous_bar_break_passes",
        "body_passes", "close_location_passes", "vwap_distance_passes",
        "trigger_confirmation_passes", "score_passes",
        "stop_valid_passes", "runway_passes",
        "indicator_validation_passes", "decision_validation_passes",
        "validated_signals", "indicator_validation_failures",
        "decision_validation_failures",
        # Unique symbol/session/trigger/side opportunities, distinct from
        # the overlapping impulse/pullback window-attempt counters above.
        "unique_trigger_opportunities", "unique_pullback_passes",
        "unique_trigger_direction_passes", "unique_previous_bar_break_passes",
        "unique_body_passes", "unique_close_location_passes",
        "unique_vwap_distance_passes", "unique_trigger_confirmation_passes",
        "unique_score_passes", "unique_stop_valid_passes",
        "unique_runway_passes", "unique_2r_rejected_opportunities",
    )
    return {side: {field: 0 for field in fields} for side in ("LONG", "SHORT")}


def _accumulate_directional_setup_funnel(funnel, setup_diagnostics, minimum_score_required):
    """Count window attempts and de-duplicated trigger opportunities separately.

    The replay calls this once per symbol/trigger bar. Multiple impulse/pullback
    windows can therefore contribute to the legacy attempt counters, but each
    direction contributes at most one unique opportunity for that trigger bar.
    A unique 2R rejection is counted only when every score-qualified attempt for
    that direction failed specifically at the runway gate.
    """
    unique = {}
    for window in (setup_diagnostics or {}).get("window_records") or []:
        for attempt in window.get("attempts") or []:
            side = str(attempt.get("side") or "").upper()
            if side not in funnel:
                continue
            counts = funnel[side]
            counts["attempts"] += 1
            counts["impulse_windows"] += 1
            if attempt.get("pullback_in_25_60_band") is True:
                counts["pullback_passes"] += 1
            if attempt.get("trigger_candle_direction_match") is True:
                counts["trigger_direction_passes"] += 1
            trigger = attempt.get("trigger_evaluation") or {}
            checks = trigger.get("checks") or {}
            if checks.get("previous_bar_break") is True:
                counts["previous_bar_break_passes"] += 1
                if checks.get("body_at_least_50pct") is True:
                    counts["body_passes"] += 1
                    if checks.get("close_location") is True:
                        counts["close_location_passes"] += 1
                        if checks.get("vwap_distance_within_2_2_atr") is True:
                            counts["vwap_distance_passes"] += 1
            if trigger.get("passed") is True:
                counts["trigger_confirmation_passes"] += 1
            try:
                score = Decimal(str(attempt.get("score")))
                minimum = Decimal(str(minimum_score_required))
            except Exception:
                score = minimum = None
            score_passed = score is not None and minimum is not None and score >= minimum
            if score_passed:
                counts["score_passes"] += 1
            rejection_reason = str(attempt.get("rejection_reason") or "")
            if score_passed and attempt.get("risk_result"):
                counts["stop_valid_passes"] += 1
                counts["runway_passes"] += 1
            elif score_passed and rejection_reason == "MINIMUM_2R_RUNWAY_NOT_AVAILABLE":
                counts["stop_valid_passes"] += 1

            state = unique.setdefault(side, {
                "pullback": False, "direction": False, "break": False,
                "body": False, "close": False, "vwap": False,
                "trigger": False, "score": False, "stop_valid": False,
                "runway": False, "score_attempts": 0,
                "score_attempts_all_2r_rejected": True,
            })
            state["pullback"] |= attempt.get("pullback_in_25_60_band") is True
            state["direction"] |= attempt.get("trigger_candle_direction_match") is True
            state["break"] |= checks.get("previous_bar_break") is True
            state["body"] |= checks.get("body_at_least_50pct") is True
            state["close"] |= checks.get("close_location") is True
            state["vwap"] |= checks.get("vwap_distance_within_2_2_atr") is True
            state["trigger"] |= trigger.get("passed") is True
            if score_passed:
                state["score"] = True
                state["score_attempts"] += 1
                if attempt.get("risk_result"):
                    state["runway"] = True
                    state["stop_valid"] = True
                    state["score_attempts_all_2r_rejected"] = False
                elif rejection_reason == "MINIMUM_2R_RUNWAY_NOT_AVAILABLE":
                    state["stop_valid"] = True
                else:
                    state["score_attempts_all_2r_rejected"] = False

    unique_field_map = {
        "pullback": "unique_pullback_passes",
        "direction": "unique_trigger_direction_passes",
        "break": "unique_previous_bar_break_passes",
        "body": "unique_body_passes",
        "close": "unique_close_location_passes",
        "vwap": "unique_vwap_distance_passes",
        "trigger": "unique_trigger_confirmation_passes",
        "score": "unique_score_passes",
        "stop_valid": "unique_stop_valid_passes",
        "runway": "unique_runway_passes",
    }
    for side, state in unique.items():
        counts = funnel[side]
        counts["unique_trigger_opportunities"] += 1
        for state_key, field in unique_field_map.items():
            if state[state_key]:
                counts[field] += 1
        if (state["score_attempts"] > 0
                and state["score_attempts_all_2r_rejected"]):
            counts["unique_2r_rejected_opportunities"] += 1


def _capture_runway_failure_samples(symbol, trigger, setup_diagnostics, tick_size,
                                    spread_pct, day_open, adr_abs, session_rows,
                                    limit=10, failure_only=True,
                                    baseline_minimum_score=None):
    """Capture exact point-in-time runway inputs and distinguish research from baseline eligibility."""
    from decimal import ROUND_FLOOR, ROUND_CEILING

    samples = []
    trigger_ts = normalize_epoch_seconds(trigger["timestamp"])
    # Defensively enforce the decision-time boundary even if a caller later
    # passes a complete session instead of the incremental replay prefix.
    point_in_time_rows = [
        row for row in session_rows
        if normalize_epoch_seconds(row["timestamp"]) <= trigger_ts
    ]
    session_high = max((dec(row["high"]) for row in point_in_time_rows), default=None)
    session_low = min((dec(row["low"]) for row in point_in_time_rows), default=None)
    last_session_timestamp = (
        normalize_epoch_seconds(point_in_time_rows[-1]["timestamp"])
        if point_in_time_rows else None
    )
    for window in (setup_diagnostics or {}).get("window_records") or []:
        pullback_rows = window.get("pullback_candles") or []
        if not pullback_rows:
            continue
        pullback_low = min(dec(row["low"]) for row in pullback_rows)
        pullback_high = max(dec(row["high"]) for row in pullback_rows)
        for attempt in window.get("attempts") or []:
            reason = str(attempt.get("rejection_reason") or "")
            if failure_only and reason not in {"MINIMUM_2R_RUNWAY_NOT_AVAILABLE", "RUNWAY_OBSTACLE_UNAVAILABLE"}:
                continue
            if not (attempt.get("risk_inputs") or {}):
                continue
            inputs = attempt.get("risk_inputs") or {}
            try:
                side = str(attempt.get("side") or "").upper()
                entry, atr, tick = dec(inputs["entry"]), dec(inputs["atr14"]), dec(tick_size)
                if side not in {"LONG", "SHORT"} or entry <= 0 or atr <= 0 or tick <= 0:
                    continue
                raw_stop = pullback_low - Decimal("0.5") * atr if side == "LONG" else pullback_high + Decimal("0.5") * atr
                rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
                raw_reconstructed_stop = (raw_stop / tick).to_integral_value(rounding=rounding) * tick
                from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
                minimum_stop_distance = max(
                    atr, entry * dec(MINIMUM_STOP_DISTANCE_PCT) / Decimal(100)
                )
                maximum_stop_distance = entry * dec(MAX_STOP_DISTANCE_PCT) / Decimal(100)
                adjusted_raw_stop = raw_reconstructed_stop
                if abs(entry - adjusted_raw_stop) < minimum_stop_distance:
                    adjusted_raw_stop = (
                        entry - minimum_stop_distance if side == "LONG"
                        else entry + minimum_stop_distance
                    )
                reconstructed_stop = (
                    adjusted_raw_stop / tick
                ).to_integral_value(rounding=rounding) * tick
                actual_levels = attempt.get("risk_result") or {}
                stop = dec(actual_levels.get("stop")) if actual_levels.get("stop") is not None else reconstructed_stop
                one_r = abs(entry - stop)
                if one_r <= 0:
                    continue
                buffer = dec(inputs.get("adr_execution_buffer") or tick)
                obstacle_prices = [dec(value) for value in (inputs.get("obstacles") or [])]
                forward = [(price - entry if side == "LONG" else entry - price)
                           for price in obstacle_prices
                           if (price - entry if side == "LONG" else entry - price) > 0]
                nearest = max(Decimal(0), min(forward) - buffer) if forward else None
                adr_runway = dec(inputs.get("adr_runway_before_obstacles") or 0)
                limits = [adr_runway] + ([nearest] if nearest is not None else [])
                available = max(Decimal(0), min(limits))
                adr_capacity = dec(inputs.get("adr_capacity") or 0)
                adr_consumed = dec(inputs.get("adr_consumed_range") or 0)
                attempt_score = dec(attempt.get("score") or 0)
                candidate_score_floor = attempt.get("minimum_score")
                baseline_floor = dec(baseline_minimum_score) if baseline_minimum_score is not None else None
                directional_travel = (
                    max(Decimal(0), entry - dec(day_open))
                    if side == "LONG" and day_open is not None else
                    max(Decimal(0), dec(day_open) - entry)
                    if side == "SHORT" and day_open is not None else None
                )
                full_session_range = (
                    session_high - session_low
                    if session_high is not None and session_low is not None else None
                )
                # The historical caller supplies the full completed-session
                # high-low range as the ADR budget consumption measure. The
                # directional boundary is a separate price limit; do not label
                # the consumed range as entry-to-boundary distance.
                adr_boundary_price = inputs.get("adr_boundary_price")
                adr_consumption_matches_session_range = (
                    full_session_range is not None and adr_consumed == full_session_range
                )
                risk_call_inputs = {
                    "side": side,
                    "entry": str(entry),
                    "pullback_low": str(pullback_low),
                    "pullback_high": str(pullback_high),
                    "atr14": str(atr),
                    "tick_size": str(tick),
                    "obstacles": [str(value) for value in obstacle_prices],
                    "adr_abs": str(adr_abs),
                    "session_range_consumed": (
                        str(full_session_range) if full_session_range is not None else None
                    ),
                    "session_consumed_override": None,
                    "adr_boundary_override": adr_boundary_price,
                    "spread_pct": spread_pct,
                }
                samples.append({
                    "symbol": symbol,
                    "session_date": datetime.fromtimestamp(trigger_ts, timezone.utc).astimezone(IST).date().isoformat(),
                    "trigger_timestamp": trigger_ts, "side": side,
                    "setup_window": {
                        "impulse_bars": window.get("impulse_bars"),
                        "pullback_bars": window.get("pullback_bars"),
                        "impulse_direction": window.get("impulse_direction"),
                        "trigger_candle_timestamp": window.get("trigger_candle_timestamp"),
                        "retracement": attempt.get("retracement"),
                    },
                    "score": attempt.get("score"),
                    "minimum_score": candidate_score_floor,
                    "candidate_generation_score_floor": candidate_score_floor,
                    "baseline_adaptive_minimum_score": str(baseline_floor) if baseline_floor is not None else None,
                    "baseline_score_eligible": (
                        attempt_score >= baseline_floor if baseline_floor is not None else None
                    ),
                    "entry": str(entry), "structural_stop_reconstructed": str(stop),
                    "stop_source": "ACTUAL_RISK_RESULT" if actual_levels.get("stop") is not None else "RECONSTRUCTED_WITH_MINIMUM_DISTANCE_POLICY",
                    "raw_structural_stop_before_minimum_distance_adjustment": str(raw_reconstructed_stop),
                    "minimum_stop_distance": str(minimum_stop_distance),
                    "maximum_stop_distance": str(maximum_stop_distance),
                    "stop_distance_within_maximum": one_r <= maximum_stop_distance,
                    "one_r_distance": str(one_r), "one_r_pct_of_entry": str(one_r / entry * Decimal(100)),
                    "atr14": str(atr), "pullback_low": str(pullback_low), "pullback_high": str(pullback_high),
                    "session_high_at_trigger": str(session_high) if session_high is not None else None,
                    "session_low_at_trigger": str(session_low) if session_low is not None else None,
                    "day_open": str(day_open) if day_open is not None else inputs.get("day_open"),
                    "directional_travel_from_day_open_to_entry": (
                        str(directional_travel) if directional_travel is not None else None
                    ),
                    "full_session_high_low_range": (
                        str(full_session_range) if full_session_range is not None else None
                    ),
                    "adr_consumption_basis": "FULL_SESSION_HIGH_LOW_RANGE",
                    "adr_consumption_measure": "FULL_SESSION_HIGH_LOW_RANGE",
                    "adr_consumption_matches_session_range": adr_consumption_matches_session_range,
                    "original_strategy_engine_adr_consumption_label": (
                        inputs.get("original_strategy_engine_adr_consumption_label")
                        or inputs.get("adr_consumption_basis")
                    ),
                    "adr_boundary_basis": "SESSION_LOW_PLUS_0_85_ADR_FOR_LONG_SESSION_HIGH_MINUS_0_85_ADR_FOR_SHORT",
                    "adr_boundary_calculation": "SESSION_LOW_PLUS_0_85_ADR_FOR_LONG_SESSION_HIGH_MINUS_0_85_ADR_FOR_SHORT",
                    "risk_call_inputs": risk_call_inputs,
                    "adr_14": str(adr_abs), "adr_consumed_range": str(adr_consumed),
                    "adr_capacity_0_85": str(adr_capacity), "adr_boundary_price": inputs.get("adr_boundary_price"),
                    "adr_runway_after_buffer": str(adr_runway),
                    "adr_budget_exhausted": bool(inputs.get("adr_budget_exhausted")),
                    "directional_obstacle_prices": [str(value) for value in obstacle_prices],
                    "nearest_forward_obstacle_distance_after_buffer": str(nearest) if nearest is not None else None,
                    "tick_size": str(tick), "spread_pct": spread_pct,
                    "spread_policy": "UNKNOWN_SPREAD_ONE_TICK_BUFFER" if spread_pct is None else "OBSERVED_SPREAD_OR_ONE_TICK_BUFFER",
                    "execution_buffer": str(buffer), "available_runway": str(available),
                    "available_runway_r": str(available / one_r),
                    "validation_outcome": "PASSED_2R_RUNWAY" if actual_levels else ("REJECTED" if reason else "REACHED_VALIDATION_NO_RESULT_RECORDED"),
                    "exact_rejection_reason": reason or None,
                    "risk_result": dict(actual_levels),
                    "risk_inputs": dict(inputs),
                    "session_candle_count_at_decision": len(point_in_time_rows),
                    "last_session_candle_timestamp_at_decision": last_session_timestamp,
                    "session_candles_after_decision_excluded": len(session_rows) - len(point_in_time_rows),
                    # Copy each row so later mutations to source candle
                    # dictionaries cannot alter already-captured evidence.
                    "session_candles_used": [dict(row) for row in point_in_time_rows],
                    "pullback_candles": [dict(row) for row in pullback_rows],
                    "trigger_candle": (
                        dict(window["trigger_candle"])
                        if isinstance(window.get("trigger_candle"), dict) else None
                    ),
                    "calculation_note": "Stop/1R and available runway are reconstructed from the recorded attempt inputs for diagnosis; no strategy threshold or decision is changed.",
                })
            except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                continue
            if len(samples) >= limit:
                return samples
    return samples


def _merge_directional_setup_funnels(target, source):
    for side in ("LONG", "SHORT"):
        for field, value in (source or {}).get(side, {}).items():
            target[side][field] = target[side].get(field, 0) + int(value or 0)


def generate_point_in_time_signals(candles_by_symbol, daily_by_symbol, tick_sizes,
                                   index_daily, *, minimum_score=BASELINE_SCORE_THRESHOLD, progress_callback=None,
                                   _allow_process_pool=True, evaluation_session_dates=None,
                                   holidays=None, special_sessions=None,
                                   index_5m=None, vix_5m=None,
                                   market_context_timeline=None):
    """Replay the existing setup engine at each completed 5m close, without look-ahead.

    Intraday regime and two-bar confirmation are reconstructed from completed
    NIFTY/VIX/equity candles. Historical quote freshness, bid/ask and depth are
    unavailable; spread is treated as unknown rather than fabricated.
    """
    from services.historical_market_context import build_historical_regime_timeline
    market_context_diagnostics = None
    if market_context_timeline is None:
        market_context_timeline, market_context_diagnostics = build_historical_regime_timeline(
            candles_by_symbol, daily_by_symbol, index_5m or [], vix_5m or []
        )
    signals = []
    evaluation_dates = set(evaluation_session_dates or [])
    diagnostics = {"symbols_requested": len(candles_by_symbol), "symbols_valid": 0,
                   "bars_seen": 0, "bars_evaluated": 0,
                   "evaluation_bars_seen": 0, "evaluation_setup_evaluations": 0,
                   "setup_status_counts": {}, "setup_failure_counts": {},
                   "independent_validation_failures": {},
                   "market_regime_block_reasons": {},
                   "independent_validation_failure_samples": [],
                   "runway_failure_samples": [],
                   "runway_validation_samples": [],
                   "independent_indicator_failures": {},
                   "prefilter_rejections": {}, "evaluation_dispositions": {},
                   "rvol_unavailable_reasons": {},
                   "per_symbol_evaluation": {}, "setup_stage_totals": {},
                   "directional_setup_funnel": _empty_directional_setup_funnel(),
                   "adx_gate_counts": {"passes": 0, "failures": 0},
                   "signals": 0, "symbols_skipped": {},
                   "regime_proxy": "HISTORICAL_INTRADAY_MARKET_REGIME",
                   "regime_proxy_method": "LIVE_PURE_REGIME_CALCULATION_WITH_HISTORICAL_OHLC_BREADTH_AND_TWO_BAR_CONFIRMATION",
                   "historical_market_context": market_context_diagnostics}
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
                  tick_sizes.get(symbol), index_daily, minimum_score, evaluation_dates,
                  set(holidays or []), dict(special_sessions or {}), market_context_timeline)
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
        except Exception as exc:
            if type(exc).__name__ == "_ResearchWindowClosed":
                raise
            # Retry the complete replay sequentially; never return a partially
            # merged process-pool result. Preserve the original failure in report
            # diagnostics so Windows spawn/serialization faults remain visible.
            fallback = generate_point_in_time_signals(
                candles_by_symbol, daily_by_symbol, tick_sizes, index_daily,
                minimum_score=minimum_score, progress_callback=progress_callback,
                _allow_process_pool=False, evaluation_session_dates=evaluation_dates,
                holidays=holidays, special_sessions=special_sessions,
                market_context_timeline=market_context_timeline)
            fallback["diagnostics"]["historical_market_context"] = market_context_diagnostics
            fallback["diagnostics"]["process_pool_fallback"] = {
                "used": True, "error_type": type(exc).__name__,
                "error": str(exc)[:240],
            }
            return fallback
        for part in combined:
            signals.extend(part["signals"])
            diag = part["diagnostics"]
            diagnostics["symbols_valid"] += diag["symbols_valid"]
            for key in ("bars_seen", "evaluation_bars_seen", "evaluation_setup_evaluations"):
                diagnostics[key] += diag.get(key, 0)
            for key in ("setup_status_counts", "setup_failure_counts", "independent_validation_failures", "market_regime_block_reasons", "independent_indicator_failures", "prefilter_rejections", "evaluation_dispositions", "rvol_unavailable_reasons", "setup_stage_totals"):
                for label, count in diag.get(key, {}).items():
                    diagnostics[key][label] = diagnostics[key].get(label, 0) + count
            _merge_directional_setup_funnels(
                diagnostics["directional_setup_funnel"],
                diag.get("directional_setup_funnel") or {},
            )
            for gate, count in (diag.get("adx_gate_counts") or {}).items():
                diagnostics["adx_gate_counts"][gate] = diagnostics["adx_gate_counts"].get(gate, 0) + int(count or 0)
            remaining_samples = max(0, 10 - len(diagnostics["independent_validation_failure_samples"]))
            diagnostics["independent_validation_failure_samples"].extend(
                (diag.get("independent_validation_failure_samples") or [])[:remaining_samples]
            )
            remaining_runway_samples = max(0, 10 - len(diagnostics["runway_failure_samples"]))
            diagnostics["runway_failure_samples"].extend(
                (diag.get("runway_failure_samples") or [])[:remaining_runway_samples]
            )
            remaining_validation_samples = max(0, 10 - len(diagnostics["runway_validation_samples"]))
            diagnostics["runway_validation_samples"].extend(
                (diag.get("runway_validation_samples") or [])[:remaining_validation_samples]
            )
            for symbol, values in diag.get("per_symbol_evaluation", {}).items():
                target = diagnostics["per_symbol_evaluation"].setdefault(symbol, {
                    "evaluation_bars_seen": 0, "accounted": 0, "setup_evaluations": 0,
                    "prefilter_rejections": {}, "rvol_unavailable_reasons": {},
                })
                for key in ("evaluation_bars_seen", "accounted", "setup_evaluations"):
                    target[key] += values.get(key, 0)
                for reason, count in values.get("prefilter_rejections", {}).items():
                    target["prefilter_rejections"][reason] = target["prefilter_rejections"].get(reason, 0) + count
                for reason, count in values.get("rvol_unavailable_reasons", {}).items():
                    target["rvol_unavailable_reasons"][reason] = target["rvol_unavailable_reasons"].get(reason, 0) + count
            diagnostics["bars_evaluated"] += diag["bars_evaluated"]
            diagnostics["symbols_skipped"].update(diag["symbols_skipped"])
        diagnostics["independent_validation_failure_samples"].sort(
            key=lambda item: (str(item.get("symbol") or ""), int(item.get("trigger_timestamp") or 0))
        )
        signals = _apply_historical_candidate_ranking(signals)
        diagnostics["signals"] = len(signals)
        diagnostics["candidate_funnel"] = {
            "bars_seen": diagnostics["evaluation_bars_seen"],
            "setup_evaluations": diagnostics["evaluation_setup_evaluations"],
            "signals_scoring_" + str(SENSITIVITY_SCORE_THRESHOLDS[0]): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(SENSITIVITY_SCORE_THRESHOLDS[0]))),
            "signals_scoring_" + str(BASELINE_SCORE_THRESHOLD): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(BASELINE_SCORE_THRESHOLD))),
            "signals_scoring_" + str(SENSITIVITY_SCORE_THRESHOLDS[2]): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(SENSITIVITY_SCORE_THRESHOLDS[2]))),
            "candidate_generation_score_floor": int(minimum_score),
            "baseline_score_policy": "75_STRONG_REGIME_82_WEAK_REGIME",
            "setup_status_counts": dict(diagnostics["setup_status_counts"]),
            "setup_failure_counts": dict(diagnostics["setup_failure_counts"]),
            "independent_validation_failures": dict(diagnostics["independent_validation_failures"]),
            "independent_validation_failure_samples": diagnostics["independent_validation_failure_samples"][:10],
            "runway_failure_samples": diagnostics["runway_failure_samples"][:10],
            "runway_validation_samples": diagnostics["runway_validation_samples"][:10],
            "independent_indicator_failures": dict(diagnostics["independent_indicator_failures"]),
            "prefilter_rejections": dict(diagnostics["prefilter_rejections"]),
            "market_regime_block_reasons": dict(diagnostics["market_regime_block_reasons"]),
            "rvol_unavailable_reasons": dict(diagnostics["rvol_unavailable_reasons"]),
            "evaluation_dispositions": dict(diagnostics["evaluation_dispositions"]),
            "evaluation_bars_accounted": sum(diagnostics["evaluation_dispositions"].values()),
            "evaluation_bars_unaccounted": diagnostics["evaluation_bars_seen"] - sum(diagnostics["evaluation_dispositions"].values()),
            "setup_stage_totals": dict(diagnostics["setup_stage_totals"]),
            "directional_setup_funnel": diagnostics["directional_setup_funnel"],
            "adx_gate_counts": diagnostics["adx_gate_counts"],
        }
        if progress_callback:
            progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": None,
                "symbols_completed": total_symbols, "symbols_total": total_symbols,
                "bars_evaluated": diagnostics["bars_evaluated"],
                "detail": f"Point-in-time replay complete · {diagnostics['bars_evaluated']} evaluated bars"})
        return {"signals": signals, "diagnostics": diagnostics,
                "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
                "limitations": [
                    "Historical bid/ask, L2 depth and executable liquidity are unavailable; spread is treated as unknown, receives neutral strategy scoring, and contributes only the one-tick obstacle buffer.",
                    "Historical breadth is approximated from completed equity 5m closes versus prior daily closes; archived quote freshness, bid/ask and depth are unavailable. Intraday India VIX, the live pure regime calculation and two-distinct-15m-bar confirmation are reconstructed from completed candles.",
                    "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL inputs are evaluated point-in-time. Simultaneous eligible signals use the live scanner 60/40 liquidity/ADR composite, RVOL and symbol tie-break ranking; the live scanner call does not configure a sector cap.",
                    "The baseline applies 75 points in strong regimes and 82 points in weak regimes after historical two-bar confirmation. Sensitivity thresholds remain score-only diagnostics.",
                    "All four directional regimes are broad-market entry-eligible when their volatility and confirmation gates pass; no separate symbol-side-to-market-regime alignment filter is applied. A LONG in STRONG_BEARISH is not automatically a regime-gate bypass.",
                    "Daily NIFTY proxy is retained as a separate diagnostic only; entry gating uses the reconstructed intraday regime.",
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
        if not daily_check["valid"] or len(daily) < REQUIRED_PRIOR_DAILY_SESSIONS:
            diagnostics["symbols_skipped"][symbol] = "INSUFFICIENT_OR_INVALID_DAILY_HISTORY"
            continue
        tick = tick_sizes.get(symbol)
        if tick is None or dec(tick) <= 0:
            diagnostics["symbols_skipped"][symbol] = "VERIFIED_TICK_SIZE_MISSING"
            continue
        diagnostics["symbols_valid"] += 1
        symbol_bars_evaluated = 0
        symbol_eval = diagnostics["per_symbol_evaluation"].setdefault(symbol, {
            "evaluation_bars_seen": 0, "accounted": 0, "setup_evaluations": 0,
            "prefilter_rejections": {}, "rvol_unavailable_reasons": {},
        })
        # Prepare immutable daily/index context once per exchange session.
        # Keep the 5m prefix and complete 15m bars incrementally rather than
        # rebuilding/aggregating the entire history for every trigger bar.
        session_context = {}
        prefix = []
        prefix15 = []
        session_rows = []
        active_session = None
        def reject_evaluation_bar(reason):
            if is_evaluation_bar:
                diagnostics["prefilter_rejections"][reason] = (
                    diagnostics["prefilter_rejections"].get(reason, 0) + 1
                )
                diagnostics["evaluation_dispositions"][reason] = (
                    diagnostics["evaluation_dispositions"].get(reason, 0) + 1
                )
                symbol_eval["accounted"] += 1
                symbol_eval["prefilter_rejections"][reason] = (
                    symbol_eval["prefilter_rejections"].get(reason, 0) + 1
                )
        session_high = None
        session_low = None
        for i, candle in enumerate(rows):
            trigger = candle
            prefix.append(candle)
            session_date = epoch_ist_date(candle["timestamp"])
            diagnostics["bars_seen"] += 1
            is_evaluation_bar = not evaluation_dates or session_date.isoformat() in evaluation_dates
            if is_evaluation_bar:
                diagnostics["evaluation_bars_seen"] += 1
                symbol_eval["evaluation_bars_seen"] += 1
            if session_date != active_session:
                active_session = session_date
                session_rows = []
                session_high = None
                session_low = None
                session_context.setdefault(session_date, None)
            session_rows.append(candle)
            # Snapshot session extremes before incorporating the trigger bar.
            # The full current-session range is still used for day_range below,
            # but the trigger candle's own wick must not become a forward
            # resistance/support obstacle for its own entry decision.
            prior_session_high = session_high
            prior_session_low = session_low
            candle_high = dec(candle["high"])
            candle_low = dec(candle["low"])
            session_high = candle_high if session_high is None else max(session_high, candle_high)
            session_low = candle_low if session_low is None else min(session_low, candle_low)
            if len(prefix) >= FIVE_MINUTE_BARS_PER_15M:
                completed_15m = aggregate_15m(prefix[-FIVE_MINUTE_BARS_PER_15M:])
                if completed_15m:
                    prefix15.extend(completed_15m)
            # Earlier history is indicator/context warm-up only. It must not
            # generate candidate signals or inflate evaluation diagnostics.
            if not is_evaluation_bar:
                continue
            if i < INDICATOR_WARMUP_5M_BARS:
                reject_evaluation_bar("INDICATOR_WARMUP")
                continue
            if len(session_rows) < SESSION_WARMUP_5M_BARS:
                reject_evaluation_bar("SESSION_WARMUP")
                continue
            signal_timestamp = normalize_epoch_seconds(candle["timestamp"])
            market_state = market_context_timeline.get(signal_timestamp)
            if market_state is None:
                reject_evaluation_bar("HISTORICAL_MARKET_CONTEXT_UNAVAILABLE")
                continue
            if market_state.get("entries_allowed") is not True:
                regime_label = str(market_state.get("regime") or "UNKNOWN")
                reject_evaluation_bar("HISTORICAL_MARKET_REGIME_BLOCKED:" + regime_label)
                block_details = list(
                    market_state.get("block_reasons")
                    or market_state.get("classification_reasons")
                    or []
                )
                confirmation_status = str(
                    market_state.get("confirmation_status") or "UNKNOWN"
                ).upper()
                confirmations = market_state.get("confirmations")
                required = market_state.get("required_confirmations")
                candidate_regime = market_state.get("confirmation_candidate_regime")
                current_regime = market_state.get("raw_regime") or market_state.get("regime")
                if confirmation_status == "REGIME_CHANGED_DURING_CONFIRMATION":
                    block_details.append(
                        "REGIME_CHANGED_DURING_CONFIRMATION:"
                        f"CANDIDATE={candidate_regime}:CURRENT={current_regime}:"
                        f"STREAK={confirmations}/{required}"
                    )
                elif confirmation_status == "INSUFFICIENT_CONSECUTIVE_15M_BARS":
                    block_details.append(
                        f"REGIME_CONFIRMATION_NOT_SATISFIED:{confirmations}/{required}"
                    )
                elif confirmation_status == "CURRENT_REGIME_NOT_ENTRY_ELIGIBLE":
                    # Confirmation counters can retain the previous eligible
                    # streak until the next completed 15m bar. They are not
                    # evidence that the current raw regime failed confirmation.
                    block_details.append("CURRENT_REGIME_NOT_ENTRY_ELIGIBLE")
                if not block_details:
                    block_details.append(
                        str(market_state.get("reason") or "ENTRY_NOT_ALLOWED")
                    )
                for detail in block_details:
                    key = f"{regime_label}:{str(detail)}"
                    diagnostics["market_regime_block_reasons"][key] = (
                        diagnostics["market_regime_block_reasons"].get(key, 0) + 1
                    )
                continue
            live_score_threshold = (
                WEAK_REGIME_SCORE_THRESHOLD
                if market_state.get("regime") in {"WEAK_BULLISH", "WEAK_BEARISH"}
                else BASELINE_SCORE_THRESHOLD
            )
            minimum_score_required = max(int(minimum_score), int(live_score_threshold))
            context = session_context[session_date]
            if context is None:
                prior_daily = _daily_before(daily, session_date)
                daily_context = _daily_context(prior_daily, session_date, holidays=holidays,
                                               special_sessions=special_sessions)
                if daily_context is None:
                    session_context[session_date] = False
                    reject_evaluation_bar("DAILY_CONTEXT_UNAVAILABLE")
                    continue
                adr_abs, daily_obstacle_evidence = daily_context
                index_asof = _daily_before(index_daily, session_date)
                regime_proxy = _classify_daily_regime(index_asof)
                rs20 = relative_strength_score(prior_daily, index_asof, RELATIVE_STRENGTH_LONG_LOOKBACK)
                rs5 = relative_strength_score(prior_daily, index_asof, RELATIVE_STRENGTH_SHORT_LOOKBACK)
                if rs20 is None or rs5 is None:
                    session_context[session_date] = False
                    reject_evaluation_bar("RELATIVE_STRENGTH_UNAVAILABLE")
                    continue
                adr_pct = sum(((dec(x["high"]) - dec(x["low"])) / dec(x["close"]) * 100
                               for x in prior_daily[-ADR_LOOKBACK_SESSIONS:]), Decimal(0)) / Decimal(ADR_LOOKBACK_SESSIONS)
                avg_turnover = sum((dec(x["close"]) * dec(x["volume"])
                                    for x in prior_daily[-TURNOVER_LOOKBACK_SESSIONS:]), Decimal(0)) / Decimal(TURNOVER_LOOKBACK_SESSIONS)
                prior_close = dec(prior_daily[-1]["close"])
                day_open = dec(session_rows[0]["open"])
                gap_pct = abs(day_open - prior_close) / prior_close * 100 if prior_close > 0 else Decimal(100)
                context = {
                    "adr_abs": adr_abs, "obstacle_evidence": daily_obstacle_evidence,
                    "relative_strength": (rs20 + rs5) / Decimal(2),
                    "adr_pct": adr_pct, "average_turnover": avg_turnover,
                    "gap_pct": gap_pct, "day_open": day_open,
                    "regime_proxy": regime_proxy,
                }
                session_context[session_date] = context
            if context is False:
                reject_evaluation_bar("DAILY_SESSION_CONTEXT_REJECTED")
                continue
            if len(prefix15) < MINIMUM_15M_CONTEXT_BARS:
                reject_evaluation_bar("15M_CONTEXT_WARMUP")
                continue
            day_range = session_high - session_low
            # Price, turnover, ADR and opening gap remain point-in-time context.
            # The live scanner does not apply these four historical-only hard gates;
            # candidate ranking is reconstructed separately.
            rvol_reference_sessions = _expected_regular_rvol_sessions(
                session_date, holidays, special_sessions, count=TIME_OF_DAY_RVOL_SESSIONS
            )
            rvol_result = time_of_day_relative_volume_diagnostic(
                prefix, lookback=TIME_OF_DAY_RVOL_SESSIONS, expected_sessions=rvol_reference_sessions,
                special_sessions=special_sessions, holidays=holidays
            )
            tod_rvol = rvol_result.get("value")
            if tod_rvol is None:
                rvol_reason = str((rvol_result.get("diagnostics") or {}).get("reason") or "UNKNOWN_RVOL_FAILURE")
                diagnostics["rvol_unavailable_reasons"][rvol_reason] = (
                    diagnostics["rvol_unavailable_reasons"].get(rvol_reason, 0) + 1
                )
                symbol_eval["rvol_unavailable_reasons"][rvol_reason] = (
                    symbol_eval["rvol_unavailable_reasons"].get(rvol_reason, 0) + 1
                )
                reject_evaluation_bar("TIME_OF_DAY_RVOL_UNAVAILABLE")
                continue
            # Match the live scanner's pure ranking components. Historical
            # spread is unavailable and is not fabricated into the liquidity score.
            spread = None
            liquidity = liquidity_score_from_average_turnover(context["average_turnover"])
            adr_score = adr_score_from_average_range_pct(context["adr_pct"])
            if adr_score is None:
                reject_evaluation_bar("ADR_SCORE_UNAVAILABLE")
                continue
            candidate_composite_score = composite_score(
                liquidity_score=str(liquidity), adr_score=str(adr_score)
            )
            if is_evaluation_bar:
                diagnostics["evaluation_setup_evaluations"] += 1
                diagnostics["evaluation_dispositions"]["SETUP_EVALUATED"] = (
                    diagnostics["evaluation_dispositions"].get("SETUP_EVALUATED", 0) + 1
                )
                symbol_eval["accounted"] += 1
                symbol_eval["setup_evaluations"] += 1
            # Reconstruct the same confirmed 5m/15m structural levels used by
            # the shared pure strategy engine. Keep this read-only: historical
            # replay supplies its own completed-candle prefix and never touches
            # the live Candle Store or socket pipeline.
            intraday_obstacle_evidence = confirmed_intraday_structure(prefix, prefix15)
            # Preserve obstacle type and point-in-time provenance until the
            # trigger direction is known. Highs are resistance; lows are support.
            # A valid setup's trigger candle must confirm the setup direction,
            # so trigger candle colour selects the applicable obstacle family.
            complete_obstacle_evidence = list(context["obstacle_evidence"])
            if prior_session_high is not None:
                complete_obstacle_evidence.append({
                    "timeframe": "1D_SESSION", "kind": "PRIOR_SESSION_HIGH",
                    "timestamp": None, "price": str(prior_session_high),
                    "source": "COMPLETED_PRIOR_SESSION_5M_CANDLES",
                })
            if prior_session_low is not None:
                complete_obstacle_evidence.append({
                    "timeframe": "1D_SESSION", "kind": "PRIOR_SESSION_LOW",
                    "timestamp": None, "price": str(prior_session_low),
                    "source": "COMPLETED_PRIOR_SESSION_5M_CANDLES",
                })
            complete_obstacle_evidence.extend(intraday_obstacle_evidence)
            trigger_open = dec(trigger["open"])
            trigger_close = dec(trigger["close"])
            runway_side = "LONG" if trigger_close > trigger_open else (
                "SHORT" if trigger_close < trigger_open else None
            )
            resistance_kinds = {
                "PRIOR_DAILY_HIGH", "CONFIRMED_DAILY_SWING_HIGH",
                "COMPLETED_WEEKLY_HIGH", "PRIOR_SESSION_HIGH",
                "CONFIRMED_SWING_HIGH", "PROVISIONAL_RECENT_HIGH",
            }
            support_kinds = {
                "PRIOR_DAILY_LOW", "CONFIRMED_DAILY_SWING_LOW",
                "COMPLETED_WEEKLY_LOW", "PRIOR_SESSION_LOW",
                "CONFIRMED_SWING_LOW", "PROVISIONAL_RECENT_LOW",
            }
            relevant_kinds = (
                resistance_kinds if runway_side == "LONG" else
                support_kinds if runway_side == "SHORT" else set()
            )
            historical_obstacles = [
                dec(item["price"]) for item in complete_obstacle_evidence
                if item.get("kind") in relevant_kinds
            ]
            excluded_obstacle_evidence = [
                item for item in complete_obstacle_evidence
                if item.get("kind") not in relevant_kinds
            ]
            session_high = max((dec(row["high"]) for row in session_rows), default=dec(context["day_open"]))
            session_low = min((dec(row["low"]) for row in session_rows), default=dec(context["day_open"]))
            adr_capacity = Decimal("0.85") * dec(context["adr_abs"])
            # ADR is a total session high-low range budget. At the trigger
            # close, the remaining LONG boundary is session_low + capacity;
            # the remaining SHORT boundary is session_high - capacity.
            # Measuring from entry preserves pullback runway without resetting
            # the range budget at the session open or ignoring the opposite
            # excursion already consumed.
            directional_adr_boundaries = {
                "LONG": session_low + adr_capacity,
                "SHORT": session_high - adr_capacity,
            }
            result = evaluate_setup(
                symbol, prefix, prefix15, tick_size=tick, obstacles=historical_obstacles,
                adr_abs=context["adr_abs"], day_range=day_range, day_open=context["day_open"],
                relative_strength=context["relative_strength"], liquidity=liquidity,
                spread_pct=str(spread) if spread is not None else None, minimum_score=minimum_score,
                session_candles=session_rows, time_of_day_rvol=tod_rvol,
                obstacle_evidence=intraday_obstacle_evidence,
                runway_adr_boundary_by_side=directional_adr_boundaries)
            if result.get("status") == "SIGNAL":
                runway_inputs = result.setdefault("runway_constraints", {})
                runway_inputs["historical_obstacle_evidence"] = [
                    dict(item) for item in complete_obstacle_evidence
                ]
                runway_inputs["excluded_opposite_type_obstacle_evidence"] = [
                    dict(item) for item in excluded_obstacle_evidence
                ]
                runway_inputs["adr_basis"] = (
                    "14_COMPLETED_SESSION_AVERAGE_HIGH_LOW_RANGE_AS_TOTAL_SESSION_RANGE_BUDGET"
                )
                runway_inputs["adr_boundary_basis"] = (
                    "SESSION_LOW_PLUS_0_85_ADR_FOR_LONG_SESSION_HIGH_MINUS_0_85_ADR_FOR_SHORT"
                )
                runway_inputs["directional_obstacle_policy"] = (
                    "LONG_USES_HIGH_RESISTANCE_LEVELS_ONLY"
                    if runway_side == "LONG" else
                    "SHORT_USES_LOW_SUPPORT_LEVELS_ONLY"
                    if runway_side == "SHORT" else "NO_DIRECTIONAL_TRIGGER"
                )
            if is_evaluation_bar:
                stage_diagnostics = result.get("setup_diagnostics") or {}
                # Historical ADR boundary overrides consume the full session
                # high-low range. Normalize only historical diagnostic evidence;
                # never modify the shared strategy engine or its calculations.
                for window_record in stage_diagnostics.get("window_records") or []:
                    for attempt_record in window_record.get("attempts") or []:
                        risk_inputs = attempt_record.get("risk_inputs")
                        if not isinstance(risk_inputs, dict) or risk_inputs.get("adr_boundary_price") is None:
                            continue
                        risk_inputs.setdefault(
                            "original_strategy_engine_adr_consumption_label",
                            risk_inputs.get("adr_consumption_basis"),
                        )
                        risk_inputs["adr_consumption_basis"] = "FULL_SESSION_HIGH_LOW_RANGE"
                        risk_inputs["adr_consumption_measure"] = "FULL_SESSION_HIGH_LOW_RANGE"
                        risk_inputs["adr_boundary_basis"] = (
                            "SESSION_LOW_PLUS_0_85_ADR_FOR_LONG_SESSION_HIGH_MINUS_0_85_ADR_FOR_SHORT"
                        )
                _accumulate_directional_setup_funnel(
                    diagnostics["directional_setup_funnel"], stage_diagnostics,
                    minimum_score_required,
                )
                if len(diagnostics["runway_failure_samples"]) < 10:
                    diagnostics["runway_failure_samples"].extend(
                        _capture_runway_failure_samples(
                            symbol, trigger, stage_diagnostics, tick,
                            str(spread) if spread is not None else None,
                            context.get("day_open"), context.get("adr_abs"), session_rows,
                            limit=10 - len(diagnostics["runway_failure_samples"]),
                            baseline_minimum_score=minimum_score_required,
                        )
                    )
                if len(diagnostics["runway_validation_samples"]) < 10:
                    diagnostics["runway_validation_samples"].extend(
                        _capture_runway_failure_samples(
                            symbol, trigger, stage_diagnostics, tick,
                            str(spread) if spread is not None else None,
                            context.get("day_open"), context.get("adr_abs"), session_rows,
                            limit=10 - len(diagnostics["runway_validation_samples"]),
                            failure_only=False,
                            baseline_minimum_score=minimum_score_required,
                        )
                    )
                adx_value = (stage_diagnostics.get("indicator_values") or {}).get("adx14_15m")
                if adx_value is not None:
                    if dec(adx_value) >= Decimal("18"):
                        diagnostics["adx_gate_counts"]["passes"] += 1
                    else:
                        diagnostics["adx_gate_counts"]["failures"] += 1
                for stage in ("windows_tested", "directional_impulses", "pullbacks_in_range",
                              "directional_trigger_bars", "valid_triggers", "score_passes", "runway_passes"):
                    value = int(stage_diagnostics.get(stage, 0) or 0)
                    diagnostics["setup_stage_totals"][stage] = diagnostics["setup_stage_totals"].get(stage, 0) + value
                status = str(result.get("status") or "UNKNOWN")
                diagnostics["setup_status_counts"][status] = diagnostics["setup_status_counts"].get(status, 0) + 1
                if status != "SIGNAL":
                    reason = str(result.get("reason") or result.get("failure_reason") or status)
                    diagnostics["setup_failure_counts"][reason] = diagnostics["setup_failure_counts"].get(reason, 0) + 1
            diagnostics["bars_evaluated"] += 1
            symbol_bars_evaluated += 1
            if progress_callback and (symbol_bars_evaluated == 1 or symbol_bars_evaluated % PROGRESS_BAR_REPORT_INTERVAL == 0):
                progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": symbol,
                    "symbols_completed": symbol_index - 1, "symbols_total": total_symbols,
                    "symbol_bars_evaluated": symbol_bars_evaluated,
                    "bars_evaluated": diagnostics["bars_evaluated"],
                    "detail": f"Replaying {symbol} ({symbol_index}/{total_symbols}) · {symbol_bars_evaluated} evaluated bars"})
            if result.get("status") != "SIGNAL":
                continue
            from services.historical_indicator_parity import verify_historical_indicators
            independent_indicator_validation = verify_historical_indicators(
                prefix, prefix15, result.get("indicators") or {}
            )
            if independent_indicator_validation.get("valid") is not True:
                failure_reason = str(
                    independent_indicator_validation.get("failure_reason")
                    or "HISTORICAL_INDICATOR_PARITY_FAILED"
                )
                diagnostics["independent_indicator_failures"][failure_reason] = (
                    diagnostics["independent_indicator_failures"].get(failure_reason, 0) + 1
                )
                failed_side = str(result.get("side") or "").upper()
                if failed_side in diagnostics["directional_setup_funnel"]:
                    diagnostics["directional_setup_funnel"][failed_side]["indicator_validation_failures"] += 1
                continue
            signal_side = str(result.get("side") or "").upper()
            if signal_side in diagnostics["directional_setup_funnel"]:
                diagnostics["directional_setup_funnel"][signal_side]["indicator_validation_passes"] += 1
            # This replay intentionally builds a score-70 superset in one pass
            # for both baseline and sensitivity analysis. Validate the candidate
            # against that generation floor here; the worker applies the recorded
            # regime-specific minimum_score_required when selecting baseline trades.
            # Do not raise this check to the adaptive floor or the 70/75/80/82
            # sensitivity runs would no longer share the same candidate population.
            decision_validation_score = minimum_score
            # Historical-only guard: independently reconcile the exact obstacle
            # price set handed to the shared setup evaluator against the
            # point-in-time historical inputs assembled above. This does not
            # modify the shared/live validator or any live strategy path.
            runway_inputs = result.get("runway_constraints") or {}
            reported_obstacles = runway_inputs.get("obstacles")
            expected_obstacles = historical_obstacles
            try:
                reported_obstacle_set = {
                    dec(value) for value in (reported_obstacles or [])
                }
                expected_obstacle_set = {dec(value) for value in expected_obstacles}
                obstacle_inputs_valid = (
                    isinstance(reported_obstacles, (list, tuple))
                    and reported_obstacle_set == expected_obstacle_set
                    and len(reported_obstacles) == len(expected_obstacles)
                )
            except (TypeError, ValueError, ArithmeticError):
                obstacle_inputs_valid = False
            independent_decision_validation = validate_setup_decision(
                result,
                prefix,
                minimum_score=decision_validation_score,
                tick_size=tick,
                candles_15m=prefix15,
                historical_runway_policy=True,
            )
            directional_side_valid = (
                runway_side in {"LONG", "SHORT"}
                and str(result.get("side") or "").upper() == runway_side
            )
            if not obstacle_inputs_valid or not directional_side_valid:
                independent_decision_validation = {
                    **independent_decision_validation,
                    "status": "FAIL",
                    "valid": False,
                    "failure_reason": (
                        "HISTORICAL_RUNWAY_OBSTACLE_DIRECTION_DOES_NOT_MATCH_SETUP"
                        if not directional_side_valid else
                        "HISTORICAL_RUNWAY_OBSTACLE_INPUTS_DO_NOT_MATCH_POINT_IN_TIME_SOURCE"
                    ),
                    "checks": {
                        **(independent_decision_validation.get("checks") or {}),
                        "historical_obstacle_input_reconciliation": (
                            "PASS" if obstacle_inputs_valid else "FAIL"
                        ),
                        "historical_directional_obstacle_side": (
                            "PASS" if directional_side_valid else "FAIL"
                        ),
                    },
                }
            else:
                checks = independent_decision_validation.setdefault("checks", {})
                checks["historical_obstacle_input_reconciliation"] = "PASS"
                checks["historical_directional_obstacle_side"] = "PASS"
            independent_decision_validation["minimum_score_checked"] = decision_validation_score
            if independent_decision_validation.get("valid") is not True:
                failure_reason = str(
                    independent_decision_validation.get("failure_reason")
                    or "INDEPENDENT_DECISION_VALIDATION_FAILED"
                )
                diagnostics["independent_validation_failures"][failure_reason] = (
                    diagnostics["independent_validation_failures"].get(failure_reason, 0) + 1
                )
                if signal_side in diagnostics["directional_setup_funnel"]:
                    diagnostics["directional_setup_funnel"][signal_side]["decision_validation_failures"] += 1
                if len(diagnostics["independent_validation_failure_samples"]) < 10:
                    diagnostics["independent_validation_failure_samples"].append({
                        "symbol": symbol,
                        "trigger_timestamp": normalize_epoch_seconds(trigger["timestamp"]),
                        "failure_reason": failure_reason,
                        "side": signal_side,
                        "validator_checks": dict(independent_decision_validation.get("checks") or {}),
                        "producer_intraday_structure": [
                            {
                                "timeframe": str(item.get("timeframe")),
                                "kind": str(item.get("kind")),
                                "timestamp": str(item.get("timestamp")),
                                "price": str(item.get("price")),
                            }
                            for item in intraday_obstacle_evidence
                        ],
                        "runway_obstacle_prices": [str(value) for value in historical_obstacles],
                        "complete_historical_obstacle_evidence": [
                            dict(item) for item in complete_obstacle_evidence
                        ],
                        "excluded_opposite_type_obstacle_evidence": [
                            dict(item) for item in excluded_obstacle_evidence
                        ],
                        "reported_runway_constraints": str(result.get("runway_constraints") or {}),
                        "entry_reference": str(result.get("entry_reference")),
                        "stop_loss": str(result.get("stop_loss")),
                        "target_price": str(result.get("target_price")),
                        "runway_r": str(result.get("runway_r")),
                    })
                continue
            if signal_side in diagnostics["directional_setup_funnel"]:
                side_counts = diagnostics["directional_setup_funnel"][signal_side]
                side_counts["decision_validation_passes"] += 1
                if dec(result.get("score") or 0) >= Decimal(str(minimum_score_required)):
                    side_counts["validated_signals"] += 1
            signal_ts = normalize_epoch_seconds(trigger["timestamp"])
            signals.append({
                "symbol": symbol, "status": "SIGNAL", "side": result["side"],
                "tick_size": str(tick),
                "atr14": (result.get("indicators") or {}).get("atr14"),
                "timestamp": signal_ts, "entry": result["entry_reference"],
                "stop": result["stop_loss"], "target": result["target_price"],
                "score": result.get("score"), "runway_r": result.get("runway_r"),
                "regime_proxy": market_state["regime"],
                "daily_regime_proxy": context["regime_proxy"],
                "market_regime": market_state["regime"],
                "regime_confirmations": market_state.get("confirmations"),
                "breadth_pct": market_state.get("breadth_pct"),
                "liquidity_score": str(liquidity),
                "adr_score": str(adr_score),
                "candidate_composite_score": str(candidate_composite_score),
                "tod_rvol": str(tod_rvol),
                "india_vix": market_state.get("india_vix"),
                "minimum_score_required": minimum_score_required,
                "indicator_validation": independent_indicator_validation,
                "decision_validation": independent_decision_validation,
                "signal_reason": "POINT_IN_TIME_STRATEGY_ENGINE_REPLAY",
            })
    signals = _apply_historical_candidate_ranking(signals)
    if progress_callback:
        progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": None,
            "symbols_completed": total_symbols, "symbols_total": total_symbols,
            "bars_evaluated": diagnostics["bars_evaluated"],
            "detail": f"Point-in-time replay complete · {diagnostics['bars_evaluated']} evaluated bars"})
    diagnostics["signals"] = len(signals)
    diagnostics["candidate_funnel"] = {
        "bars_seen": diagnostics["evaluation_bars_seen"],
        "setup_evaluations": diagnostics["evaluation_setup_evaluations"],
        "signals_scoring_" + str(SENSITIVITY_SCORE_THRESHOLDS[0]): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(SENSITIVITY_SCORE_THRESHOLDS[0]))),
        "signals_scoring_" + str(BASELINE_SCORE_THRESHOLD): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(BASELINE_SCORE_THRESHOLD))),
        "signals_scoring_" + str(SENSITIVITY_SCORE_THRESHOLDS[2]): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(SENSITIVITY_SCORE_THRESHOLDS[2]))),
        "candidate_generation_score_floor": int(minimum_score),
        "baseline_score_policy": "75_STRONG_REGIME_82_WEAK_REGIME",
        "setup_status_counts": dict(diagnostics["setup_status_counts"]),
        "setup_failure_counts": dict(diagnostics["setup_failure_counts"]),
        "independent_validation_failures": dict(diagnostics["independent_validation_failures"]),
        "independent_validation_failure_samples": diagnostics["independent_validation_failure_samples"][:10],
        "runway_failure_samples": diagnostics["runway_failure_samples"][:10],
        "runway_validation_samples": diagnostics["runway_validation_samples"][:10],
        "independent_indicator_failures": dict(diagnostics["independent_indicator_failures"]),
        "prefilter_rejections": dict(diagnostics["prefilter_rejections"]),
        "rvol_unavailable_reasons": dict(diagnostics["rvol_unavailable_reasons"]),
        "evaluation_dispositions": dict(diagnostics["evaluation_dispositions"]),
        "evaluation_bars_accounted": sum(diagnostics["evaluation_dispositions"].values()),
        "evaluation_bars_unaccounted": diagnostics["evaluation_bars_seen"] - sum(diagnostics["evaluation_dispositions"].values()),
        "per_symbol_evaluation": diagnostics["per_symbol_evaluation"],
        "setup_stage_totals": dict(diagnostics["setup_stage_totals"]),
        "directional_setup_funnel": diagnostics["directional_setup_funnel"],
            "adx_gate_counts": diagnostics["adx_gate_counts"],
    }
    return {"signals": signals, "diagnostics": diagnostics,
            "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
            "limitations": [
                "Historical bid/ask, L2 depth and executable liquidity are unavailable; spread is treated as unknown, receives neutral strategy scoring, and contributes only the one-tick obstacle buffer.",
                "Historical breadth is approximated from completed equity 5m closes versus prior daily closes; archived quote freshness, bid/ask and depth are unavailable. Intraday India VIX, the live pure regime calculation and two-distinct-15m-bar confirmation are reconstructed from completed candles.",
                "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL inputs are evaluated point-in-time. Simultaneous eligible signals use the live scanner 60/40 liquidity/ADR composite, RVOL and symbol tie-break ranking; the live scanner call does not configure a sector cap.",
                "The baseline applies 75 points in strong regimes and 82 points in weak regimes after historical two-bar confirmation. Sensitivity thresholds remain score-only diagnostics.",
                "Daily NIFTY proxy is retained as a separate diagnostic only; entry gating uses the reconstructed intraday regime.",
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
            "profit_factor": (
                str(sum(wins, Decimal(0)) / sum(losses, Decimal(0))) if losses else
                str(Decimal("Infinity")) if wins else None
            ),
        }
    return result


def _historical_two_r_outcomes(candles_by_symbol, signals, *, slippage_per_share=str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT)):
    """Measure +2R-before-initial-stop within the entry session and EOD boundary.

    Entry is the next completed 5m bar open with adverse entry slippage. The
    execution bar is included because entry occurs at its open. Later sessions
    are excluded: this is an intraday price-path diagnostic, not an overnight
    holding study or a take-profit simulation.
    """
    from datetime import timezone
    from services.exchange_calendar import load_nse_holidays, nse_session_schedule

    calendar = load_nse_holidays()
    if not calendar.get("available"):
        return {
            "status": "UNAVAILABLE",
            "signals_evaluated": 0,
            "signals_skipped": len(signals or []),
            "skip_reasons": {"VERIFIED_NSE_CALENDAR_UNAVAILABLE": len(signals or [])},
            "method": "NEXT_5M_OPEN_WITH_ADVERSE_ENTRY_SLIPPAGE_PRICE_ONLY_SAME_SESSION",
            "costs_included": False,
            "warning": "A verified NSE calendar is required to bound intraday price paths to the session close.",
        }
    holidays = calendar.get("holidays") or set()
    special_sessions = calendar.get("special_sessions") or {}
    slippage = dec(slippage_per_share)
    outcomes = []
    skipped = defaultdict(int)
    for signal in signals:
        symbol = signal.get("symbol")
        rows = candles_by_symbol.get(symbol, [])
        by_stamp = {normalize_epoch_seconds(row["timestamp"]): row for row in rows}
        try:
            signal_ts = normalize_epoch_seconds(signal["timestamp"])
            execution_ts = signal_ts + FIVE_MINUTE_INTERVAL_SECONDS
            execution_bar = by_stamp.get(execution_ts)
            if execution_bar is None:
                skipped["NO_NEXT_BAR_FOR_EXECUTION"] += 1
                continue
            session_date = epoch_ist_date(execution_ts)
            schedule = nse_session_schedule(session_date, holidays, special_sessions)
            if schedule is None:
                skipped["UNVERIFIED_OR_NON_SESSION_ENTRY_DATE"] += 1
                continue
            side = str(signal.get("side", "")).upper()
            if side not in {"LONG", "SHORT"}:
                skipped["INVALID_SIGNAL_OR_CANDLE_DATA"] += 1
                continue
            raw_open = dec(execution_bar["open"])
            entry = raw_open + slippage if side == "LONG" else raw_open - slippage
            if entry <= 0:
                skipped["INVALID_SLIPPAGE_ADJUSTED_ENTRY"] += 1
                continue

            effective_eod_cutoff = (
                EOD_CUTOFF if schedule.get("kind") == "REGULAR"
                else schedule["close_time"]
            )
            session_rows = []
            for row in sorted(rows, key=lambda item: normalize_epoch_seconds(item["timestamp"])):
                stamp = normalize_epoch_seconds(row["timestamp"])
                if epoch_ist_date(stamp) != session_date or stamp < execution_ts:
                    continue
                bar_end = datetime.fromtimestamp(
                    stamp + FIVE_MINUTE_INTERVAL_SECONDS, timezone.utc
                ).astimezone(IST)
                session_rows.append(row)
                # Include the first bar whose close reaches EOD; the simulator
                # checks that bar for stop/target touches before squaring off.
                if bar_end.time().replace(tzinfo=None) >= effective_eod_cutoff:
                    break

            local = datetime.fromtimestamp(execution_ts, timezone.utc).astimezone(IST)
            session_open_minutes = schedule["open_time"].hour * 60 + schedule["open_time"].minute
            session_close_minutes = schedule["close_time"].hour * 60 + schedule["close_time"].minute
            minute = local.hour * 60 + local.minute - session_open_minutes
            bucket_start = session_open_minutes + max(0, minute // OUTCOME_TIME_BUCKET_MINUTES) * OUTCOME_TIME_BUCKET_MINUTES
            bucket_end = min(bucket_start + OUTCOME_TIME_BUCKET_MINUTES, session_close_minutes)
            bucket = (
                f"{bucket_start // 60:02d}:{bucket_start % 60:02d}-"
                f"{bucket_end // 60:02d}:{bucket_end % 60:02d}"
            )
            outcome_signal = {
                "symbol": symbol, "side": side, "entry_price": str(entry),
                "stop_loss": signal["stop"], "signal_timestamp": signal_ts,
                "entry_time_bucket": bucket,
                "market_regime": signal.get("regime_proxy"),
            }
            result = evaluate_two_r_outcome(
                outcome_signal, session_rows,
                costs_per_share=PRICE_ONLY_DIAGNOSTIC_COSTS_PER_SHARE,
            )
            result["execution_timestamp"] = execution_ts
            result["entry_slippage_per_share"] = str(slippage)
            result["session_close_time"] = schedule["close_time"].strftime("%H:%M")
            result["effective_eod_cutoff"] = effective_eod_cutoff.strftime("%H:%M")
            result["outcome_horizon"] = "ENTRY_SESSION_ONLY_THROUGH_EOD_EXIT_BAR"
            outcomes.append(result)
        except (KeyError, TypeError, ValueError, ArithmeticError):
            skipped["INVALID_SIGNAL_OR_CANDLE_DATA"] += 1
    summary = summarize_two_r_outcomes(outcomes)
    summary["signals_evaluated"] = len(outcomes)
    summary["signals_skipped"] = sum(skipped.values())
    summary["skip_reasons"] = dict(skipped)
    summary["method"] = "NEXT_5M_OPEN_WITH_ADVERSE_ENTRY_SLIPPAGE_PRICE_ONLY_SAME_SESSION"
    summary["costs_included"] = False
    summary["outcome_horizon"] = "SAME_NSE_SESSION_ONLY_THROUGH_EOD_EXIT_BAR"
    summary["warning"] = (
        "This measures whether price reached +2R before the initial stop within "
        "the entry session; it excludes later sessions, brokerage, taxes, exit "
        "slippage and portfolio constraints. It is not a net win rate, take-profit "
        "execution, or profitability estimate."
    )
    return summary

def parameter_sensitivity(candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, *,
                          progress_callback=None, replay_at_70=None, entry_windows=None):
    """Compare 70/75/80/82 thresholds from one score-70 point-in-time replay.

    Higher-threshold subsets reuse the same scored signals. Sensitivity varies score
    floors only; its 82-point result does not isolate weak-regime trades or independently
    validate the adaptive 75/82 baseline rule.
    """
    from services.backtest import simulate_trades
    def replay_progress(info):
        if progress_callback:
            progress_callback({**info, "threshold": SENSITIVITY_SCORE_THRESHOLDS[0], "threshold_index": 1,
                "thresholds_total": len(SENSITIVITY_SCORE_THRESHOLDS),
                "detail": f"Threshold {SENSITIVITY_SCORE_THRESHOLDS[0]} · {info.get('detail', '')}"})

    replay = replay_at_70 or generate_point_in_time_signals(
        candles_by_symbol, daily_by_symbol, tick_sizes, index_daily,
        minimum_score=SENSITIVITY_SCORE_THRESHOLDS[0], progress_callback=replay_progress)
    base_signals = replay.get("signals", [])
    runs = {}
    for threshold_index, threshold in enumerate(SENSITIVITY_SCORE_THRESHOLDS, start=1):
        if progress_callback:
            progress_callback({"stage": "SENSITIVITY_AND_RECONCILIATION",
                "threshold": threshold, "threshold_index": threshold_index,
                "thresholds_total": len(SENSITIVITY_SCORE_THRESHOLDS),
                "detail": f"Simulating threshold {threshold} from cached score results ({threshold_index}/{len(SENSITIVITY_SCORE_THRESHOLDS)})"})
        selected = [row for row in base_signals
                    if dec(row.get("score", 0)) >= Decimal(str(threshold))]
        backtest = simulate_trades(
            candles_by_symbol, selected, **historical_simulation_kwargs(),
            fixed_cost=str(PRICE_ONLY_DIAGNOSTIC_COSTS_PER_SHARE), entry_windows=entry_windows)
        closed_rows = list(backtest.get("trades") or [])
        net_r_values = [
            dec(row.get("realised_r"))
            for row in closed_rows if row.get("realised_r") is not None
        ]
        runs[str(threshold)] = {
            "signals": len(selected),
            "bars_evaluated": replay["diagnostics"]["bars_evaluated"],
            "symbols_valid": replay["diagnostics"]["symbols_valid"],
            "closed_trades": backtest.get("closed_trades", 0),
            "ending_equity": backtest.get("ending_equity"),
            "win_rate_pct": backtest.get("win_rate_pct") if backtest.get("closed_trades", 0) else None,
            "profit_factor": backtest.get("profit_factor") if backtest.get("closed_trades", 0) else None,
            "max_drawdown_pct": backtest.get("max_drawdown_pct") if backtest.get("closed_trades", 0) else None,
            "average_net_r": str(sum(net_r_values, Decimal(0)) / Decimal(len(net_r_values))) if net_r_values else None,
            "expectancy_net_per_trade": backtest.get("expectancy_net_per_trade") if closed_rows else None,
            "two_r_before_initial_stop": _historical_two_r_outcomes(
                candles_by_symbol, selected,
                slippage_per_share=historical_simulation_kwargs().get("slippage_per_share", str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT))),
        }
        if progress_callback:
            progress_callback({
                "stage": "SENSITIVITY_AND_RECONCILIATION",
                "threshold": threshold,
                "threshold_index": threshold_index,
                "thresholds_total": len(SENSITIVITY_SCORE_THRESHOLDS),
                "threshold_results": dict(runs),
                "detail": f"Completed threshold {threshold} sensitivity ({threshold_index}/{len(SENSITIVITY_SCORE_THRESHOLDS)})",
            })
    return {"baseline_threshold": str(BASELINE_SCORE_THRESHOLD), "thresholds": runs,
            "replay_passes": 1,
            "warning": "Sensitivity is diagnostic only: thresholds vary the score floor across the same score-70 point-in-time signal set. The 82-point sensitivity result does not isolate weak-regime trades or validate the adaptive 75/82 baseline rule. Do not select a threshold from the same sample used to report performance."}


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
