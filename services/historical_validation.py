"""Point-in-time historical strategy replay and validation helpers.

This module consumes completed FYERS candles only. Every decision is evaluated
from a prefix ending at the trigger candle; future candles are used only by the
execution simulator after a signal has been timestamped.
"""
from collections import defaultdict
from bisect import bisect_left
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from multiprocessing import Manager
from queue import Empty
from zoneinfo import ZoneInfo

from services.strategy_engine import (
    aggregate_15m, confirmed_intraday_structure, dec,
)
from services.historical_strategy_engine import evaluate_setup, historical_relative_strength_score
from services.historical_candle_continuity import is_next_historical_bar
from services.historical_indicator_state import HistoricalIndicatorState
from services.market_context import (
    time_of_day_relative_volume_diagnostic,
    liquidity_score_from_average_turnover, adr_score_from_average_range_pct,
)
from services.scanner import composite_score
from services.scan_validation import validate_candles

from services.historical_scan_validation import validate_historical_setup_decision
from core.time_utils import normalize_epoch_seconds, epoch_ist_date, parse_utc_datetime
from services.historical_replay_policy import (
    BASELINE_SCORE_THRESHOLD, WEAK_REGIME_SCORE_THRESHOLD,
    HISTORICAL_REGIME_SCORE_THRESHOLDS, HISTORICAL_SCORE_POLICY_LABEL,
    historical_score_threshold_for_regime,
    HISTORICAL_MINIMUM_ADX_15M, HISTORICAL_ADX_CONFIRMATION_BARS,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE,
    HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR,
    HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES,
    HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO,
    HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION,
    HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
    HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO,
    HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION,
    HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM,
    HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM,
    HISTORICAL_INDEX_MINIMUM_ADX_5M, HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS,
    HISTORICAL_INDEX_ATR_SMA_LOOKBACK, HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE,
    HISTORICAL_INDEX_MAX_VWAP_CROSSES,
    HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES,

    HISTORICAL_STOCK_MINIMUM_RVOL20,
    HISTORICAL_STOCK_MINIMUM_ADX_5M,
    HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES, HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES,
    HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS,
    HISTORICAL_STOCK_ORB_BARS, HISTORICAL_CIRCUIT_PROTECTION_STATUS,
    HISTORICAL_CIRCUIT_PROTECTION_REASON,
    HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
    HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR,

    REQUIRED_PRIOR_DAILY_SESSIONS,
    ADR_LOOKBACK_SESSIONS, TURNOVER_LOOKBACK_SESSIONS, TIME_OF_DAY_RVOL_SESSIONS,
    INDICATOR_WARMUP_5M_BARS, SESSION_WARMUP_5M_BARS,
    MINIMUM_15M_CONTEXT_BARS, FIVE_MINUTE_BARS_PER_15M,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES, COVERAGE_GAP_SAMPLE_LIMIT,
    RELATIVE_STRENGTH_LONG_LOOKBACK,
    RELATIVE_STRENGTH_SHORT_LOOKBACK, PROGRESS_BAR_REPORT_INTERVAL,
    PRICE_ONLY_DIAGNOSTIC_FIXED_COST_PER_TRADE, NSE_REGULAR_SESSION_OPEN_MINUTES,
    NSE_REGULAR_SESSION_CLOSE_MINUTES, EOD_CUTOFF,
    historical_simulation_kwargs,
)

IST = ZoneInfo("Asia/Kolkata")


def _daily_before(rows, session_date):
    return [x for x in rows if epoch_ist_date(x["timestamp"]) < session_date]


def _daily_context(rows, session_date, holidays=None, special_sessions=None):
    """Validate that all 21 prior NSE daily sessions are present and aligned."""
    if len(rows) < REQUIRED_PRIOR_DAILY_SESSIONS:
        return None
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
    return True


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


def _empty_directional_setup_funnel():
    fields = (
        "attempts", "impulse_windows", "pullback_passes",
        "pullback_rejection_passes", "pullback_rejection_rejections",
        "pullback_vwap_side_passes", "pullback_vwap_side_rejections",
        "trigger_vwap_side_passes", "trigger_vwap_side_rejections",
        "trigger_vwap_slope_passes", "trigger_vwap_slope_rejections",
        "trigger_range_passes", "trigger_range_rejections",
        "trigger_direction_passes", "trigger_direction_rejections",
        "previous_bar_break_passes", "previous_bar_break_rejections",
        "body_passes", "body_rejections",
        "close_location_passes", "close_location_rejections",
        "vwap_distance_passes", "vwap_distance_rejections",
        "trigger_confirmation_rejections", "score_rejections", "stop_valid_rejections",
        "short_trigger_range_passes", "short_trigger_range_rejections",
        "trigger_confirmation_passes", "score_passes",
        "stop_valid_passes",
        "indicator_validation_passes", "decision_validation_passes",
        "validated_signals", "validated_signal_rejections",
        "indicator_validation_failures", "decision_validation_failures",
        # Unique symbol/session/trigger/side opportunities, distinct from
        # the overlapping impulse/pullback window-attempt counters above.
        "unique_trigger_opportunities", "unique_pullback_passes",
        "unique_trigger_direction_passes", "unique_previous_bar_break_passes",
        "unique_body_passes", "unique_close_location_passes",
        "unique_vwap_distance_passes", "unique_trigger_confirmation_passes",
        "unique_score_passes", "unique_stop_valid_passes",
    )
    return {
        side: {
            **{field: 0 for field in fields},
            "stage_flow": {
                name: {"eligible": 0, "evaluated": 0, "passed": 0, "rejected": 0, "missing": 0}
                for name in (
                    "window_continuity", "directional_impulse", "impulse_quality",
                    "pullback_retracement", "pullback_rejection", "pullback_vwap",
                    "trigger_direction", "regime_alignment", "trigger_confirmation",
                    "composite_score", "structural_stop",
                )
            },
        }
        for side in ("LONG", "SHORT")
    }



def _empty_signal_flow_filter_counts():
    """Per-filter outcomes for the 18 independently published replay checks."""
    return {
        str(index): {
            side: {"evaluated": 0, "passed": 0, "rejected": 0}
            for side in ("LONG", "SHORT")
        }
        for index in range(1, 19)
    }


def _record_signal_flow_filter(counts, filter_number, side, passed):
    """Record only an actually evaluated filter outcome; never infer a pass."""
    row = (counts or {}).get(str(filter_number))
    side = str(side or "").upper()
    if not isinstance(row, dict) or side not in row or passed is None:
        return
    row[side]["evaluated"] += 1
    row[side]["passed" if passed else "rejected"] += 1


def _merge_signal_flow_filter_counts(target, source):
    for filter_number, sides in (source or {}).items():
        if filter_number not in target:
            continue
        for side in ("LONG", "SHORT"):
            incoming = (sides or {}).get(side) or {}
            current = target[filter_number][side]
            for field in ("evaluated", "passed", "rejected"):
                current[field] += int(incoming.get(field) or 0)

def _merge_directional_setup_funnels(target, source):
    """Add per-side directional setup-funnel counters from a symbol replay.

    The target is initialized by _empty_directional_setup_funnel(), so its
    keys define the canonical counter schema. Missing source sides/counters
    contribute zero; source-only keys are ignored to keep the report schema
    stable across worker processes.
    """
    if not isinstance(target, dict) or not isinstance(source, dict):
        raise TypeError("Directional setup funnel merge requires dictionaries")

    for side in ("LONG", "SHORT"):
        target_counts = target.get(side)
        source_counts = source.get(side) or {}
        if not isinstance(target_counts, dict) or not isinstance(source_counts, dict):
            raise TypeError(f"Invalid directional setup funnel counters for {side}")

        for field in target_counts:
            current = target_counts.get(field, 0)
            increment = source_counts.get(field, 0)
            if field == "stage_flow":
                for stage_name, stage_counts in (increment or {}).items():
                    target_stage = current.setdefault(stage_name, {
                        "eligible": 0, "evaluated": 0, "passed": 0, "rejected": 0, "missing": 0,
                    })
                    for outcome in ("eligible", "evaluated", "passed", "rejected", "missing"):
                        target_stage[outcome] += int(stage_counts.get(outcome) or 0)
                continue
            if current is None:
                current = 0
            if increment is None:
                increment = 0
            if isinstance(current, bool) or not isinstance(current, int):
                raise TypeError(f"Invalid target directional setup counter {side}.{field}")
            if isinstance(increment, bool) or not isinstance(increment, int):
                raise TypeError(f"Invalid source directional setup counter {side}.{field}")
            target_counts[field] = current + increment




def _build_six_stage_signal_funnel(diagnostics, market_context_timeline):
    """Publish six-stage counts without mixing candidate units or inventing outcomes.

    Market stages use point-in-time NIFTY timestamps; stock filters use actual
    per-side filter checks; setup stages use identity-deduplicated setup-stage
    checks. The unit is included because these denominators are intentionally
    not interchangeable.
    """
    def blank(unit):
        return {
            "unit": unit,
            "evaluated": 0, "passed": 0, "rejected": 0, "missing": 0,
            "not_reached": None,
            "by_side": {
                side: {"evaluated": 0, "passed": 0, "rejected": 0, "missing": 0}
                for side in ("LONG", "SHORT")
            },
        }

    result = {
        "version": "six-stage-funnel-v1",
        "denominator_note": (
            "Counts are stage-specific observations, not a single population: "
            "Stages 1-2 are NIFTY timestamps; Stage 3 is stock filter checks; "
            "Stages 4-6 are deduplicated setup-stage checks. Not-reached is "
            "not inferred where no common eligible-candidate denominator exists."
        ),
        "stages": {},
    }
    stage1 = blank("NIFTY market timestamps")
    stage2 = blank("Directional NIFTY market-quality timestamps")
    for state in (market_context_timeline or {}).values():
        base = str(state.get("base_classifier_regime") or "").upper()
        side = (
            "LONG" if base in {"STRONG_BULLISH", "WEAK_BULLISH"}
            else "SHORT" if base in {"STRONG_BEARISH", "WEAK_BEARISH"}
            else None
        )
        stage1["evaluated"] += 1
        if side is None:
            stage1["rejected"] += 1
            continue
        stage1_side = stage1["by_side"][side]
        stage1_side["evaluated"] += 1
        confirmed = state.get("confirmed") is True
        if confirmed:
            stage1["passed"] += 1
            stage1_side["passed"] += 1
        else:
            stage1["rejected"] += 1
            stage1_side["rejected"] += 1

        quality = str(state.get("market_regime_quality_gate") or "").upper()
        stage2["evaluated"] += 1
        side_counts = stage2["by_side"][side]
        side_counts["evaluated"] += 1
        if quality == "PASS":
            stage2["passed"] += 1
            side_counts["passed"] += 1
        elif quality == "BLOCKED":
            stage2["rejected"] += 1
            side_counts["rejected"] += 1
        else:
            stage2["missing"] += 1
            side_counts["missing"] += 1

    result["stages"]["1"] = stage1
    result["stages"]["2"] = stage2

    filter_counts = diagnostics.get("signal_flow_filter_counts") or {}
    def add_filter_group(stage, filter_numbers):
        for number in filter_numbers:
            for side in ("LONG", "SHORT"):
                counts = ((filter_counts.get(str(number)) or {}).get(side) or {})
                target = stage["by_side"][side]
                for field in ("evaluated", "passed", "rejected"):
                    amount = int(counts.get(field) or 0)
                    target[field] += amount
                    stage[field] += amount

    stage3 = blank("Per-side stock filter checks")
    add_filter_group(stage3, range(6, 11))
    result["stages"]["3"] = stage3

    funnel = diagnostics.get("directional_setup_funnel") or {}
    def add_setup_group(stage, stage_names, include_validation=False):
        for side in ("LONG", "SHORT"):
            target = stage["by_side"][side]
            side_funnel = funnel.get(side) or {}
            for stage_name in stage_names:
                item = ((side_funnel.get("stage_flow") or {}).get(stage_name) or {})
                for field in ("evaluated", "passed", "rejected", "missing"):
                    amount = int(item.get(field) or 0)
                    target[field] += amount
                    stage[field] += amount
            if include_validation:
                validation_pairs = (
                    ("indicator_validation_passes", "indicator_validation_failures"),
                    ("decision_validation_passes", "decision_validation_failures"),
                )
                for passed_key, rejected_key in validation_pairs:
                    passed = int(side_funnel.get(passed_key) or 0)
                    rejected = int(side_funnel.get(rejected_key) or 0)
                    target["evaluated"] += passed + rejected
                    target["passed"] += passed
                    target["rejected"] += rejected
                    stage["evaluated"] += passed + rejected
                    stage["passed"] += passed
                    stage["rejected"] += rejected

    stage4 = blank("Deduplicated setup-stage checks")
    add_setup_group(stage4, (
        "window_continuity", "directional_impulse", "impulse_quality",
        "pullback_retracement", "pullback_rejection", "pullback_vwap",
        "trigger_direction", "regime_alignment",
    ))
    result["stages"]["4"] = stage4

    stage5 = blank("Deduplicated trigger-confirmation checks")
    add_setup_group(stage5, ("trigger_confirmation",))
    result["stages"]["5"] = stage5

    stage6 = blank("Score, stop and independent-validation checks")
    add_setup_group(stage6, ("composite_score", "structural_stop"), include_validation=True)
    result["stages"]["6"] = stage6
    return result

def _failed_symbol_replay_result(symbol, exc):
    """Return a schema-compatible isolated failure for one symbol's replay."""
    error = f"{type(exc).__name__}: {str(exc)[:240]}"
    diagnostics = {
        "symbols_requested": 1,
        "symbols_valid": 0,
        "bars_seen": 0,
        "bars_evaluated": 0,
        "evaluation_bars_seen": 0,
        "evaluation_setup_evaluations": 0,
        "setup_status_counts": {},
        "setup_failure_counts": {},
        "independent_validation_failures": {},
        "market_regime_block_reasons": {},
                   "stock_quality_filter_rejections": {},
        "independent_validation_failure_samples": [],
        "stage_rejection_samples": [],
        "independent_indicator_failures": {},
        "prefilter_rejections": {},
        "evaluation_dispositions": {},
        "rvol_unavailable_reasons": {},
        "per_symbol_evaluation": {},
        "setup_stage_totals": {},
        "chop_resilience_diagnostics": {
            "vwap_crossing_window_samples": 0,
            "vwap_crossing_window_unavailable": 0,
            "vwap_crossing_count_distribution": {},
            "adx_three_bar_samples": 0,
            "adx_falling_sequences": 0,
            "adx_mixed_or_rising_sequences": 0,
            "adx_falling_steps_total": 0,
            "by_regime": {},
        },
        "directional_setup_funnel": _empty_directional_setup_funnel(),
        "signal_flow_filter_counts": _empty_signal_flow_filter_counts(),
        "adx_gate_counts": {"passes": 0, "failures": 0},
        "signals": 0,
        "symbols_skipped": {symbol: "UNEXPECTED_SYMBOL_REPLAY_ERROR"},
        "symbol_errors": {symbol: error},
        "historical_market_context": None,
    }
    return {
        "signals": [],
        "diagnostics": diagnostics,
        "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
        "limitations": [],
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _accumulate_directional_setup_funnel(funnel, setup_diagnostics, minimum_score):
    """Accumulate deduplicated, identity-linked sequential replay diagnostics.

    Every stable setup-window ID is tested against both directional hypotheses.
    Downstream candidate stages are counted only from the matching side's
    stable candidate ID and only after the preceding stage passed. Unique
    trigger-opportunity summaries remain separate from overlapping windows.
    """
    unique = {}
    seen_window_ids = set()
    seen_candidate_ids = set()
    def record_stage(counts, stage_name, passed):
        stage = counts["stage_flow"][stage_name]
        stage["eligible"] += 1
        if not isinstance(passed, bool):
            stage["missing"] += 1
            return
        stage["evaluated"] += 1
        stage["passed" if passed else "rejected"] += 1

    for window in (setup_diagnostics or {}).get("window_records") or []:
        window_id = str(window.get("window_id") or "")
        if not window_id or window_id in seen_window_ids:
            continue
        seen_window_ids.add(window_id)
        window_side = str(window.get("impulse_direction") or "").upper()
        contiguous = window.get("rejection_reason") != "GAP_IN_SETUP_WINDOW"
        # Every contiguous setup window is tested for both directional hypotheses.
        # The opposite and NON_DIRECTIONAL outcomes are explicit rejections rather
        # than silently disappearing from the denominator.
        for side in ("LONG", "SHORT"):
            counts = funnel[side]
            record_stage(counts, "window_continuity", contiguous)
            if not contiguous:
                continue
            directional_pass = window_side == side
            record_stage(counts, "directional_impulse", directional_pass)
            if directional_pass:
                quality = window.get("long_impulse_quality" if side == "LONG" else "short_impulse_quality")
                record_stage(
                    counts, "impulse_quality",
                    quality.get("passed") if isinstance(quality, dict) else None,
                )
        for attempt in window.get("attempts") or []:
            side = str(attempt.get("side") or "").upper()
            candidate_id = str(attempt.get("candidate_id") or "")
            if (
                side not in funnel
                or candidate_id != f"{window_id}|{side}"
                or attempt.get("window_id") != window_id
                or candidate_id in seen_candidate_ids
            ):
                continue
            seen_candidate_ids.add(candidate_id)
            counts = funnel[side]
            record_stage(counts, "pullback_retracement", attempt.get("pullback_in_directional_band"))
            if attempt.get("pullback_in_directional_band") is True:
                rejection = attempt.get("pullback_rejection") or {}
                record_stage(
                    counts, "pullback_rejection",
                    rejection.get("passed") if isinstance(rejection, dict) else None,
                )
            pullback_vwap_key = "stock_pullback_above_vwap" if side == "LONG" else "stock_pullback_below_vwap"
            pullback_vwap_result = attempt.get(pullback_vwap_key)
            if (attempt.get("pullback_rejection") or {}).get("passed") is True:
                record_stage(counts, "pullback_vwap", pullback_vwap_result)
            if pullback_vwap_result is True:
                record_stage(counts, "trigger_direction", attempt.get("trigger_candle_direction_match"))
            counts["attempts"] += 1
            counts["impulse_windows"] += 1
            pullback_rejection = attempt.get("pullback_rejection") or {}
            if pullback_rejection.get("passed") is True:
                counts["pullback_rejection_passes"] += 1
            elif pullback_rejection.get("passed") is False:
                counts["pullback_rejection_rejections"] += 1
            pullback_vwap_key = "stock_pullback_above_vwap" if side == "LONG" else "stock_pullback_below_vwap"
            pullback_vwap_pass = attempt.get(pullback_vwap_key)
            if pullback_vwap_pass is True:
                counts["pullback_vwap_side_passes"] += 1
            elif pullback_vwap_pass is False:
                counts["pullback_vwap_side_rejections"] += 1
            if attempt.get("pullback_in_directional_band") is True:
                counts["pullback_passes"] += 1
            if attempt.get("trigger_candle_direction_match") is True:
                counts["trigger_direction_passes"] += 1
            elif attempt.get("trigger_candle_direction_match") is False:
                counts["trigger_direction_rejections"] += 1
            trigger = attempt.get("trigger_evaluation") or {}
            checks = trigger.get("checks") or {}
            if "vwap_side" in checks:
                counts["trigger_vwap_side_passes" if checks.get("vwap_side") is True else "trigger_vwap_side_rejections"] += 1
            if "vwap_slope" in checks and checks.get("vwap_slope_history_available") is True:
                counts["trigger_vwap_slope_passes" if checks.get("vwap_slope") is True else "trigger_vwap_slope_rejections"] += 1
            range_key = "long_trigger_range_within_limit" if side == "LONG" else "short_trigger_range_within_limit"
            if range_key in checks:
                counts["trigger_range_passes" if checks.get(range_key) is True else "trigger_range_rejections"] += 1
            if side == "SHORT":
                if checks.get("short_trigger_range_within_limit") is True:
                    counts["short_trigger_range_passes"] += 1
                elif checks.get("short_trigger_range_within_limit") is False:
                    counts["short_trigger_range_rejections"] += 1
            if "previous_bar_break" in checks:
                counts["previous_bar_break_passes" if checks.get("previous_bar_break") is True else "previous_bar_break_rejections"] += 1
            if "body_at_least_65pct" in checks:
                counts["body_passes" if checks.get("body_at_least_65pct") is True else "body_rejections"] += 1
            if "close_location" in checks:
                counts["close_location_passes" if checks.get("close_location") is True else "close_location_rejections"] += 1
            if "vwap_distance_within_2_2_atr" in checks:
                counts["vwap_distance_passes" if checks.get("vwap_distance_within_2_2_atr") is True else "vwap_distance_rejections"] += 1
            direction_passed = attempt.get("trigger_candle_direction_match") is True
            if direction_passed:
                # The evaluator checks directional market-regime alignment after
                # trigger-candle direction and before running the trigger bundle.
                # A wrong-side candidate is a real alignment rejection, not a
                # missing trigger-confirmation observation.
                regime_aligned = attempt.get("rejection_stage") != "REGIME_ALIGNMENT"
                record_stage(counts, "regime_alignment", regime_aligned)
                if regime_aligned:
                    trigger_passed = trigger.get("passed")
                    record_stage(counts, "trigger_confirmation", trigger_passed)
                    if trigger_passed is True:
                        counts["trigger_confirmation_passes"] += 1
                    elif trigger_passed is False:
                        counts["trigger_confirmation_rejections"] += 1
            try:
                score = Decimal(str(attempt.get("score")))
                minimum = Decimal(str(minimum_score))
            except Exception:
                score = minimum = None
            score_passed = score is not None and minimum is not None and score >= minimum
            if trigger.get("passed") is True:
                score_outcome = score_passed if score is not None and minimum is not None else None
                record_stage(counts, "composite_score", score_outcome)
                if score_outcome is True:
                    counts["score_passes"] += 1
                elif score_outcome is False:
                    counts["score_rejections"] += 1
            if score_passed:
                if attempt.get("risk_result"):
                    counts["stop_valid_passes"] += 1
                    record_stage(counts, "structural_stop", True)
                elif attempt.get("structural_stop_failure_reason"):
                    counts["stop_valid_rejections"] += 1
                    record_stage(counts, "structural_stop", False)
                else:
                    record_stage(counts, "structural_stop", None)

            state = unique.setdefault(side, {
                "pullback": False, "direction": False, "break": False,
                "body": False, "close": False, "vwap": False,
                "trigger": False, "score": False, "stop_valid": False,
                })
            state["pullback"] |= attempt.get("pullback_in_directional_band") is True
            state["direction"] |= attempt.get("trigger_candle_direction_match") is True
            state["break"] |= checks.get("previous_bar_break") is True
            state["body"] |= checks.get("body_at_least_65pct") is True
            state["close"] |= checks.get("close_location") is True
            state["vwap"] |= checks.get("vwap_distance_within_2_2_atr") is True
            state["trigger"] |= trigger.get("passed") is True
            if score_passed:
                state["score"] = True
            if attempt.get("risk_result"):
                state["stop_valid"] = True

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
    }
    for side, state in unique.items():
        counts = funnel[side]
        counts["unique_trigger_opportunities"] += 1
        for state_key, field in unique_field_map.items():
            if state[state_key]:
                counts[field] += 1



_HISTORICAL_SYMBOL_WORKER_CONTEXT = None


def _initialize_historical_symbol_worker(context):
    """Install immutable replay context once in each spawned process."""
    global _HISTORICAL_SYMBOL_WORKER_CONTEXT
    _HISTORICAL_SYMBOL_WORKER_CONTEXT = context


def _historical_symbol_worker(task):
    """Compute one symbol's point-in-time signals; portfolio accounting stays in parent."""
    context = _HISTORICAL_SYMBOL_WORKER_CONTEXT
    if not isinstance(context, dict):
        raise RuntimeError("HISTORICAL_SYMBOL_WORKER_CONTEXT_NOT_INITIALIZED")
    symbol, candles, daily, tick_size = task
    try:
        def worker_progress(info):
            progress_queue = context.get("progress_queue")
            if progress_queue is not None and info.get("symbol_evaluation_bars_processed") is not None:
                progress_queue.put(info)

        return generate_point_in_time_signals(
            {symbol: candles}, {symbol: daily}, {symbol: tick_size},
            context["index_daily"],
            minimum_score=context["minimum_score"],
            progress_callback=worker_progress,
            evaluation_session_dates=context["evaluation_dates"],
            holidays=context["holidays"],
            special_sessions=context["special_sessions"],
            calendar_years=context["calendar_years"],
            # Shared market context is already prebuilt in the parent.
            market_context_timeline=context["market_context_timeline"],
        )
    except Exception as exc:
        if type(exc).__name__ == "_ResearchWindowClosed":
            raise
        return _failed_symbol_replay_result(symbol, exc)


def generate_point_in_time_signals(candles_by_symbol, daily_by_symbol, tick_sizes,
                                   index_daily, *, minimum_score=BASELINE_SCORE_THRESHOLD, progress_callback=None,
                                   evaluation_session_dates=None,
                                   holidays=None, special_sessions=None, calendar_years=None,
                                   index_5m=None, vix_5m=None,
                                   market_context_timeline=None):
    """Replay the existing setup engine at each completed 5m close, without look-ahead.

    Intraday regime and two-bar confirmation are reconstructed from completed
    NIFTY/VIX/equity candles. Historical quote freshness, bid/ask and depth are
    unavailable; spread is treated as unknown rather than fabricated.
    """
    from services.historical_market_context import build_historical_regime_timeline
    from services.exchange_calendar import ensure_nse_calendar_years
    calendar_collections = [
        candles_by_symbol, daily_by_symbol,
        {"index_daily": index_daily},
        {"index_5m": index_5m or [], "vix_5m": vix_5m or []},
    ]
    observed_calendar_years = set()
    calendar_scan_total = sum(
        len(rows or [])
        for collection in calendar_collections
        for rows in (collection or {}).values()
    )
    calendar_scan_processed = 0
    for collection in calendar_collections:
        for rows in (collection or {}).values():
            for row in rows or []:
                calendar_scan_processed += 1
                try:
                    observed_calendar_years.add(epoch_ist_date(row["timestamp"]).year)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    pass
                if progress_callback and (
                    calendar_scan_processed == 1
                    or calendar_scan_processed % 500 == 0
                    or calendar_scan_processed == calendar_scan_total
                ):
                    progress_callback({
                        "progress_phase": "REPLAY_CALENDAR_SCAN",
                        "progress_processed": calendar_scan_processed,
                        "progress_total": calendar_scan_total,
                    })

    if holidays is None and special_sessions is None and calendar_years is None:
        calendar = ensure_nse_calendar_years(observed_calendar_years)
        if not calendar.get("available"):
            raise RuntimeError(
                str(calendar.get("reason") or "VERIFIED_NSE_HOLIDAY_CALENDAR_UNAVAILABLE")
            )
        holidays = calendar.get("holidays") or set()
        special_sessions = calendar.get("special_sessions") or {}
        calendar_years = calendar.get("calendar_years") or []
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
    missing_calendar_years = sorted(observed_calendar_years - verified_calendar_years)
    if missing_calendar_years:
        raise ValueError(
            "HISTORICAL_CALENDAR_DOES_NOT_COVER_INPUT_DATA_YEARS: "
            f"missing={missing_calendar_years}; "
            f"verified={sorted(verified_calendar_years)}"
        )

    market_context_diagnostics = None
    if market_context_timeline is None:
        market_context_timeline, market_context_diagnostics = build_historical_regime_timeline(
            candles_by_symbol, daily_by_symbol, index_5m or [], vix_5m or [],
            holidays=holidays, special_sessions=special_sessions,
            calendar_years=calendar_years,
            progress_callback=progress_callback,
        )
    signals = []
    evaluation_dates = (None if evaluation_session_dates is None
                        else set(evaluation_session_dates))
    diagnostics = {"symbols_requested": len(candles_by_symbol), "symbols_valid": 0,
                   "bars_seen": 0, "bars_evaluated": 0,
                   "evaluation_bars_seen": 0, "evaluation_setup_evaluations": 0,
                   "setup_status_counts": {}, "setup_failure_counts": {},
                   "independent_validation_failures": {},
                   "market_regime_block_reasons": {},
                   "stock_quality_filter_rejections": {},
                   "independent_validation_failure_samples": [],
                   "stage_rejection_samples": [],
                   "independent_indicator_failures": {},
                   "prefilter_rejections": {}, "evaluation_dispositions": {},
                   "rvol_unavailable_reasons": {},
                   "per_symbol_evaluation": {}, "setup_stage_totals": {},
                   "chop_resilience_diagnostics": {
            "vwap_crossing_window_samples": 0,
            "vwap_crossing_window_unavailable": 0,
            "vwap_crossing_count_distribution": {},
            "adx_three_bar_samples": 0,
            "adx_falling_sequences": 0,
            "adx_mixed_or_rising_sequences": 0,
            "adx_falling_steps_total": 0,
            "by_regime": {},
        },
                   "directional_setup_funnel": _empty_directional_setup_funnel(),
                   "signal_flow_filter_counts": _empty_signal_flow_filter_counts(),
                   "historical_continuity_resets": 0,
                   "symbol_errors": {},
                   "adx_gate_counts": {"passes": 0, "failures": 0},
                   "signals": 0, "symbols_skipped": {},
                   "regime_proxy": "HISTORICAL_INTRADAY_MARKET_REGIME",
                   "regime_proxy_method": "HISTORICAL_REPLAY_QUALITY_OVERLAY_ON_SHARED_PURE_REGIME_WITH_OHLC_BREADTH_AND_TWO_BAR_CONFIRMATION",
                   "historical_market_context": market_context_diagnostics}
    from services.market_data import WATCHLIST
    max_symbols = len(WATCHLIST)
    if len(candles_by_symbol) > max_symbols:
        raise ValueError(
            f"Historical replay is limited to the configured universe ({max_symbols} symbols)."
        )
    total_symbols = max(1, len(candles_by_symbol))
    if len(candles_by_symbol) > 1:
        items = list(candles_by_symbol.items())
        tasks = [
            (symbol, raw5, daily_by_symbol.get(symbol, []), tick_sizes.get(symbol))
            for symbol, raw5 in items
        ]
        # Start the heaviest symbols first to reduce the final straggler tail.
        # The original 'items' order is retained for deterministic aggregation.
        tasks.sort(key=lambda task: -(len(task[1]) + len(task[2])))
        evaluation_bar_totals = {
            symbol: sum(
                1 for row in raw5
                if evaluation_dates is None
                or epoch_ist_date(row["timestamp"]).isoformat() in evaluation_dates
            )
            for symbol, raw5 in items
        }
        worker_context = {
            "index_daily": index_daily,
            "evaluation_bar_totals": evaluation_bar_totals,
            "minimum_score": minimum_score,
            "evaluation_dates": evaluation_dates,
            "holidays": set(holidays or []),
            "special_sessions": dict(special_sessions or {}),
            "calendar_years": sorted(verified_calendar_years),
            # The timeline was built in the parent before worker dispatch.
            # Passing its source candle arrays as well would duplicate large,
            # unused payloads in every spawned worker.
            "market_context_timeline": market_context_timeline,
        }
        worker_count = min(3, len(tasks))
        diagnostics["parallel_replay"] = {
            "enabled": True,
            "worker_processes": worker_count,
            "worker_limit": 3,
            "scope": "INDEPENDENT_PER_SYMBOL_POINT_IN_TIME_SIGNAL_COMPUTATION",
            "within_symbol_order": "CHRONOLOGICAL_SEQUENTIAL",
            "portfolio_simulation": "CENTRALIZED_AFTER_SIGNAL_AGGREGATION",
            "scheduling": "LARGEST_SYMBOL_WORKLOAD_FIRST",
            "submission": "BOUNDED_IN_FLIGHT_DYNAMIC_REFILL",
            "max_in_flight_tasks": min(len(tasks), worker_count * 2),
            "worker_context": "INITIALIZED_ONCE_PER_PROCESS_WITH_PREBUILT_MARKET_TIMELINE",
        }
        completed_results = {}
        completed = 0
        completed_bars_evaluated = 0
        process_pool_fallback = None
        progress_callback_error = None
        progress_by_symbol = {symbol: 0 for symbol, _ in items}
        total_evaluation_bars = sum(evaluation_bar_totals.values())
        manager = Manager()
        progress_queue = manager.Queue()
        worker_context["progress_queue"] = progress_queue

        def publish_bar_progress(info):
            symbol = info.get("symbol")
            if symbol not in progress_by_symbol:
                return
            expected = evaluation_bar_totals.get(symbol, 0)
            progress_by_symbol[symbol] = min(
                expected, max(progress_by_symbol[symbol], int(info.get("symbol_evaluation_bars_processed", 0) or 0))
            )
            if progress_callback:
                progress_callback({
                    "stage": "POINT_IN_TIME_REPLAY",
                    "symbol": symbol,
                    "symbols_completed": completed,
                    "symbols_total": total_symbols,
                    "evaluation_bars_processed": sum(progress_by_symbol.values()),
                    "evaluation_bars_total": total_evaluation_bars,
                    "symbol_evaluation_bars_processed": progress_by_symbol[symbol],
                    "symbol_evaluation_bars_total": expected,
                    "detail": (
                        f"Replaying {symbol} · "
                        f"{progress_by_symbol[symbol]:,}/{expected:,} evaluation candles"
                    ),
                })

        def drain_progress_queue():
            while True:
                try:
                    publish_bar_progress(progress_queue.get_nowait())
                except Empty:
                    break

        def report_completion(symbol, part, *, fallback=False):
            nonlocal completed, completed_bars_evaluated
            completed += 1
            progress_by_symbol[symbol] = evaluation_bar_totals.get(symbol, progress_by_symbol.get(symbol, 0))
            part_diag = (part or {}).get("diagnostics") or {}
            completed_bars_evaluated += int(part_diag.get("bars_evaluated", 0) or 0)
            if progress_callback:
                progress_callback({
                    "stage": "POINT_IN_TIME_REPLAY",
                    "symbol": symbol,
                    "symbols_completed": completed,
                    "symbols_total": total_symbols,
                    "evaluation_bars_processed": sum(progress_by_symbol.values()),
                    "evaluation_bars_total": total_evaluation_bars,
                    "bars_evaluated": completed_bars_evaluated,
                    "symbol_bars_evaluated": part_diag.get("bars_evaluated", 0),
                    "detail": (
                        f"Sequential fallback completed {symbol} ({completed}/{total_symbols})"
                        if fallback else f"Completed {symbol} ({completed}/{total_symbols})"
                    ),
                })

        try:
            with ProcessPoolExecutor(
                max_workers=worker_count,
                initializer=_initialize_historical_symbol_worker,
                initargs=(worker_context,),
            ) as pool:
                # Bound queued IPC payloads while keeping workers continuously fed.
                # Each completed task immediately makes room for the next stock.
                max_in_flight = min(len(tasks), worker_count * 2)
                next_task_index = 0
                futures = {}
                while next_task_index < max_in_flight:
                    task = tasks[next_task_index]
                    futures[pool.submit(_historical_symbol_worker, task)] = task[0]
                    next_task_index += 1

                while futures:
                    finished, _ = wait(futures, timeout=0.5, return_when=FIRST_COMPLETED)
                    drain_progress_queue()
                    # Stable handling when several workers finish in the same wait.
                    for future in sorted(finished, key=lambda item: futures[item]):
                        symbol = futures.pop(future)
                        part = future.result()
                        completed_results[symbol] = part
                        drain_progress_queue()
                        try:
                            report_completion(symbol, part)
                        except Exception as callback_exc:
                            progress_callback_error = callback_exc
                            raise
                        if next_task_index < len(tasks):
                            task = tasks[next_task_index]
                            futures[pool.submit(_historical_symbol_worker, task)] = task[0]
                            next_task_index += 1
        except Exception as exc:
            if progress_callback_error is not None:
                manager.shutdown()
                raise progress_callback_error
            if type(exc).__name__ == "_ResearchWindowClosed":
                raise
            process_pool_fallback = {
                "used": True,
                "error_type": type(exc).__name__,
                "error": str(exc)[:240],
                "strategy": "REPLAY_ALL_SYMBOLS_SEQUENTIALLY_IN_PARENT",
            }
            completed_results = {}
            completed = 0
            completed_bars_evaluated = 0
            _initialize_historical_symbol_worker(worker_context)
            for task in tasks:
                symbol = task[0]
                part = _historical_symbol_worker(task)
                drain_progress_queue()
                completed_results[symbol] = part
                report_completion(symbol, part, fallback=True)
        manager.shutdown()

        # Merge in source-universe order so output is deterministic even when
        # worker completion order differs between runs.
        combined_signals = []
        for symbol, _ in items:
            part = completed_results[symbol]
            combined_signals.extend(part.get("signals") or [])
            diag = part.get("diagnostics") or {}
            diagnostics["symbols_valid"] += diag.get("symbols_valid", 0)
            for key in ("bars_seen", "evaluation_bars_seen", "evaluation_setup_evaluations"):
                diagnostics[key] += diag.get(key, 0)
            for key in (
                "setup_status_counts", "setup_failure_counts",
                "independent_validation_failures", "market_regime_block_reasons",
                "independent_indicator_failures", "prefilter_rejections",
                "evaluation_dispositions", "rvol_unavailable_reasons",
                "setup_stage_totals", "stock_quality_filter_rejections",
            ):
                for label, count in (diag.get(key) or {}).items():
                    diagnostics[key][label] = diagnostics[key].get(label, 0) + count
            part_chop = diag.get("chop_resilience_diagnostics") or {}
            total_chop = diagnostics["chop_resilience_diagnostics"]
            for key in (
                "vwap_crossing_window_samples",
                "vwap_crossing_window_unavailable",
                "adx_three_bar_samples",
                "adx_falling_sequences",
                "adx_mixed_or_rising_sequences",
                "adx_falling_steps_total",
            ):
                total_chop[key] += int(part_chop.get(key, 0) or 0)
            for crossing_count, count in (
                part_chop.get("vwap_crossing_count_distribution") or {}
            ).items():
                distribution = total_chop["vwap_crossing_count_distribution"]
                distribution[crossing_count] = distribution.get(crossing_count, 0) + int(count or 0)
            for regime_name, regime_part in (part_chop.get("by_regime") or {}).items():
                regime_total = total_chop["by_regime"].setdefault(regime_name, {
                    "vwap_crossing_window_samples": 0,
                    "vwap_crossing_window_unavailable": 0,
                    "vwap_crossing_count_distribution": {},
                    "adx_three_bar_samples": 0,
                    "adx_falling_sequences": 0,
                    "adx_mixed_or_rising_sequences": 0,
                    "adx_falling_steps_total": 0,
                })
                for key in (
                    "vwap_crossing_window_samples",
                    "vwap_crossing_window_unavailable",
                    "adx_three_bar_samples",
                    "adx_falling_sequences",
                    "adx_mixed_or_rising_sequences",
                    "adx_falling_steps_total",
                ):
                    regime_total[key] += int(regime_part.get(key, 0) or 0)
                for crossing_count, count in (
                    regime_part.get("vwap_crossing_count_distribution") or {}
                ).items():
                    distribution = regime_total["vwap_crossing_count_distribution"]
                    distribution[crossing_count] = distribution.get(crossing_count, 0) + int(count or 0)
            _merge_directional_setup_funnels(
                diagnostics["directional_setup_funnel"],
                diag.get("directional_setup_funnel") or {},
            )
            remaining_stage_samples = max(0, 500 - len(diagnostics["stage_rejection_samples"]))
            diagnostics["stage_rejection_samples"].extend(
                (diag.get("stage_rejection_samples") or [])[:remaining_stage_samples]
            )
            _merge_signal_flow_filter_counts(
                diagnostics["signal_flow_filter_counts"],
                diag.get("signal_flow_filter_counts") or {},
            )
            for gate, count in (diag.get("adx_gate_counts") or {}).items():
                diagnostics["adx_gate_counts"][gate] = (
                    diagnostics["adx_gate_counts"].get(gate, 0) + int(count or 0)
                )
            remaining_samples = max(
                0, 10 - len(diagnostics["independent_validation_failure_samples"])
            )
            diagnostics["independent_validation_failure_samples"].extend(
                (diag.get("independent_validation_failure_samples") or [])[:remaining_samples]
            )
            for failed_symbol, values in (diag.get("per_symbol_evaluation") or {}).items():
                target = diagnostics["per_symbol_evaluation"].setdefault(failed_symbol, {
                    "evaluation_bars_seen": 0, "accounted": 0, "setup_evaluations": 0,
                    "prefilter_rejections": {}, "rvol_unavailable_reasons": {},
                })
                for key in ("evaluation_bars_seen", "accounted", "setup_evaluations"):
                    target[key] += values.get(key, 0)
                for reason, count in (values.get("prefilter_rejections") or {}).items():
                    target["prefilter_rejections"][reason] = (
                        target["prefilter_rejections"].get(reason, 0) + count
                    )
                for reason, count in (values.get("rvol_unavailable_reasons") or {}).items():
                    target["rvol_unavailable_reasons"][reason] = (
                        target["rvol_unavailable_reasons"].get(reason, 0) + count
                    )
            diagnostics["historical_continuity_resets"] += diag.get("historical_continuity_resets", 0)
            diagnostics["bars_evaluated"] += diag.get("bars_evaluated", 0)
            diagnostics["symbols_skipped"].update(diag.get("symbols_skipped") or {})
            diagnostics["symbol_errors"].update(diag.get("symbol_errors") or {})

        if process_pool_fallback:
            diagnostics["process_pool_fallback"] = process_pool_fallback
        diagnostics["independent_validation_failure_samples"].sort(
            key=lambda item: (
                str(item.get("symbol") or ""),
                int(item.get("trigger_timestamp") or 0),
            )
        )
        signals = _apply_historical_candidate_ranking(combined_signals)
        diagnostics["signals"] = len(signals)
        diagnostics["candidate_funnel"] = {
            "bars_seen": diagnostics["evaluation_bars_seen"],
            "setup_evaluations": diagnostics["evaluation_setup_evaluations"],
            "signals_scoring_" + str(BASELINE_SCORE_THRESHOLD): sum(
                1 for row in signals
                if dec(row.get("score", 0)) >= Decimal(str(BASELINE_SCORE_THRESHOLD))
            ),
            "candidate_generation_score_floor": int(minimum_score),
            "signals_meeting_regime_specific_baseline_score_floor": sum(
                1 for row in signals
                if dec(row.get("score", 0)) >= Decimal(str(max(
                    BASELINE_SCORE_THRESHOLD,
                    int(row.get("minimum_score_required", BASELINE_SCORE_THRESHOLD)),
                )))
            ),
            "minimum_adx_15m": str(HISTORICAL_MINIMUM_ADX_15M),
            "setup_policy": {
                "minimum_adx_confirmation_bars": HISTORICAL_ADX_CONFIRMATION_BARS,
                "pullback_retracement_long_minimum": str(HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT),
                "pullback_retracement_short_minimum": str(HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT),
                "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
                "pullback_rejection_long_close_location_minimum": str(HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM),
                "pullback_rejection_long_lower_wick_body_minimum": str(HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM),
                "pullback_rejection_short_close_location_maximum": str(HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM),
                "pullback_rejection_short_upper_wick_body_minimum": str(HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM),
                "trigger_minimum_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
                "trigger_long_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
                "trigger_short_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
                "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
                "long_trigger_maximum_range_atr": str(HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR),
                "short_trigger_maximum_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR),
                "trigger_vwap_side_required": True,
                "trigger_vwap_slope_required": True,
                "trigger_vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
                "structural_stop_atr_buffer_multiple": str(HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE),
                "minimum_stop_distance_atr_multiple": str(HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE),
                "long_impulse_minimum_bullish_candles": HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES,
                "long_impulse_maximum_counter_body_ratio": str(HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO),
                "long_impulse_close_location_minimum": str(HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM),
                "long_structure_minimum_higher_transition_fraction": str(HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION),
                "short_impulse_minimum_bearish_candles": HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
                "short_impulse_maximum_counter_body_ratio": str(HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO),
                "short_impulse_close_location_maximum": str(HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM),
                "short_structure_minimum_lower_transition_fraction": str(HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION),
                "impulse_bar_counts": [3, 4, 5],
                "pullback_bar_counts": [1, 2, 3, 4],
                "baseline_score_threshold": BASELINE_SCORE_THRESHOLD,
                "strong_bullish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["STRONG_BULLISH"],
                "weak_regime_score_threshold": WEAK_REGIME_SCORE_THRESHOLD,
                "strong_bearish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["STRONG_BEARISH"],
                "weak_bearish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["WEAK_BEARISH"],
                "regime_score_thresholds": dict(HISTORICAL_REGIME_SCORE_THRESHOLDS),
                "score_policy_label": HISTORICAL_SCORE_POLICY_LABEL,
                "market_quality_stage2": {
                    "index_vwap_directional_alignment": True,
                    "index_ema20_vs_ema50_15m": "EMA20_ABOVE_EMA50_FOR_BULLISH_BELOW_FOR_BEARISH",
                    "index_adx14_5m_minimum": str(HISTORICAL_INDEX_MINIMUM_ADX_5M),
                    "index_atr_sma_lookback": HISTORICAL_INDEX_ATR_SMA_LOOKBACK,
                    "index_atr14_5m_floor": (
                        f"MAX({HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS}, "
                        f"{HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE}*SMA_ATR14_{HISTORICAL_INDEX_ATR_SMA_LOOKBACK})"
                    ),
                    "index_vwap_crosses_since": f"{HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES // 60:02d}:{HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES % 60:02d}",
                    "index_vwap_crosses_since_0945_maximum": HISTORICAL_INDEX_MAX_VWAP_CROSSES,
                },
                "stock_quality_stage3": {
                    "adx14_5m_minimum": str(HISTORICAL_STOCK_MINIMUM_ADX_5M),
                    "vwap_close_crosses_since": f"{HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES // 60:02d}:{HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES % 60:02d}",
                    "vwap_close_crosses_maximum": HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES,
                    "ema20_slope_lookback_completed_5m_bars": HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS,
                    "ema20_slope_must_be_strictly_directional": True,
                    "opening_range_window": "09:15-09:30",
                    "directional_orb_breakout_required": True,
                    "pullback_extreme_must_remain_on_correct_side_of_session_vwap": True,
                    "circuit_protection_status": HISTORICAL_CIRCUIT_PROTECTION_STATUS,
                    "circuit_protection_reason": HISTORICAL_CIRCUIT_PROTECTION_REASON,
                },
            },
            "baseline_score_policy": HISTORICAL_SCORE_POLICY_LABEL,
            "setup_status_counts": dict(diagnostics["setup_status_counts"]),
            "setup_failure_counts": dict(diagnostics["setup_failure_counts"]),
            "independent_validation_failures": dict(diagnostics["independent_validation_failures"]),
            "independent_validation_failure_samples": diagnostics["independent_validation_failure_samples"][:10],
            "stage_rejection_samples": diagnostics["stage_rejection_samples"][:500],
            "independent_indicator_failures": dict(diagnostics["independent_indicator_failures"]),
            "prefilter_rejections": dict(diagnostics["prefilter_rejections"]),
            "market_regime_block_reasons": dict(diagnostics["market_regime_block_reasons"]),
            "rvol_unavailable_reasons": dict(diagnostics["rvol_unavailable_reasons"]),
            "evaluation_dispositions": dict(diagnostics["evaluation_dispositions"]),
            "evaluation_bars_accounted": sum(diagnostics["evaluation_dispositions"].values()),
            "evaluation_bars_unaccounted": (
                diagnostics["evaluation_bars_seen"] - sum(diagnostics["evaluation_dispositions"].values())
            ),
            "per_symbol_evaluation": diagnostics["per_symbol_evaluation"],
            "setup_stage_totals": dict(diagnostics["setup_stage_totals"]),
            "chop_resilience_diagnostics": {
                **diagnostics["chop_resilience_diagnostics"],
                "vwap_crossing_count_distribution": dict(
                    diagnostics["chop_resilience_diagnostics"]["vwap_crossing_count_distribution"]
                ),
                "by_regime": {
                    regime_name: {
                        **regime_metrics,
                        "vwap_crossing_count_distribution": dict(
                            regime_metrics["vwap_crossing_count_distribution"]
                        ),
                    }
                    for regime_name, regime_metrics in (
                        diagnostics["chop_resilience_diagnostics"]["by_regime"]
                    ).items()
                },
                "interpretation": (
                    "The 12-bar VWAP-crossing distribution and stock 15m ADX trend are diagnostics only. "
                    "The separate NIFTY 15m ADX deterioration rule is an active Stage 2 market-quality filter. "
                    "Scores, stops, sizing, and exits are unchanged."
                ),
            },
            "directional_setup_funnel": diagnostics["directional_setup_funnel"],
            "six_stage_signal_funnel": _build_six_stage_signal_funnel(diagnostics, market_context_timeline),
            "signal_flow_filter_counts": diagnostics["signal_flow_filter_counts"],
            "adx_gate_counts": diagnostics["adx_gate_counts"],
        }
        if progress_callback:
            progress_callback({
                "stage": "POINT_IN_TIME_REPLAY",
                "symbol": None,
                "symbols_completed": total_symbols,
                "symbols_total": total_symbols,
                "bars_evaluated": diagnostics["bars_evaluated"],
                "detail": f"Point-in-time replay complete · {diagnostics['bars_evaluated']} evaluated bars",
            })
        return {
            "signals": signals,
            "diagnostics": diagnostics,
            "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
            "limitations": [
                "Historical bid/ask, L2 depth and executable liquidity are unavailable; spread is treated as unknown and receives neutral strategy scoring.",
                "Historical breadth is approximated from completed equity 5m closes versus prior daily closes; archived quote freshness, bid/ask and depth are unavailable. Intraday India VIX, the live pure regime calculation and two-distinct-15m-bar confirmation are reconstructed from completed candles.",
                "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL inputs are evaluated point-in-time. Simultaneous eligible signals use the live scanner 60/40 liquidity/ADR composite, RVOL and symbol tie-break ranking; the live scanner call does not configure a sector cap.",
                f"The historical baseline uses directional regime-specific score floors: {HISTORICAL_SCORE_POLICY_LABEL}, after two-bar regime confirmation.",
                "Directional alignment is enforced after the confirmed intraday regime is reconstructed: LONG candidates require STRONG_BULLISH or WEAK_BULLISH; SHORT candidates require STRONG_BEARISH or WEAK_BEARISH. The opposite direction is rejected before trigger scoring and independent decision validation.",
                "Stage 2 NIFTY market quality uses 5m ADX14 >= 20; ATR14 >= max(12 points, 0.85*SMA(ATR14,50)); directional 5m VWAP; no more than three VWAP crosses since 09:45; 15m EMA20/EMA50 alignment; close versus 15m EMA20; directional EMA20 slope; at least 5% DI dominance; and rejection after three consecutive declines in completed 15m NIFTY ADX. ER10 is not an entry filter.",
                "Stage 3 stock quality uses 5m RVOL20 >= 1.25, 5m ADX14 >= 22, a directional 09:15-09:30 opening-range breakout, no more than three close-side VWAP crossings since 09:30, EMA20 slope aligned over three completed 5m bars, and LONG/SHORT VWAP position and pullback-side alignment. Daily NATR14, ER10 and the rest-of-session stock choppiness latch are removed.",
                "Historical circuit-limit data is unavailable. Under approved Option B, circuit-distance protection is not evaluated, is never estimated, and is explicitly recorded as CIRCUIT_PROTECTION_NOT_EVALUATED; it is not used as an entry rejection.",
            ],
            "entry_authorized": False,
            "live_orders_enabled": False,
        }

    for symbol_index, (symbol, raw5) in enumerate(candles_by_symbol.items(), start=1):
        if progress_callback:
            progress_callback({"stage": "POINT_IN_TIME_REPLAY", "symbol": symbol,
                "symbols_completed": symbol_index - 1, "symbols_total": total_symbols,
                "bars_evaluated": diagnostics["bars_evaluated"],
                "detail": f"Preparing replay for {symbol} ({symbol_index}/{total_symbols})"})
        try:
            rows = sorted(raw5, key=lambda x: normalize_epoch_seconds(x["timestamp"]))
        except (KeyError, TypeError, ValueError, ArithmeticError):
            diagnostics["symbols_skipped"][symbol] = "INVALID_5M_CANDLE_SERIES"
            continue
        check = validate_candles(rows, interval_seconds=300)
        if not check["valid"]:
            diagnostics["symbols_skipped"][symbol] = "INVALID_5M_CANDLE_SERIES"
            continue
        try:
            daily = sorted(daily_by_symbol.get(symbol, []),
                           key=lambda x: normalize_epoch_seconds(x["timestamp"]))
        except (KeyError, TypeError, ValueError, ArithmeticError):
            diagnostics["symbols_skipped"][symbol] = "INSUFFICIENT_OR_INVALID_DAILY_HISTORY"
            continue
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
        symbol_evaluation_bars_total = sum(
            1 for row in rows
            if evaluation_dates is None or epoch_ist_date(row["timestamp"]).isoformat() in evaluation_dates
        )
        symbol_evaluation_bars_processed = 0
        symbol_eval = diagnostics["per_symbol_evaluation"].setdefault(symbol, {
            "evaluation_bars_seen": 0, "accounted": 0, "setup_evaluations": 0,
            "prefilter_rejections": {}, "rvol_unavailable_reasons": {},
        })
        # Prepare immutable daily/index context once per exchange session.
        # Keep the 5m prefix and complete 15m bars incrementally rather than
        # rebuilding/aggregating the entire history for every trigger bar.
        session_context = {}
        prefix = []
        indicator_state = HistoricalIndicatorState()
        prefix_stamps = []
        rvol_sessions_by_date = {}
        # Reference-session cumulative volume is immutable within a replay
        # session. Cache its validated same-time average once per symbol/session;
        # subsequent bars only need the current session's short prefix sum.
        rvol_reference_average_by_date = {}
        prefix15 = []
        session_rows = []
        active_session = None
        previous_timestamp = None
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
        for i, candle in enumerate(rows):
            trigger = candle
            stamp = normalize_epoch_seconds(candle["timestamp"])
            if previous_timestamp is not None and not is_next_historical_bar(
                previous_timestamp, stamp, holidays, special_sessions
            ):
                # Restart indicator state after a missing bar.
                prefix = []
                indicator_state = HistoricalIndicatorState()
                prefix_stamps = []
                prefix15 = []
                session_rows = []
                active_session = None
                diagnostics["historical_continuity_resets"] += 1
            previous_timestamp = stamp
            prefix.append(candle)
            indicator_state.push_5m(candle)
            prefix_stamps.append(stamp)
            session_date = epoch_ist_date(candle["timestamp"])
            diagnostics["bars_seen"] += 1
            is_evaluation_bar = (evaluation_dates is None or
                                 session_date.isoformat() in evaluation_dates)
            if is_evaluation_bar:
                diagnostics["evaluation_bars_seen"] += 1
                symbol_evaluation_bars_processed += 1
                if progress_callback and (
                    symbol_evaluation_bars_processed == 1
                    or symbol_evaluation_bars_processed % PROGRESS_BAR_REPORT_INTERVAL == 0
                    or symbol_evaluation_bars_processed == symbol_evaluation_bars_total
                ):
                    progress_callback({
                        "stage": "POINT_IN_TIME_REPLAY",
                        "symbol": symbol,
                        "symbol_evaluation_bars_processed": symbol_evaluation_bars_processed,
                        "symbol_evaluation_bars_total": symbol_evaluation_bars_total,
                        "evaluation_bars_processed": symbol_evaluation_bars_processed,
                        "evaluation_bars_total": symbol_evaluation_bars_total,
                        "symbols_completed": symbol_index - 1,
                        "symbols_total": total_symbols,
                        "detail": (
                            f"Replaying {symbol} ({symbol_index}/{total_symbols}) · "
                            f"{symbol_evaluation_bars_processed}/{symbol_evaluation_bars_total} evaluation candles"
                        ),
                    })
                symbol_eval["evaluation_bars_seen"] += 1
            if session_date != active_session:
                active_session = session_date
                session_rows = []
                session_context.setdefault(session_date, None)
            session_rows.append(candle)
            if len(prefix) >= FIVE_MINUTE_BARS_PER_15M:
                completed_15m = aggregate_15m(prefix[-FIVE_MINUTE_BARS_PER_15M:])
                if completed_15m:
                    prefix15.extend(completed_15m)
                    for completed in completed_15m:
                        indicator_state.push_15m(completed)
            # Earlier history is indicator/context warm-up only. It must not
            # generate candidate signals or inflate evaluation diagnostics.
            if not is_evaluation_bar:
                continue
            if len(prefix) <= INDICATOR_WARMUP_5M_BARS:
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
            # Record Stage 2 outcomes from the exact point-in-time evidence row.
            filter_counts = diagnostics["signal_flow_filter_counts"]
            raw_regime = str(market_state.get("raw_regime") or market_state.get("regime") or "").upper()
            base_regime = str(market_state.get("base_classifier_regime") or raw_regime).upper()
            quality_gate = str(market_state.get("market_regime_quality_gate") or "").upper()
            quality_failures = list(market_state.get("market_regime_quality_failures") or []) + list(market_state.get("classification_reasons") or [])
            for side in ("LONG", "SHORT"):
                _record_signal_flow_filter(filter_counts, 1, side, quality_gate == "PASS" if quality_gate in {"PASS", "BLOCKED"} else None)
                side_regime = base_regime in ({"STRONG_BULLISH", "WEAK_BULLISH"} if side == "LONG" else {"STRONG_BEARISH", "WEAK_BEARISH"})
                _record_signal_flow_filter(filter_counts, 2, side, bool(side_regime and market_state.get("confirmed") is True) if quality_gate == "PASS" else None)
                breadth_seen = market_state.get("session_breadth_observations") is not None
                breadth_failed = any("BREADTH" in str(reason) for reason in quality_failures)
                # Breadth and DI are directional market checks. The side opposite
                # the active base regime is NOT_APPLICABLE, not a rejection.
                if side_regime:
                    _record_signal_flow_filter(
                        filter_counts, 3, side,
                        (not breadth_failed) if breadth_seen else None,
                    )
                di_seen = market_state.get("directional_di_dominance_pct") is not None
                di_failed = any("DI_" in str(reason) for reason in quality_failures)
                if side_regime:
                    _record_signal_flow_filter(
                        filter_counts, 4, side,
                        (not di_failed) if di_seen else None,
                    )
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
            regime_score_threshold = historical_score_threshold_for_regime(
                market_state.get("regime")
            )
            minimum_score_required = max(
                int(minimum_score), int(regime_score_threshold)
            )
            context = session_context[session_date]
            if context is None:
                prior_daily = _daily_before(daily, session_date)
                daily_context = _daily_context(prior_daily, session_date, holidays=holidays,
                                               special_sessions=special_sessions)
                if daily_context is None:
                    session_context[session_date] = False
                    if str(market_state.get("regime") or "").upper() in {"STRONG_BULLISH", "WEAK_BULLISH"}:
                        _record_signal_flow_filter(diagnostics["signal_flow_filter_counts"], 5, "LONG", False)
                    reject_evaluation_bar("DAILY_CONTEXT_UNAVAILABLE")
                    continue
                index_asof = _daily_before(index_daily, session_date)
                if not _daily_context(index_asof, session_date, holidays=holidays,
                                      special_sessions=special_sessions):
                    session_context[session_date] = False
                    if str(market_state.get("regime") or "").upper() in {"STRONG_BULLISH", "WEAK_BULLISH"}:
                        _record_signal_flow_filter(diagnostics["signal_flow_filter_counts"], 5, "LONG", False)
                    reject_evaluation_bar("INDEX_DAILY_CONTEXT_UNAVAILABLE")
                    continue
                rs20 = historical_relative_strength_score(prior_daily, index_asof, RELATIVE_STRENGTH_LONG_LOOKBACK)
                rs5 = historical_relative_strength_score(prior_daily, index_asof, RELATIVE_STRENGTH_SHORT_LOOKBACK)
                if rs20 is None or rs5 is None:
                    session_context[session_date] = False
                    if str(market_state.get("regime") or "").upper() in {"STRONG_BULLISH", "WEAK_BULLISH"}:
                        _record_signal_flow_filter(diagnostics["signal_flow_filter_counts"], 5, "LONG", False)
                    reject_evaluation_bar("RELATIVE_STRENGTH_UNAVAILABLE")
                    continue
                adr_pct = sum(((dec(x["high"]) - dec(x["low"])) / dec(x["close"]) * 100
                               for x in prior_daily[-ADR_LOOKBACK_SESSIONS:]), Decimal(0)) / Decimal(ADR_LOOKBACK_SESSIONS)
                avg_turnover = sum((dec(x["close"]) * dec(x["volume"])
                                    for x in prior_daily[-TURNOVER_LOOKBACK_SESSIONS:]), Decimal(0)) / Decimal(TURNOVER_LOOKBACK_SESSIONS)
                prior_close = dec(prior_daily[-1]["close"])
                # Opening-gap context remains part of historical candidate ranking.
                day_open = dec(session_rows[0]["open"])
                gap_pct = abs(day_open - prior_close) / prior_close * 100 if prior_close > 0 else Decimal(100)
                context = {
                    "relative_strength": (rs20 + rs5) / Decimal(2),
                    "adr_pct": adr_pct, "average_turnover": avg_turnover,
                    "gap_pct": gap_pct,
                    "prior_daily": list(prior_daily),
                }
                session_context[session_date] = context
            if context is False:
                if str(market_state.get("regime") or "").upper() in {"STRONG_BULLISH", "WEAK_BULLISH"}:
                    _record_signal_flow_filter(diagnostics["signal_flow_filter_counts"], 5, "LONG", False)
                reject_evaluation_bar("DAILY_SESSION_CONTEXT_REJECTED")
                continue
            if len(prefix15) < MINIMUM_15M_CONTEXT_BARS:
                reject_evaluation_bar("15M_CONTEXT_WARMUP")
                continue
            # Price, turnover, ADR and opening gap remain point-in-time context.
            # The live scanner does not apply these four historical-only hard gates;
            # candidate ranking is reconstructed separately.
            if session_date not in rvol_sessions_by_date:
                rvol_sessions_by_date[session_date] = _expected_regular_rvol_sessions(
                    session_date, holidays, special_sessions, count=TIME_OF_DAY_RVOL_SESSIONS
                )
            rvol_reference_sessions = rvol_sessions_by_date[session_date]
            cached_reference_average = rvol_reference_average_by_date.get(session_date)
            if cached_reference_average is None:
                first_reference = datetime.fromisoformat(rvol_reference_sessions[0]).replace(tzinfo=IST)
                rvol_start = bisect_left(prefix_stamps, int(first_reference.timestamp()))
                rvol_prefix = prefix[rvol_start:]
                rvol_result = time_of_day_relative_volume_diagnostic(
                    rvol_prefix, lookback=TIME_OF_DAY_RVOL_SESSIONS, expected_sessions=rvol_reference_sessions,
                    special_sessions=special_sessions, holidays=holidays
                )
                tod_rvol = rvol_result.get("value")
                if tod_rvol is not None:
                    reference_average_raw = (
                        (rvol_result.get("diagnostics") or {}).get("reference_volume_average")
                    )
                    try:
                        cached_reference_average = Decimal(str(reference_average_raw))
                        if cached_reference_average.is_finite() and cached_reference_average > 0:
                            rvol_reference_average_by_date[session_date] = cached_reference_average
                        else:
                            cached_reference_average = None
                    except (TypeError, ValueError, ArithmeticError):
                        cached_reference_average = None
                    if cached_reference_average is None:
                        tod_rvol = None
            else:
                # The generic diagnostic validates and sorts the full 20-session
                # history. That history cannot change during this replay session,
                # so reuse its validated average and recompute only today's
                # cumulative volume from the at-most-one-session prefix.
                from services.exchange_calendar import nse_session_schedule
                current_stamp = normalize_epoch_seconds(candle["timestamp"])
                schedule = nse_session_schedule(session_date, holidays, special_sessions)
                rvol_reason = None
                current_volume = Decimal(0)
                try:
                    if schedule is None:
                        rvol_reason = "CURRENT_DATE_IS_NOT_A_VERIFIED_NSE_SESSION"
                    else:
                        open_stamp = int(datetime.combine(
                            session_date, schedule["open_time"], tzinfo=IST
                        ).timestamp())
                        expected_bars = (current_stamp - open_stamp) // FIVE_MINUTE_INTERVAL_SECONDS + 1
                        session_stamps = [
                            normalize_epoch_seconds(row["timestamp"]) for row in session_rows
                        ]
                        if current_stamp < open_stamp or (
                            current_stamp - open_stamp
                        ) % FIVE_MINUTE_INTERVAL_SECONDS:
                            rvol_reason = "LATEST_CANDLE_NOT_ON_5M_SESSION_GRID"
                        elif not session_stamps or session_stamps[0] != open_stamp:
                            rvol_reason = "MISSING_SESSION_OPENING_BAR"
                        elif len(session_stamps) != expected_bars:
                            rvol_reason = (
                                "INCOMPLETE_SESSION_PREFIX" if len(session_stamps) < expected_bars
                                else "CURRENT_SESSION_CONTAINS_BARS_AFTER_POINT_IN_TIME_CUTOFF"
                            )
                        elif any(
                            stamp != open_stamp + index * FIVE_MINUTE_INTERVAL_SECONDS
                            for index, stamp in enumerate(session_stamps)
                        ):
                            rvol_reason = "GAP_IN_SESSION_PREFIX"
                        else:
                            for row in session_rows:
                                raw_volume = row["volume"]
                                if isinstance(raw_volume, bool):
                                    rvol_reason = "INVALID_SESSION_VOLUME"
                                    break
                                volume = Decimal(str(raw_volume))
                                if (not volume.is_finite() or volume < 0
                                        or volume != volume.to_integral_value()):
                                    rvol_reason = "INVALID_SESSION_VOLUME"
                                    break
                                current_volume += volume
                            if rvol_reason is None and current_volume <= 0:
                                rvol_reason = "NON_POSITIVE_CUMULATIVE_VOLUME"
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    rvol_reason = "INVALID_TIMESTAMP_OR_VOLUME"
                tod_rvol = (
                    current_volume / cached_reference_average
                    if rvol_reason is None else None
                )
                rvol_result = {
                    "value": tod_rvol,
                    "diagnostics": {"reason": (
                        "CURRENT_SESSION_" + rvol_reason if rvol_reason else None
                    )},
                }
            for side in ("LONG", "SHORT"):
                _record_signal_flow_filter(diagnostics["signal_flow_filter_counts"], 9, side, tod_rvol is not None and tod_rvol > 0)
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
            result = evaluate_setup(
                symbol, prefix, prefix15, tick_size=tick,
                relative_strength=context["relative_strength"], liquidity=liquidity,
                spread_pct=str(spread) if spread is not None else None, minimum_score=minimum_score,
                session_candles=session_rows, time_of_day_rvol=tod_rvol,
                historical_indicators=indicator_state.snapshot(),
                market_regime=market_state.get("regime"),
            )
            if is_evaluation_bar:
                stage_diagnostics = result.get("setup_diagnostics") or {}
                filter_counts = diagnostics["signal_flow_filter_counts"]
                indicator_values = stage_diagnostics.get("indicator_values") or {}
                required_indicators = ("ema20_5m", "atr14_5m", "vwap_5m", "relative_volume20_5m", "adx14_15m")
                input_ready = all(indicator_values.get(key) is not None for key in required_indicators)
                _record_signal_flow_filter(filter_counts, 6, "LONG", input_ready)
                _record_signal_flow_filter(filter_counts, 6, "SHORT", input_ready)
                # ADX gates are downstream of complete indicator readiness.
                # Do not count them when an earlier required indicator is absent.
                if input_ready:
                    adx_value_for_filter = indicator_values.get("adx14_15m")
                    adx_pass = adx_value_for_filter is not None and dec(adx_value_for_filter) >= HISTORICAL_MINIMUM_ADX_15M
                    _record_signal_flow_filter(filter_counts, 7, "LONG", adx_pass)
                    _record_signal_flow_filter(filter_counts, 7, "SHORT", adx_pass)
                    # Persistence is evaluated only for candidates that passed
                    # the latest 15m ADX minimum, matching evaluate_setup().
                    if adx_pass:
                        previous_adx_for_filter = indicator_values.get("adx14_15m_previous")
                        persistence_pass = previous_adx_for_filter is not None and dec(previous_adx_for_filter) >= HISTORICAL_MINIMUM_ADX_15M
                        _record_signal_flow_filter(filter_counts, 8, "LONG", persistence_pass)
                        _record_signal_flow_filter(filter_counts, 8, "SHORT", persistence_pass)
                failed_stage = str(stage_diagnostics.get("failed_stage") or "")
                # Same-session integrity is reached only after complete indicator
                # readiness, latest ADX minimum, ADX persistence, and time-of-day
                # RVOL have passed in evaluate_setup(). Never infer a pass merely
                # from the presence of a latest-candle timestamp.
                adx_gate_reached = input_ready and adx_pass
                persistence_gate_reached = (
                    adx_gate_reached
                    and previous_adx_for_filter is not None
                    and dec(previous_adx_for_filter) >= HISTORICAL_MINIMUM_ADX_15M
                ) if adx_gate_reached else False
                if persistence_gate_reached:
                    if failed_stage in {"SAME_SESSION_CANDLES", "SAME_SESSION_SETUP"}:
                        _record_signal_flow_filter(filter_counts, 10, "LONG", False)
                        _record_signal_flow_filter(filter_counts, 10, "SHORT", False)
                    elif stage_diagnostics.get("stock_quality_filter") is not None:
                        _record_signal_flow_filter(filter_counts, 10, "LONG", True)
                        _record_signal_flow_filter(filter_counts, 10, "SHORT", True)
                regime_for_filter = str(stage_diagnostics.get("market_regime") or "").upper()
                stock_quality_evidence = stage_diagnostics.get("stock_quality_filter") or {}
                stock_failures = set(stock_quality_evidence.get("failures") or [])
                stock_filter_failures = {
                    11: ("STOCK_RVOL20_UNAVAILABLE", "STOCK_RVOL20_BELOW_1_25"),
                    12: ("STOCK_5M_ADX14_UNAVAILABLE", "STOCK_5M_ADX14_BELOW_22"),
                    13: ("STOCK_0915_0930_ORB_HISTORY_UNAVAILABLE", "STOCK_CLOSE_NOT_ABOVE_0915_0930_ORB_HIGH", "STOCK_CLOSE_NOT_BELOW_0915_0930_ORB_LOW"),
                    14: ("STOCK_5M_VWAP_CLOSE_CROSSES_EXCEED_3", "STOCK_SESSION_VWAP_UNAVAILABLE"),
                    15: ("STOCK_5M_EMA20_SLOPE_UNAVAILABLE", "STOCK_5M_EMA20_SLOPE_FLAT_OR_OPPOSING"),
                }
                aligned_side = "LONG" if regime_for_filter in {"STRONG_BULLISH", "WEAK_BULLISH"} else "SHORT" if regime_for_filter in {"STRONG_BEARISH", "WEAK_BEARISH"} else None
                if stock_quality_evidence and aligned_side:
                    for filter_number, failure_codes in stock_filter_failures.items():
                        if (
                            filter_number == 14
                            and stock_quality_evidence.get("vwap_close_cross_status") != "AVAILABLE"
                            and "STOCK_SESSION_VWAP_UNAVAILABLE" not in stock_failures
                        ):
                            continue
                        _record_signal_flow_filter(filter_counts, filter_number, aligned_side, not any(code in stock_failures for code in failure_codes))
                # Regime direction is reached only after the stock Stage 3 gates pass.
                if stock_quality_evidence and not stock_failures:
                    for side in ("LONG", "SHORT"):
                        side_allowed = regime_for_filter in ({"STRONG_BULLISH", "WEAK_BULLISH"} if side == "LONG" else {"STRONG_BEARISH", "WEAK_BEARISH"})
                        _record_signal_flow_filter(filter_counts, 16, side, side_allowed)
                for filter_reason in (
                    (stage_diagnostics.get("stock_quality_filter") or {}).get("failures") or []
                ):
                    diagnostics["stock_quality_filter_rejections"][filter_reason] = (
                        diagnostics["stock_quality_filter_rejections"].get(filter_reason, 0) + 1
                    )
                chop_diagnostics = diagnostics["chop_resilience_diagnostics"]
                regime_name = str(stage_diagnostics.get("market_regime") or "UNKNOWN").upper()
                regime_chop = chop_diagnostics["by_regime"].setdefault(regime_name, {
                    "vwap_crossing_window_samples": 0,
                    "vwap_crossing_window_unavailable": 0,
                    "vwap_crossing_count_distribution": {},
                    "adx_three_bar_samples": 0,
                    "adx_falling_sequences": 0,
                    "adx_mixed_or_rising_sequences": 0,
                    "adx_falling_steps_total": 0,
                })
                vwap_crossing = stage_diagnostics.get("vwap_crossing_diagnostic") or {}
                if vwap_crossing.get("status") == "AVAILABLE":
                    chop_diagnostics["vwap_crossing_window_samples"] += 1
                    crossing_count = str(int(vwap_crossing.get("crossings") or 0))
                    distribution = chop_diagnostics["vwap_crossing_count_distribution"]
                    distribution[crossing_count] = distribution.get(crossing_count, 0) + 1
                    regime_chop["vwap_crossing_window_samples"] += 1
                    regime_distribution = regime_chop["vwap_crossing_count_distribution"]
                    regime_distribution[crossing_count] = regime_distribution.get(crossing_count, 0) + 1
                elif vwap_crossing:
                    chop_diagnostics["vwap_crossing_window_unavailable"] += 1
                    regime_chop["vwap_crossing_window_unavailable"] += 1
                adx_trend = (
                    stage_diagnostics.get("adx_trend_diagnostic")
                    or (stage_diagnostics.get("indicator_values") or {}).get("adx14_15m_trend")
                    or {}
                )
                if adx_trend.get("status") == "AVAILABLE":
                    chop_diagnostics["adx_three_bar_samples"] += 1
                    chop_diagnostics["adx_falling_steps_total"] += int(
                        adx_trend.get("falling_steps") or 0
                    )
                    regime_chop["adx_three_bar_samples"] += 1
                    regime_chop["adx_falling_steps_total"] += int(
                        adx_trend.get("falling_steps") or 0
                    )
                    if adx_trend.get("consecutive_falling") is True:
                        chop_diagnostics["adx_falling_sequences"] += 1
                        regime_chop["adx_falling_sequences"] += 1
                    else:
                        chop_diagnostics["adx_mixed_or_rising_sequences"] += 1
                        regime_chop["adx_mixed_or_rising_sequences"] += 1
                _accumulate_directional_setup_funnel(
                    diagnostics["directional_setup_funnel"], stage_diagnostics,
                    minimum_score,
                )
                # Preserve bounded, symbol-linked evidence for failed setup
                # windows and candidate checks. Only source-recorded values
                # are copied; no threshold or measured value is reconstructed.
                if len(diagnostics["stage_rejection_samples"]) < 500:
                    stock_evidence = stage_diagnostics.get("stock_quality_filter") or {}
                    stock_failures = list(stock_evidence.get("failures") or [])
                    if stock_failures:
                        market_regime = str(market_state.get("regime") or "").upper()
                        stock_side = (
                            "LONG" if market_regime in {"STRONG_BULLISH", "WEAK_BULLISH"}
                            else "SHORT" if market_regime in {"STRONG_BEARISH", "WEAK_BEARISH"}
                            else "—"
                        )
                        diagnostics["stage_rejection_samples"].append({
                            "symbol": str(symbol), "side": stock_side,
                            "timestamp": normalize_epoch_seconds(trigger["timestamp"]),
                            "stage": "STOCK_QUALITY",
                            "reason": ",".join(str(reason) for reason in stock_failures),
                            "evidence": stock_evidence,
                        })
                if len(diagnostics["stage_rejection_samples"]) < 500:
                    for window in (stage_diagnostics.get("window_records") or []):
                        window_reason = window.get("rejection_reason")
                        if window_reason and len(diagnostics["stage_rejection_samples"]) < 500:
                            quality = (
                                window.get("long_impulse_quality")
                                or window.get("short_impulse_quality")
                            )
                            diagnostics["stage_rejection_samples"].append({
                                "symbol": str(window.get("symbol") or symbol),
                                "side": str(window.get("impulse_direction") or "—"),
                                "timestamp": window.get("trigger_candle_timestamp"),
                                "stage": str(window.get("rejection_stage") or "SETUP_WINDOW"),
                                "reason": str(window_reason),
                                "evidence": quality if isinstance(quality, dict) else {},
                            })
                        for attempt in (window.get("attempts") or []):
                            reason = attempt.get("rejection_reason")
                            if not reason or len(diagnostics["stage_rejection_samples"]) >= 500:
                                continue
                            trigger = attempt.get("trigger_evaluation") or {}
                            evidence = {
                                key: attempt.get(key) for key in (
                                    "retracement", "pullback_retracement_minimum",
                                    "pullback_retracement_maximum", "pullback_rejection",
                                    "stock_pullback_above_vwap", "stock_pullback_below_vwap",
                                    "trigger_candle_direction_match", "score", "minimum_score",
                                    "structural_stop_failure_reason",
                                ) if attempt.get(key) is not None
                            }
                            if trigger:
                                evidence["trigger_checks"] = trigger.get("checks") or {}
                                evidence["trigger_failed_checks"] = trigger.get("failed_checks") or []
                            diagnostics["stage_rejection_samples"].append({
                                "symbol": str(window.get("symbol") or symbol),
                                "side": str(attempt.get("side") or "—"),
                                "timestamp": window.get("trigger_candle_timestamp"),
                                "stage": str(attempt.get("rejection_stage") or "SETUP"),
                                "reason": str(reason),
                                "evidence": evidence,
                            })
                adx_value = (stage_diagnostics.get("indicator_values") or {}).get("adx14_15m")
                if adx_value is not None:
                    if dec(adx_value) >= HISTORICAL_MINIMUM_ADX_15M:
                        diagnostics["adx_gate_counts"]["passes"] += 1
                    else:
                        diagnostics["adx_gate_counts"]["failures"] += 1
                for stage in ("windows_tested", "directional_impulses", "pullbacks_in_range",
                              "directional_trigger_bars", "regime_alignment_rejections",
                              "valid_triggers", "score_passes",
                              "long_impulse_quality_passes", "long_impulse_quality_rejections",
                              "short_impulse_quality_passes", "short_impulse_quality_rejections",
                              "long_trigger_range_passes", "long_trigger_range_rejections",
                              "short_trigger_range_passes", "short_trigger_range_rejections",
                              "vwap_side_rejections", "vwap_slope_rejections",
                              "long_pullback_rejection_passes",
                              "long_pullback_rejection_rejections",
                              "short_pullback_rejection_passes",
                              "short_pullback_rejection_rejections"):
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
            # Generate candidates at the baseline floor; each candidate's
            # directional regime-specific floor is enforced independently below.
            decision_validation_score = minimum_score
            # Independently verify the historical entry decision.
            independent_decision_validation = validate_historical_setup_decision(
                result, prefix, minimum_score=decision_validation_score,
                tick_size=tick, candles_15m=prefix15,
                relative_strength=context.get("relative_strength"),
                time_of_day_rvol=tod_rvol,
                spread_pct=spread,
                stock_daily=prior_daily, index_daily=index_asof,
                rvol_candles=rvol_prefix, expected_rvol_sessions=rvol_reference_sessions,
                holidays=holidays, special_sessions=special_sessions,
            )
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
                        
                        "entry_reference": str(result.get("entry_reference")),
                        "stop_loss": str(result.get("stop_loss")),
                        })
                continue
            if signal_side in diagnostics["directional_setup_funnel"]:
                side_counts = diagnostics["directional_setup_funnel"][signal_side]
                side_counts["decision_validation_passes"] += 1
                if dec(result.get("score") or 0) >= Decimal(str(minimum_score_required)):
                    side_counts["validated_signals"] += 1
                else:
                    side_counts["validated_signal_rejections"] += 1
            signal_ts = normalize_epoch_seconds(trigger["timestamp"])
            setup_diagnostics = result.get("setup_diagnostics") or {}
            entry_parameter_snapshot = {
                "signal": {
                    "candidate_id": result.get("candidate_id"),
                    "window_id": result.get("window_id"),
                    "timestamp": signal_ts,
                    "side": result.get("side"),
                    "entry_reference": result.get("entry_reference"),
                    "stop_loss": result.get("stop_loss"),
                    "score": result.get("score"),
                    "one_r": result.get("one_r"),
                    "tick_size": result.get("tick_size"),
                    "trigger_bar_volume": result.get("trigger_bar_volume"),
                },
                "indicators": dict(result.get("indicators") or {}),
                "module_scores": dict(result.get("module_scores") or {}),
                "setup_window": dict(result.get("setup_window") or {}),
                "context_scores": dict(result.get("context_scores") or {}),
                "risk_checks": dict(result.get("risk_checks") or {}),
                "setup_window_evidence": [
                    {
                        key: value for key, value in window.items()
                        if key not in {"impulse_candles", "pullback_candles"}
                    }
                    for window in setup_diagnostics.get("window_records", [])
                    if isinstance(window, dict)
                ],
                "setup_diagnostics": {
                    key: value for key, value in setup_diagnostics.items()
                    if key != "window_records"
                },
                "point_in_time_context": {
                    "relative_strength": str(context.get("relative_strength"))
                    if context.get("relative_strength") is not None else None,
                    "average_turnover": str(context.get("average_turnover"))
                    if context.get("average_turnover") is not None else None,
                    "adr_pct": str(context.get("adr_pct"))
                    if context.get("adr_pct") is not None else None,
                    "gap_pct": str(context.get("gap_pct"))
                    if context.get("gap_pct") is not None else None,
                    "liquidity_score": str(liquidity),
                    "adr_score": str(adr_score),
                    "candidate_composite_score": str(candidate_composite_score),
                    "time_of_day_rvol": str(tod_rvol),
                    "market_regime": market_state.get("regime"),
                    "market_regime_evidence": dict(market_state),
                    "raw_market_regime": market_state.get("raw_regime"),
                    "regime_confirmations": market_state.get("confirmations"),
                    "required_regime_confirmations": market_state.get("required_confirmations"),
                    "breadth_pct": market_state.get("breadth_pct"),
                    "india_vix": market_state.get("india_vix"),
                    "minimum_score_required": minimum_score_required,
                    "historical_spread_pct": "UNAVAILABLE_HISTORICAL_QUOTE_SPREAD",
                    "historical_bid_ask": "UNAVAILABLE",
                    "historical_market_depth": "UNAVAILABLE",
                },
                "indicator_validation": independent_indicator_validation,
                "decision_validation": independent_decision_validation,
            }
            signals.append({
                "symbol": symbol, "status": "SIGNAL", "side": result["side"],
                "tick_size": str(tick),
                "atr14": (result.get("indicators") or {}).get("atr14"),
                "adx14": (result.get("indicators") or {}).get("adx15"),
                "timestamp": signal_ts, "entry": result["entry_reference"],
                "stop": result["stop_loss"],
                "score": result.get("score"), "regime_proxy": market_state["regime"],
                "market_regime": market_state["regime"],
                "regime_confirmations": market_state.get("confirmations"),
                "breadth_pct": market_state.get("breadth_pct"),
                "liquidity_score": str(liquidity),
                "adr_score": str(adr_score),
                "candidate_composite_score": str(candidate_composite_score),
                "tod_rvol": str(tod_rvol),
                "india_vix": market_state.get("india_vix"),
                "minimum_score_required": minimum_score_required,
                "market_regime_evidence": dict(market_state),
                "indicator_validation": independent_indicator_validation,
                "decision_validation": independent_decision_validation,
                "entry_parameter_snapshot": entry_parameter_snapshot,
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
        "signals_scoring_" + str(BASELINE_SCORE_THRESHOLD): sum(1 for row in signals if dec(row.get("score", 0)) >= Decimal(str(BASELINE_SCORE_THRESHOLD))),
        "candidate_generation_score_floor": int(minimum_score),
        "signals_meeting_regime_specific_baseline_score_floor": sum(
            1 for row in signals
            if dec(row.get("score", 0)) >= Decimal(str(max(
                BASELINE_SCORE_THRESHOLD,
                int(row.get("minimum_score_required", BASELINE_SCORE_THRESHOLD)),
            )))
        ),
        "minimum_adx_15m": str(HISTORICAL_MINIMUM_ADX_15M),
        "setup_policy": {
            "pullback_retracement_long_minimum": str(HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_short_minimum": str(HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
            "trigger_minimum_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
            "trigger_long_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
            "trigger_short_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
            "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
            "short_trigger_maximum_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR),
            "baseline_score_threshold": BASELINE_SCORE_THRESHOLD,
            "strong_bullish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["STRONG_BULLISH"],
            "weak_regime_score_threshold": WEAK_REGIME_SCORE_THRESHOLD,
            "strong_bearish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["STRONG_BEARISH"],
            "weak_bearish_score_threshold": HISTORICAL_REGIME_SCORE_THRESHOLDS["WEAK_BEARISH"],
            "regime_score_thresholds": dict(HISTORICAL_REGIME_SCORE_THRESHOLDS),
            "score_policy_label": HISTORICAL_SCORE_POLICY_LABEL,
        },
        "market_regime_block_reasons": dict(diagnostics["market_regime_block_reasons"]),
        "baseline_score_policy": HISTORICAL_SCORE_POLICY_LABEL,
        "setup_status_counts": dict(diagnostics["setup_status_counts"]),
        "setup_failure_counts": dict(diagnostics["setup_failure_counts"]),
        "independent_validation_failures": dict(diagnostics["independent_validation_failures"]),
        "independent_validation_failure_samples": diagnostics["independent_validation_failure_samples"][:10],
        "independent_indicator_failures": dict(diagnostics["independent_indicator_failures"]),
        "prefilter_rejections": dict(diagnostics["prefilter_rejections"]),
        "rvol_unavailable_reasons": dict(diagnostics["rvol_unavailable_reasons"]),
        "evaluation_dispositions": dict(diagnostics["evaluation_dispositions"]),
        "evaluation_bars_accounted": sum(diagnostics["evaluation_dispositions"].values()),
        "evaluation_bars_unaccounted": diagnostics["evaluation_bars_seen"] - sum(diagnostics["evaluation_dispositions"].values()),
        "per_symbol_evaluation": diagnostics["per_symbol_evaluation"],
        "setup_stage_totals": dict(diagnostics["setup_stage_totals"]),
        "directional_setup_funnel": diagnostics["directional_setup_funnel"],
        "signal_flow_filter_counts": diagnostics["signal_flow_filter_counts"],
        "adx_gate_counts": diagnostics["adx_gate_counts"],
    }
    return {"signals": signals, "diagnostics": diagnostics,
            "method": "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
            "limitations": [
                "Historical bid/ask, L2 depth and executable liquidity are unavailable; spread is treated as unknown and receives neutral strategy scoring.",
                "Historical breadth is approximated from completed equity 5m closes versus prior daily closes; archived quote freshness, bid/ask and depth are unavailable. Intraday India VIX, the live pure regime calculation and two-distinct-15m-bar confirmation are reconstructed from completed candles.",
                "Daily price, turnover, ADR, gap, relative-strength and time-of-day RVOL inputs are evaluated point-in-time. Simultaneous eligible signals use the live scanner 60/40 liquidity/ADR composite, RVOL and symbol tie-break ranking; the live scanner call does not configure a sector cap.",
                f"The historical baseline uses directional regime-specific score floors: {HISTORICAL_SCORE_POLICY_LABEL}, after two-bar regime confirmation.",
                "Stage 2 NIFTY market quality uses 5m ADX14 >= 20; ATR14 >= max(12 points, 0.85*SMA(ATR14,50)); directional 5m VWAP; no more than three VWAP crosses since 09:45; 15m EMA20/EMA50 alignment; close versus 15m EMA20; directional EMA20 slope; at least 5% DI dominance; and rejection after three consecutive declines in completed 15m NIFTY ADX. ER10 is not an entry filter.",
                "Stage 3 stock quality uses 5m RVOL20 >= 1.25, 5m ADX14 >= 22, a directional 09:15-09:30 opening-range breakout, no more than three close-side VWAP crossings since 09:30, EMA20 slope aligned over three completed 5m bars, and LONG/SHORT VWAP position and pullback-side alignment. Daily NATR14, ER10 and the rest-of-session stock choppiness latch are removed.",
                "Historical circuit-limit data is unavailable. Under approved Option B, circuit-distance protection is not evaluated, is never estimated, and is explicitly recorded as CIRCUIT_PROTECTION_NOT_EVALUATED; it is not used as an entry rejection.",
            ],
            "entry_authorized": False, "live_orders_enabled": False}


