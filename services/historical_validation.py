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
from zoneinfo import ZoneInfo

from services.strategy_engine import (
    aggregate_15m, confirmed_intraday_structure, dec,
)
from services.historical_strategy_engine import evaluate_setup, historical_relative_strength_score
from services.historical_circuit_guard import evaluate_dynamic_band_distance, historical_circuit_guard_policy
from services.historical_candle_continuity import is_next_historical_bar
from services.historical_indicator_state import HistoricalIndicatorState
from services.market_context import (
    time_of_day_relative_volume_diagnostic,
    liquidity_score_from_average_turnover, adr_score_from_average_range_pct,
)
from services.scanner import composite_score
from services.scan_validation import validate_candles

from services.historical_scan_validation import validate_historical_setup_decision
from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.historical_replay_policy import (
    HISTORICAL_MINIMUM_ADX_15M,
    HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR,
    DAILY_REGIME_PROXY_CHANGE_PCT,
    HISTORICAL_WEAK_BULLISH_ALLOWED_DAILY_REGIMES,
    HISTORICAL_WEAK_BULLISH_DAILY_REGIME_GATE_POLICY,
    REQUIRED_PRIOR_DAILY_SESSIONS,
    ADR_LOOKBACK_SESSIONS, TURNOVER_LOOKBACK_SESSIONS, TIME_OF_DAY_RVOL_SESSIONS,
    INDICATOR_WARMUP_5M_BARS, SESSION_WARMUP_5M_BARS,
    MINIMUM_15M_CONTEXT_BARS, FIVE_MINUTE_BARS_PER_15M,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES, COVERAGE_GAP_SAMPLE_LIMIT,
    RELATIVE_STRENGTH_LONG_LOOKBACK,
    RELATIVE_STRENGTH_SHORT_LOOKBACK, PROGRESS_BAR_REPORT_INTERVAL,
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
                -dec(row.get("priority_score") or row.get("candidate_composite_score") or 0),
                -dec(row.get("rvol") or row.get("tod_rvol") or 0),
                str(row.get("symbol") or ""),
            ),
        )
        for rank, row in enumerate(rows, start=1):
            ranked.append({**row, "simultaneous_signal_rank": rank})
    return ranked


def _empty_directional_setup_funnel():
    fields = (
        "attempts", "impulse_windows", "pullback_passes",
        "trigger_direction_passes", "previous_bar_break_passes",
        "body_passes", "close_location_passes", "vwap_distance_passes",
        "short_trigger_range_passes", "short_trigger_range_rejections",
        "short_breakout_displacement_passes", "short_breakout_displacement_rejections",
        "short_relative_strength_passes", "short_relative_strength_rejections",
        "trigger_confirmation_passes", "score_passes",
        "stop_valid_passes",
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
    )
    stages = (
        "impulse_quality", "pullback_retracement", "short_pullback_rejection",
        "direction_confirmation", "regime_alignment", "trigger_confirmation",
        "short_breakout_displacement", "short_stock_relative_weakness",
        "composite_score", "structural_stop",
    )
    return {
        side: {
            **{field: 0 for field in fields},
            "stage_counts": {
                stage: {"incoming": 0, "passed": 0, "rejected": 0}
                for stage in stages
            },
            "rejection_reasons": {},
        }
        for side in ("LONG", "SHORT")
    }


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
            if field == "stage_counts":
                for stage, stage_counts in (source_counts.get(field) or {}).items():
                    target_stage = target_counts[field].setdefault(
                        stage, {"incoming": 0, "passed": 0, "rejected": 0}
                    )
                    for metric in ("incoming", "passed", "rejected"):
                        target_stage[metric] += int(stage_counts.get(metric, 0) or 0)
                continue
            if field == "rejection_reasons":
                for reason, count in (source_counts.get(field) or {}).items():
                    target_counts[field][reason] = target_counts[field].get(reason, 0) + int(count or 0)
                continue
            current = target_counts.get(field, 0)
            increment = source_counts.get(field, 0)
            if current is None:
                current = 0
            if increment is None:
                increment = 0
            if isinstance(current, bool) or not isinstance(current, int):
                raise TypeError(f"Invalid target directional setup counter {side}.{field}")
            if isinstance(increment, bool) or not isinstance(increment, int):
                raise TypeError(f"Invalid source directional setup counter {side}.{field}")
            target_counts[field] = current + increment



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
        "independent_validation_failure_samples": [],
        "independent_indicator_failures": {},
        "prefilter_rejections": {},
        "evaluation_dispositions": {},
        "rvol_unavailable_reasons": {},
        "per_symbol_evaluation": {},
        "setup_stage_totals": {},
        "directional_setup_funnel": _empty_directional_setup_funnel(),
        "adx_gate_counts": {"passes": 0, "failures": 0},
        "daily_regime_gate": {"weak_bullish_bars_checked": 0, "allowed_bullish_daily": 0, "allowed_sideways_daily": 0, "rejected_bearish_daily": 0, "rejected_unavailable": 0},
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


def _accumulate_directional_setup_funnel(funnel, setup_diagnostics, minimum_score_required):
    """Count window attempts and de-duplicated trigger opportunities separately.

    The replay calls this once per symbol/trigger bar. Multiple impulse/pullback
    windows can therefore contribute to attempt counters, but each direction
    contributes at most one directional impulse-side candidate for that bar.
    Structural-stop validity is counted independently of later setup stages.
    """
    unique = {}
    for window in (setup_diagnostics or {}).get("window_records") or []:
        for attempt in window.get("attempts") or []:
            side = str(attempt.get("side") or "").upper()
            if side not in funnel:
                continue
            counts = funnel[side]
            rejection_stage = str(attempt.get("rejection_stage") or "").upper()
            pullback_passed = attempt.get("pullback_in_25_60_band") is True
            direction_passed = attempt.get("trigger_candle_direction_match") is True
            stage_trigger = attempt.get("trigger_evaluation") or {}
            trigger_passed = stage_trigger.get("passed") is True
            try:
                score_value = Decimal(str(attempt.get("score")))
                score_minimum = Decimal(str(minimum_score_required))
                score_passed_for_stage = score_value >= score_minimum
            except Exception:
                score_passed_for_stage = False
            stage_reached = {
                "impulse_quality": True,
                "pullback_retracement": rejection_stage != "SHORT_IMPULSE_QUALITY",
                "short_pullback_rejection": (
                    side == "SHORT" and pullback_passed
                    and rejection_stage != "SHORT_IMPULSE_QUALITY"
                ),
                "direction_confirmation": (
                    pullback_passed
                    and (side != "SHORT" or rejection_stage != "SHORT_PULLBACK_REJECTION")
                ),
                "regime_alignment": direction_passed,
                "trigger_confirmation": bool(stage_trigger),
                "short_breakout_displacement": side == "SHORT" and bool(stage_trigger),
                "short_stock_relative_weakness": side == "SHORT" and isinstance(attempt.get("short_relative_strength_evaluation"), dict),
                "composite_score": trigger_passed and (
                    side != "SHORT"
                    or (attempt.get("short_relative_strength_evaluation") or {}).get("passed") is True
                ),
                "structural_stop": score_passed_for_stage,
            }
            stage_passed = {
                "impulse_quality": rejection_stage != "SHORT_IMPULSE_QUALITY",
                "pullback_retracement": pullback_passed,
                "short_pullback_rejection": rejection_stage != "SHORT_PULLBACK_REJECTION",
                "direction_confirmation": direction_passed,
                "regime_alignment": rejection_stage != "REGIME_ALIGNMENT",
                "trigger_confirmation": trigger_passed,
                "short_breakout_displacement": (stage_trigger.get("checks") or {}).get("short_breakout_displacement_at_least_minimum") is True,
                "short_stock_relative_weakness": (attempt.get("short_relative_strength_evaluation") or {}).get("passed") is True,
                "composite_score": score_passed_for_stage,
                "structural_stop": bool(attempt.get("risk_result")),
            }
            stage_rejection_labels = {
                "impulse_quality": "SHORT_IMPULSE_QUALITY",
                "pullback_retracement": "PULLBACK_RETRACEMENT",
                "short_pullback_rejection": "SHORT_PULLBACK_REJECTION",
                "direction_confirmation": "DIRECTION_CONFIRMATION",
                "regime_alignment": "REGIME_ALIGNMENT",
                "trigger_confirmation": "TRIGGER_CONFIRMATION",
                "short_breakout_displacement": "SHORT_BREAKOUT_DISPLACEMENT",
                "short_stock_relative_weakness": "SHORT_STOCK_RELATIVE_WEAKNESS",
                "composite_score": "SCORE",
                "structural_stop": "STRUCTURAL_STOP",
            }
            for stage, reached in stage_reached.items():
                if not reached:
                    continue
                stage_counts = counts["stage_counts"][stage]
                stage_counts["incoming"] += 1
                if stage_passed[stage]:
                    stage_counts["passed"] += 1
                    continue

                # Every reached stage must reconcile: a failed stage is a
                # rejection even when an earlier candidate-generation gate
                # allowed the attempt to continue. In particular, the engine's
                # score-70 discovery floor is lower than this funnel's
                # regime-specific baseline score threshold.
                stage_counts["rejected"] += 1
                if stage == "short_breakout_displacement":
                    reason = "SHORT_BREAKOUT_DISPLACEMENT_BELOW_0_10_ATR"
                elif stage == "short_stock_relative_weakness":
                    reason = "SHORT_STOCK_RELATIVE_WEAKNESS_BELOW_60"
                elif stage == "composite_score":
                    reason = "BELOW_REGIME_SCORE_THRESHOLD"
                elif rejection_stage == stage_rejection_labels[stage]:
                    reason = str(attempt.get("rejection_reason") or rejection_stage)
                else:
                    reason = "STAGE_CHECK_FAILED"
                reason_key = stage + ":" + reason
                counts["rejection_reasons"][reason_key] = (
                    counts["rejection_reasons"].get(reason_key, 0) + 1
                )
            counts["attempts"] += 1
            counts["impulse_windows"] += 1
            if attempt.get("pullback_in_25_60_band") is True:
                counts["pullback_passes"] += 1
            if attempt.get("trigger_candle_direction_match") is True:
                counts["trigger_direction_passes"] += 1
            trigger = attempt.get("trigger_evaluation") or {}
            checks = trigger.get("checks") or {}
            if side == "SHORT":
                if checks.get("short_trigger_range_within_limit") is True:
                    counts["short_trigger_range_passes"] += 1
                elif checks.get("short_trigger_range_within_limit") is False:
                    counts["short_trigger_range_rejections"] += 1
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
            if attempt.get("risk_result"):
                counts["stop_valid_passes"] += 1

            state = unique.setdefault(side, {
                "pullback": False, "direction": False, "break": False,
                "body": False, "close": False, "vwap": False,
                "trigger": False, "score": False, "stop_valid": False,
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
        return generate_point_in_time_signals(
            {symbol: candles}, {symbol: daily}, {symbol: tick_size},
            context["index_daily"],
            minimum_score=context["minimum_score"],
            progress_callback=None,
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
                                   index_daily, *, progress_callback=None,
                                   evaluation_session_dates=None,
                                   holidays=None, special_sessions=None, calendar_years=None,
                                   index_5m=None, market_context_timeline=None,
                                   sector_5m_by_symbol=None):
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
        {"index_5m": index_5m or [],
         "sector_5m": sector_5m_by_symbol or {}},
    ]
    observed_calendar_years = set()
    for collection in calendar_collections:
        for rows in (collection or {}).values():
            for row in rows or []:
                try:
                    observed_calendar_years.add(epoch_ist_date(row["timestamp"]).year)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    continue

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

    # Gold Master v2.0 replaces the former score-based historical setup policy.
    # The existing <=3-worker/central-portfolio architecture is preserved inside
    # the isolated v2.0 replay module; live scanner and shared strategy modules are
    # not involved in candidate generation.
    from services.historical_gold_master_v2 import generate_gold_master_v2_signals
    return generate_gold_master_v2_signals(
        candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, index_5m or [],
        sector_5m_by_symbol or {},
        evaluation_session_dates=evaluation_session_dates,
        holidays=holidays, special_sessions=special_sessions,
        progress_callback=progress_callback,
    )



def regime_breakdown(trades):
    grouped = defaultdict(list)
    for trade in trades:
        # Attribute performance to the intraday regime recorded at entry.
        # Keep the daily proxy as a separate diagnostic field on each trade.
        regime = trade.get("market_regime") or trade.get("regime_proxy") or "UNCLASSIFIED"
        grouped[str(regime)].append(trade)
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


