"""Quota-paced, research-only historical strategy validation worker."""
import json
from bisect import bisect_left
import os
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from calendar import monthrange
from decimal import Decimal
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from services.market_data import WATCHLIST, MarketDataUnavailable
from services.fyers_history import (
    fetch_history, history_diagnostics, read_replay_recovery_cache,
    persist_replay_recovery_cache,
)
from services.scanner import load_instrument_tick_sizes
from services.historical_validation import (
    generate_point_in_time_signals, regime_breakdown, parameter_sensitivity,
    compare_paper_to_backtest, filter_nse_session_candles,
)
from services.historical_gold_master_v2 import SECTOR_INDEX_SYMBOLS
from services.historical_replay_simulator import simulate_trades
from services.historical_trade_discriminator import analyze_single_best_discriminator
from services.scan_validation import validate_candles
from services.historical_replay_policy import (
    BASELINE_SCORE_THRESHOLD, SENSITIVITY_SCORE_THRESHOLDS,
    HISTORICAL_SCORE_POLICY_LABEL, historical_score_threshold_for_regime,
    DEFAULT_HISTORICAL_REPLAY_PERIOD, HISTORICAL_REPLAY_PERIOD_MONTHS,
    DAILY_HISTORY_WARMUP_CALENDAR_DAYS, INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
    FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
    FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS, REQUIRED_PRIOR_DAILY_SESSIONS,
    GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
    TIME_OF_DAY_RVOL_SESSIONS, MINIMUM_15M_CONTEXT_BARS,
    COVERAGE_GAP_SAMPLE_LIMIT, FIFTEEN_MINUTE_INTERVAL_SECONDS,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES,
    MINIMUM_OUTCOME_SAMPLE_TRADES, OUTCOME_BOOTSTRAP_SAMPLES,
    MINIMUM_WALK_FORWARD_TRADES, WALK_FORWARD_FOLDS,
    WALK_FORWARD_HOLDOUT_FRACTION, WALK_FORWARD_EMBARGO_TRADES,
    MINIMUM_SENSITIVITY_COMPARISON_TRADES,
    historical_simulation_kwargs, historical_policy_snapshot,
)
from services.strategy_diagnostics import run_strategy_diagnostics
from services.paper_broker import positions
from core.time_utils import candle_is_complete, epoch_ist_date, normalize_epoch_seconds
from services.exchange_calendar import (
    load_nse_holidays, refresh_nse_holiday_calendar,
    ensure_nse_calendar_years, nse_session_schedule,
)

IST = ZoneInfo("Asia/Kolkata")
_LOCK = threading.RLock()
_START_LOCK = threading.Lock()
_THREAD = None
_WINDOW_CHECK_LOCK = threading.Lock()
_LAST_WINDOW_CHECK_MONOTONIC = 0.0
_LAST_WINDOW_ALLOWED = True
_PERSISTED_REPORT_KEY = "historical_validation_latest_gold_master_v2"
_PERSISTED_RESTORE_ATTEMPTED = False
_STATE = {
    "status": "IDLE", "progress": 0, "stage": "NOT_STARTED",
    "started_at": None, "completed_at": None, "symbols_loaded": 0,
    "symbols_expected": len(WATCHLIST), "last_error": None,
    "result": None, "requested_period": DEFAULT_HISTORICAL_REPLAY_PERIOD,
    "requested_months": [],
    "entry_authorized": False, "live_orders_enabled": False,
}


def snapshot():
    global _PERSISTED_RESTORE_ATTEMPTED
    with _LOCK:
        current = dict(_STATE)
        should_restore = (
            not _PERSISTED_RESTORE_ATTEMPTED
            and current.get("status") in {"IDLE", "NOT_STARTED"}
            and current.get("result") is None
        )
        if should_restore:
            _PERSISTED_RESTORE_ATTEMPTED = True
    if should_restore:
        try:
            from core.database import connect
            with connect() as db:
                row = db.execute(
                    "SELECT value FROM app_state WHERE key=?", (_PERSISTED_REPORT_KEY,)
                ).fetchone()
            if row and row["value"]:
                saved = json.loads(row["value"])
                if isinstance(saved, dict) and isinstance(saved.get("result"), dict):
                    with _LOCK:
                        if _STATE.get("status") in {"IDLE", "NOT_STARTED"} and _STATE.get("result") is None:
                            _STATE.update({
                                "status": saved.get("status", "COMPLETE"),
                                "progress": 100,
                                "stage": saved.get("status", "COMPLETE"),
                                "started_at": saved.get("started_at"),
                                "completed_at": saved.get("completed_at"),
                                "queued_at": None,
                                "symbols_loaded": saved.get("symbols_loaded", 0),
                                "symbols_expected": saved.get("symbols_expected", len(WATCHLIST)),
                                "last_error": None,
                                "result": saved["result"],
                                "requested_period": saved.get("requested_period", DEFAULT_HISTORICAL_REPLAY_PERIOD),
                                "requested_months": saved.get("requested_months", []),
                                "entry_authorized": False,
                                "live_orders_enabled": False,
                                "detail": "Restored the latest durable historical replay report.",
                            })
                        current = dict(_STATE)
        except Exception:
            # A persistence read failure must not prevent the status endpoint
            # from serving the current process state.
            pass
    return current


def worker_thread():
    return _THREAD


def _update(**values):
    with _LOCK:
        _STATE.update(values)
        _STATE["heartbeat_at"] = datetime.now(timezone.utc).isoformat()


def _dashboard_trade_rows(
    trades, candles_by_symbol=None, *, holidays=None, special_sessions=None
):
    """Return closed trades with bounded source candles and verified session context."""
    fields = (
        "symbol", "side", "signal_timestamp", "entry_timestamp", "entry", "entry_reference", "entry_reference_price", "entry_execution_slippage_cost",
        "exit_timestamp", "exit_bar_start_timestamp", "exit_bar_end_timestamp",
        "exit", "exit_reference_price", "exit_execution_slippage_cost", "execution_slippage_cost",
        "qty", "initial_stop", "stop", "gross_pnl", "costs",
        "charge_breakdown", "net_pnl", "realised_r", "estimated_stop_risk",
        "cost_inclusive_r", "cost_inclusive_r_status", "accounting_reconciliation",
        "market_regime", "regime_proxy", "daily_regime_proxy", "indicator_validation_status", "decision_validation_status",
        "entry_decision_evidence", "entry_parameter_snapshot",
        "simultaneous_signal_rank", "candidate_composite_score", "tod_rvol",
        "minimum_score_required", "breadth_pct", "india_vix",
        "risk_per_trade_pct_applied", "risk_budget", "risk_equity_basis", "risk_budget_utilization_pct",
        "risk_limited_quantity", "margin_limited_quantity", "participation_limited_quantity",
        "final_quantity", "quantity_limiting_constraint", "stop_distance_rupees",
        "stop_distance_pct", "trigger_bar_volume", "participation_cap_pct",
        "daily_loss_limit_pct_applied", "mis_leverage_factor", "cash_utilization_cap_pct",
        "margin_budget", "margin_reserved", "committed_margin_before_entry",
        "total_margin_reserved_after_entry", "margin_utilization_pct",
        "existing_active_stop_risk", "aggregate_active_stop_risk_after_entry",
        "aggregate_active_stop_risk_cap", "modeled_adverse_stop_fill",
        "exit_reason", "stop_history", "peak_r", "mfe_r", "mae_r", "one_r",
    )
    result = []
    candle_map = candles_by_symbol or {}
    # Normalize and sort each symbol's chart source once. The previous implementation
    # repeated timestamp parsing, sorting and linear scans for every closed trade.
    chart_source_by_symbol = {}
    for symbol, source_rows in candle_map.items():
        normalized = []
        invalid_count = 0
        for candle in source_rows or []:
            if not isinstance(candle, dict):
                invalid_count += 1
                continue
            try:
                stamp = normalize_epoch_seconds(candle.get("timestamp"))
            except (TypeError, ValueError, OverflowError):
                invalid_count += 1
                continue
            normalized.append((stamp, candle))
        normalized.sort(key=lambda item: item[0])
        chart_source_by_symbol[symbol] = (
            [item[0] for item in normalized], normalized, invalid_count
        )
    for trade in trades or []:
        if (not isinstance(trade, dict) or trade.get("exit_timestamp") is None
                or trade.get("exit") is None):
            continue
        row = {key: trade.get(key) for key in fields}
        # Gold Master v2.0 has no participation or cash-utilisation quantity cap.
        # Do not expose the simulator's compatibility placeholders as applied limits.
        row["participation_limited_quantity"] = None
        row["participation_cap_pct"] = None
        row["cash_utilization_cap_pct"] = None
        row["daily_loss_limit_pct_applied"] = None
        row["chart_candles"] = []
        row["chart_candles_status"] = "UNAVAILABLE"
        row["chart_candles_error"] = None
        row["chart_post_exit_context"] = None
        try:
            entry_ts = normalize_epoch_seconds(trade.get("entry_timestamp"))
            exit_ts = normalize_epoch_seconds(trade.get("exit_timestamp"))
            stamps, normalized, invalid_candle_timestamps = chart_source_by_symbol.get(
                trade.get("symbol"), ([], [], 0)
            )
            if not normalized:
                raise ValueError("NO_VALID_SOURCE_CANDLES_FOR_SYMBOL")
            entry_index = bisect_left(stamps, entry_ts)
            # Trade exit timestamps are completed-bar ends; chart timestamps are bar starts.
            exit_index = bisect_left(
                stamps, exit_ts - FIVE_MINUTE_INTERVAL_SECONDS
            )
            if entry_index >= len(normalized):
                entry_index = None
            if exit_index >= len(normalized):
                exit_index = None
            if entry_index is None:
                raise ValueError("ENTRY_TIMESTAMP_OUTSIDE_SOURCE_CANDLE_RANGE")
            if exit_index is None:
                raise ValueError("EXIT_TIMESTAMP_OUTSIDE_SOURCE_CANDLE_RANGE")
            if exit_index < entry_index:
                raise ValueError("EXIT_CANDLE_PRECEDES_ENTRY_CANDLE")
            chart_start = max(0, entry_index - 8)
            # Cap observations at the verified close of the exit session.
            # This distinguishes EOD-limited coverage from missing source data
            # and prevents any later-session candles from entering the chart.
            post_exit_window_end = exit_ts + 2 * 60 * 60
            exit_day = epoch_ist_date(exit_ts)
            session = nse_session_schedule(
                exit_day, holidays=holidays, special_sessions=special_sessions
            )
            session_close_ts = None
            if session:
                session_close_ts = int(datetime.combine(
                    exit_day, session["close_time"], tzinfo=IST
                ).timestamp())
            effective_observation_end = (
                min(post_exit_window_end, session_close_ts)
                if session_close_ts is not None else post_exit_window_end
            )
            eod_before_window_end = (
                session_close_ts is not None
                and session_close_ts < post_exit_window_end
            )
            expected_post_exit_candles = max(
                0, (effective_observation_end - exit_ts) // FIVE_MINUTE_INTERVAL_SECONDS
            )
            row["chart_post_exit_context"] = {
                "session_date": exit_day.isoformat(),
                "session_close_timestamp": session_close_ts,
                "window_end_timestamp": post_exit_window_end,
                "effective_observation_end_timestamp": effective_observation_end,
                "eod_before_window_end": eod_before_window_end,
                "expected_post_exit_candles": expected_post_exit_candles,
                "session_kind": session.get("kind") if session else None,
            }
            post_exit_end = bisect_left(stamps, effective_observation_end)
            chart_end = min(len(normalized), max(exit_index + 1, post_exit_end))
            row["chart_candles"] = [
                {
                    **{key: candle.get(key) for key in ("open", "high", "low", "close", "volume")},
                    "timestamp": stamp,
                }
                for stamp, candle in normalized[chart_start:chart_end]
            ]
            row["chart_candles_status"] = "READY"
            if invalid_candle_timestamps:
                row["chart_candles_error"] = (
                    f"Skipped {invalid_candle_timestamps} source row(s) with invalid timestamps."
                )
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            row["chart_candles"] = []
            row["chart_candles_status"] = "UNAVAILABLE"
            row["chart_candles_error"] = f"{type(exc).__name__}: {str(exc)[:240]}"
        result.append(row)
    return result

def _aggregate_trades_by_symbol(
    trades, symbols, *, history_failures=None, replay_diagnostics=None
):
    """Summarise closed replay outcomes and replay eligibility per stock symbol."""
    grouped = {};
    history_failures = history_failures or {}
    daily_failures = history_failures.get("daily") or {}
    intraday_failures = history_failures.get("intraday_5m") or {}
    replay_diagnostics = replay_diagnostics or {}
    replay_skipped = replay_diagnostics.get("symbols_skipped") or {}
    replayed_symbols = set((replay_diagnostics.get("per_symbol_evaluation") or {}).keys())
    for trade in trades or []:
        if isinstance(trade, dict) and trade.get("symbol"):
            grouped.setdefault(str(trade["symbol"]), []).append(trade)

    def decimal_value(value):
        try:
            parsed = Decimal(str(value))
            return parsed if parsed.is_finite() else None
        except (TypeError, ValueError, ArithmeticError):
            return None

    result = []
    all_symbols = sorted({str(symbol) for symbol in symbols or []} | set(grouped))
    for symbol in all_symbols:
        rows = grouped.get(symbol, [])
        history_reasons = [
            f"DAILY: {daily_failures[symbol]}" for _ in [0] if symbol in daily_failures
        ] + [
            f"5M: {intraday_failures[symbol]}" for _ in [0] if symbol in intraday_failures
        ]
        if symbol in replayed_symbols:
            if history_reasons:
                replay_status = "REPLAYED_WITH_HISTORY_WARNINGS"
                replay_reason = " | ".join(history_reasons)[:300]
            else:
                replay_status = "REPLAYED_WITH_TRADES" if rows else "REPLAYED_NO_CLOSED_TRADES"
                replay_reason = None
        elif history_reasons:
            replay_status = "HISTORY_EXCLUDED"
            replay_reason = " | ".join(history_reasons)[:300]
        elif symbol in replay_skipped:
            replay_status = "REPLAY_SKIPPED"
            replay_reason = str(replay_skipped[symbol])[:300]
        else:
            replay_status = "NOT_EVALUATED"
            replay_reason = "No per-symbol replay evaluation record was produced."
        net_values = [decimal_value(row.get("net_pnl")) for row in rows]
        gross_values = [decimal_value(row.get("gross_pnl")) for row in rows]
        cost_values = [decimal_value(row.get("costs")) for row in rows]
        r_values = [decimal_value(row.get("realised_r")) for row in rows]
        valid_net = [value for value in net_values if value is not None]
        valid_gross = [value for value in gross_values if value is not None]
        valid_costs = [value for value in cost_values if value is not None]
        valid_r = [value for value in r_values if value is not None]
        wins = sum(value > 0 for value in valid_net)
        losses = sum(value < 0 for value in valid_net)
        breakeven = sum(value == 0 for value in valid_net)
        gross_profit = sum((value for value in valid_net if value > 0), Decimal(0))
        gross_loss = -sum((value for value in valid_net if value < 0), Decimal(0))
        result.append({
            "symbol": symbol,
            "status": replay_status,
            "status_reason": replay_reason,
            "closed_trades": len(rows),
            "wins": wins,
            "losses": losses,
            "breakeven_trades": breakeven,
            "net_pnl_coverage": len(valid_net),
            "win_rate_pct": str(Decimal(wins) / Decimal(len(valid_net)) * 100) if valid_net else None,
            "gross_pnl": str(sum(valid_gross, Decimal(0))) if valid_gross else None,
            "estimated_costs": str(sum(valid_costs, Decimal(0))) if valid_costs else None,
            "net_pnl": str(sum(valid_net, Decimal(0))) if valid_net else None,
            "average_net_pnl": str(sum(valid_net, Decimal(0)) / Decimal(len(valid_net))) if valid_net else None,
            "average_realised_r": str(sum(valid_r, Decimal(0)) / Decimal(len(valid_r))) if valid_r else None,
            "realised_r_coverage": len(valid_r),
            "profit_factor": str(gross_profit / gross_loss) if gross_loss > 0 else ("Infinity" if gross_profit > 0 else None),
        })
    return result


def _publish_partial_result(section, **values):
    """Atomically publish completed research sections without completing the run."""
    with _LOCK:
        partial = dict(_STATE.get("result") or {})
        partial.update(values)
        sections = list(partial.get("available_sections") or [])
        if section not in sections:
            sections.append(section)
        partial["available_sections"] = sections
        partial["is_partial"] = True
        partial["updated_at"] = datetime.now(timezone.utc).isoformat()
        _STATE["result"] = partial
        _STATE["heartbeat_at"] = datetime.now(timezone.utc).isoformat()



def _expected_nse_sessions(end_date, holidays, count, special_sessions=None):
    from services.exchange_calendar import previous_nse_session
    result = []
    cursor = end_date
    for _ in range(count):
        cursor = previous_nse_session(cursor, holidays, special_sessions)
        result.append(cursor)
    return list(reversed(result))


def _completed_nse_daily_rows(rows, *, as_of_date, holidays, special_sessions=None):
    from services.exchange_calendar import nse_session_schedule
    accepted = []
    for row in rows or []:
        day = datetime.fromtimestamp(
            int(row["timestamp"]), timezone.utc
        ).astimezone(IST).date()
        if day < as_of_date and nse_session_schedule(day, holidays, special_sessions):
            accepted.append(row)
    return accepted


def _daily_history_is_ready(rows, *, as_of_date, holidays, special_sessions=None,
                            minimum_sessions=REQUIRED_PRIOR_DAILY_SESSIONS):
    ordered = sorted(rows or [], key=lambda row: int(row["timestamp"]))
    if len(ordered) < minimum_sessions:
        return False
    expected = _expected_nse_sessions(as_of_date, holidays, minimum_sessions, special_sessions)
    actual = [datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date()
              for row in ordered[-minimum_sessions:]]
    return actual == expected


def _valid_candle_prefix(rows, validation):
    """Retain only the verified observations before the first invalid row."""
    if validation.get("valid"):
        return rows
    errors = validation.get("errors") or []
    return rows[:max(0, int(errors[0]["index"]))] if errors else []


def _five_minute_coverage(rows, *, start_date, end_date, holidays, now,
                          special_sessions=None, session_dates=None):
    """Validate observed completed 5m bars against exact NSE session timestamps.

    Duplicate and unexpected in-window timestamps are integrity failures, not
    harmless extras: a set-only coverage count would otherwise hide duplicates
    and allow ambiguous rows into prefix calculations.
    """
    allowed_session_dates = set(session_dates) if session_dates is not None else None
    observed_by_day = {}
    duplicate_timestamps = set()
    invalid_rows = 0
    for row in rows or []:
        try:
            stamp = int(row["timestamp"])
            local = datetime.fromtimestamp(stamp, IST)
            # This helper is called separately for evaluation and warm-up
            # windows over the same combined candle history. Only attribute
            # duplicates to the date range currently being measured.
            if (start_date <= local.date() <= end_date
                    and (allowed_session_dates is None or local.date() in allowed_session_dates)):
                day_rows = observed_by_day.setdefault(local.date(), set())
                if stamp in day_rows:
                    duplicate_timestamps.add(stamp)
                day_rows.add(stamp)
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            invalid_rows += 1

    from services.exchange_calendar import nse_session_schedule
    now_ist = now.astimezone(IST)
    sessions = []
    gap_samples = []
    expected_stamps = set()
    expected_total = actual_total = missing_total = 0
    day = start_date
    while day <= end_date:
        schedule = nse_session_schedule(day, holidays, special_sessions)
        if schedule and (allowed_session_dates is None or day in allowed_session_dates):
            session_open = datetime.combine(day, schedule["open_time"], tzinfo=IST)
            session_close = datetime.combine(day, schedule["close_time"], tzinfo=IST)
            session_stamps = []
            candle_open = session_open
            while candle_open + timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES) <= session_close:
                if candle_open + timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES) <= now_ist:
                    stamp = int(candle_open.timestamp())
                    session_stamps.append(stamp)
                    expected_stamps.add(stamp)
                candle_open += timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES)
            if session_stamps:
                observed = observed_by_day.get(day, set())
                missing = [stamp for stamp in session_stamps if stamp not in observed]
                expected_count = len(session_stamps)
                actual_count = sum(stamp in observed for stamp in session_stamps)
                expected_total += expected_count
                actual_total += actual_count
                missing_total += len(missing)
                sessions.append({
                    "session_date": day.isoformat(),
                    "expected_candles": expected_count,
                    "observed_candles": actual_count,
                    "missing_candles": len(missing),
                    "status": "COMPLETE" if not missing else "GAPS_DETECTED",
                })
                for stamp in missing:
                    if len(gap_samples) >= COVERAGE_GAP_SAMPLE_LIMIT:
                        break
                    gap_samples.append({
                        "session_date": day.isoformat(),
                        "timestamp": stamp,
                        "timestamp_ist": datetime.fromtimestamp(stamp, IST).isoformat(),
                    })
        day += timedelta(days=1)

    unexpected_timestamps = {
        stamp for day_rows in observed_by_day.values() for stamp in day_rows
        if start_date <= datetime.fromtimestamp(stamp, IST).date() <= end_date
        and stamp not in expected_stamps
    }
    duplicate_count = len(duplicate_timestamps)
    unexpected_count = len(unexpected_timestamps)
    if invalid_rows:
        status = "INVALID_ROWS"
    elif duplicate_count:
        status = "DUPLICATE_TIMESTAMPS"
    elif unexpected_count:
        status = "UNEXPECTED_TIMESTAMPS"
    elif expected_total == 0:
        status = "NO_EXPECTED_COMPLETED_BARS"
    elif missing_total:
        status = "GAPS_DETECTED"
    else:
        status = "COMPLETE"

    return {
        "status": status,
        "expected_candles": expected_total,
        "observed_candles": actual_total,
        "missing_candles": missing_total,
        "duplicate_timestamps": duplicate_count,
        "unexpected_timestamps": unexpected_count,
        "invalid_rows": invalid_rows,
        "duplicate_timestamp_samples": [
            {"timestamp": stamp, "timestamp_ist": datetime.fromtimestamp(stamp, IST).isoformat()}
            for stamp in sorted(duplicate_timestamps)[:COVERAGE_GAP_SAMPLE_LIMIT]
        ],
        "unexpected_timestamp_samples": [
            {"timestamp": stamp, "timestamp_ist": datetime.fromtimestamp(stamp, IST).isoformat()}
            for stamp in sorted(unexpected_timestamps)[:COVERAGE_GAP_SAMPLE_LIMIT]
        ],
        "coverage_pct": (str(Decimal(actual_total) * Decimal(100) / Decimal(expected_total))
                         if expected_total else None),
        "sessions_expected": len(sessions),
        "sessions_with_gaps": sum(item["missing_candles"] > 0 for item in sessions),
        "sessions": sessions,
        "gap_samples": gap_samples,
        "policy": "NO_SYNTHETIC_CANDLES_DUPLICATE_OR_UNEXPECTED_ROWS_REJECTED",
    }


def _normalize_selected_months(period, months, *, anchor_date):
    """Validate exact month counts and constrain choices to the latest 12 months."""
    period = str(period or DEFAULT_HISTORICAL_REPLAY_PERIOD).upper()
    required_count = {"1M": 1, "3M": 3}.get(period)
    if required_count is None:
        if months:
            raise ValueError("Month selection is available only for 1M and 3M replay.")
        return []
    values = [str(value).strip() for value in (months or [])]
    if not values:
        for offset in range(required_count):
            month_index = anchor_date.year * 12 + anchor_date.month - 1 - offset
            year, month_zero = divmod(month_index, 12)
            values.append(f"{year:04d}-{month_zero + 1:02d}")
    if len(values) != required_count:
        raise ValueError(f"{period} replay requires exactly {required_count} selected month(s).")
    if len(set(values)) != len(values):
        raise ValueError("Selected replay months must be unique.")
    parsed = []
    for value in values:
        try:
            parsed.append(datetime.strptime(value, "%Y-%m").date().replace(day=1))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid replay month {value!r}; expected YYYY-MM.") from exc
    anchor_index = anchor_date.year * 12 + anchor_date.month - 1
    oldest_index = anchor_index - 11
    for month_date in parsed:
        month_index = month_date.year * 12 + month_date.month - 1
        if month_index < oldest_index or month_index > anchor_index:
            raise ValueError("Selected months must be within the latest 12 calendar months.")
    return sorted(item.strftime("%Y-%m") for item in parsed)


def _period_start_date(end_date, period):
    """Return the calendar-month start for a supported replay period."""
    months = HISTORICAL_REPLAY_PERIOD_MONTHS.get(str(period).upper())
    if months is None:
        raise ValueError("UNSUPPORTED_HISTORICAL_REPLAY_PERIOD")
    month_index = end_date.year * 12 + (end_date.month - 1) - months
    year, zero_based_month = divmod(month_index, 12)
    month = zero_based_month + 1
    return end_date.replace(
        year=year, month=month,
        day=min(end_date.day, monthrange(year, month)[1]),
    )


def _nse_session_dates(start_date, end_date, holidays, special_sessions=None):
    """List every scheduled NSE session in the requested replay window."""
    from services.exchange_calendar import nse_session_schedule
    sessions = []
    day = start_date
    while day <= end_date:
        if nse_session_schedule(day, holidays, special_sessions):
            sessions.append(day)
        day += timedelta(days=1)
    return sessions


def _last_completed_session_end_date(as_of_date, now, holidays, special_sessions=None):
    """Return the latest NSE session whose scheduled close has passed."""
    from services.exchange_calendar import nse_session_schedule, previous_nse_session
    schedule = nse_session_schedule(as_of_date, holidays, special_sessions)
    if schedule is None:
        return previous_nse_session(as_of_date, holidays or set(), special_sessions or {})
    now_ist = now.astimezone(IST)
    if (now_ist.date() == as_of_date
            and now_ist.time().replace(tzinfo=None) < schedule["close_time"]):
        return previous_nse_session(as_of_date, holidays or set(), special_sessions or {})
    return as_of_date


def _running_code_provenance():
    """Capture the code revision used by this process without changing the repo."""
    try:
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, check=True,
            capture_output=True, text=True, timeout=2,
        ).stdout.strip()
        tracked_status = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"], cwd=root, check=True,
            capture_output=True, text=True, timeout=2,
        ).stdout
        untracked_status = subprocess.run(
            ["git", "ls-files", "--others", "--exclude-standard"], cwd=root, check=True,
            capture_output=True, text=True, timeout=2,
        ).stdout
        working_tree_status = (
            "TRACKED_AND_UNTRACKED_CHANGES" if tracked_status.strip() and untracked_status.strip()
            else "TRACKED_CHANGES" if tracked_status.strip()
            else "UNTRACKED_FILES" if untracked_status.strip()
            else "CLEAN"
        )
        return {
            "commit": revision or "UNAVAILABLE",
            "working_tree_status": working_tree_status,
            "source": "LOCAL_GIT",
        }
    except (OSError, subprocess.SubprocessError):
        return {
            "commit": os.environ.get("TRADINGPARTNER_GIT_COMMIT") or "UNAVAILABLE",
            "working_tree_status": "UNKNOWN",
            "source": "ENVIRONMENT_OR_UNAVAILABLE",
        }


def _daily_coverage(rows, *, start_date, end_date, holidays, as_of_date,
                    special_sessions=None, session_dates=None):
    """Require one daily candle for every expected NSE session in a replay range."""
    from services.exchange_calendar import nse_session_schedule
    allowed_session_dates = set(session_dates) if session_dates is not None else None
    observed = {}
    duplicate_days = set()
    invalid_rows = 0
    for row in rows or []:
        try:
            stamp = int(row["timestamp"])
            day = datetime.fromtimestamp(stamp, timezone.utc).astimezone(IST).date()
            if (day < start_date or day > end_date or day >= as_of_date
                    or (allowed_session_dates is not None and day not in allowed_session_dates)):
                continue
            if day in observed:
                duplicate_days.add(day)
            observed[day] = stamp
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            invalid_rows += 1
    expected = []
    day = start_date
    while day <= end_date and day < as_of_date:
        if (nse_session_schedule(day, holidays, special_sessions)
                and (allowed_session_dates is None or day in allowed_session_dates)):
            expected.append(day)
        day += timedelta(days=1)
    expected_set = set(expected)
    observed_set = set(observed)
    missing = sorted(expected_set - observed_set)
    unexpected = sorted(observed_set - expected_set)
    complete = not missing and not unexpected and not duplicate_days and not invalid_rows
    return {
        "status": "COMPLETE" if complete else "PARTIAL",
        "expected_sessions": len(expected),
        "observed_sessions": len(observed_set),
        "missing_sessions": len(missing),
        "duplicate_sessions": len(duplicate_days),
        "unexpected_sessions": len(unexpected),
        "invalid_rows": invalid_rows,
        "missing_date_samples": [item.isoformat() for item in missing[:COVERAGE_GAP_SAMPLE_LIMIT]],
        "policy": "EXACT_NSE_SESSION_DAILY_COVERAGE_NO_SYNTHETIC_ROWS",
    }


def _fetch_history_range(symbol, resolution, *, start_date, end_date,
                         max_request_calendar_days, now, holidays, special_sessions=None):
    """Load replay history with bounded retries and targeted, validated 5m recovery."""
    rows = []
    chunk_diagnostics = []
    chunk_errors = []
    cursor_end = end_date
    local_today = now.astimezone(IST).date()
    max_attempts = 2

    def retryable_history_error(exc):
        message = str(exc).lower()
        cooldown = re.search(
            r"(?:cooldown remains active for|for another)\s+(\d+)\s+seconds",
            message,
        )
        if cooldown or "provider cooldown remains active" in message or "request deferred" in message:
            # The REST adapter's replay wait budget is 65 seconds. Longer
            # local cooldowns cannot dispatch on an immediate retry.
            return False
        if any(token in message for token in (
            "requests/day", "requests per day", "per-day limit",
            "daily api quota", "daily quota", "daily limit",
            "limit for the day", "per day", "for today", "rest of today",
            "blocked for the rest of the day",
            "max requests reached for the day",
        )):
            return False
        if re.search(r"\b(?:500|502|503|504)\b", message):
            return True
        return any(token in message for token in (
            "timed out", "timeout", "429", "-360", "rate limit",
            "too many requests", "no valid historical candles",
            "connection reset", "connection aborted", "connection refused",
            "remote end closed", "temporarily unavailable",
            "temporarily exhausted", "local request budget is occupied",
            "provider cooldown remains active", "rest worker capacity",
            "service unavailable", "bad gateway", "gateway timeout",
        ))

    def fetch_with_bounded_retry(**kwargs):
        """Apply identical bounded transient retry semantics to every replay request."""
        attempt_errors = []
        for attempt in range(1, max_attempts + 1):
            try:
                return fetch_history(**kwargs), attempt_errors, None
            except MarketDataUnavailable as exc:
                retryable = retryable_history_error(exc)
                attempt_errors.append({
                    "attempt": attempt,
                    "error": str(exc)[:240],
                    "error_type": type(exc).__name__,
                    "retryable": retryable,
                    "retry_scheduled": bool(
                        attempt < max_attempts and retryable
                    ),
                })
                if attempt < max_attempts and retryable:
                    continue
                return None, attempt_errors, exc
        return None, attempt_errors, MarketDataUnavailable(
            "HISTORY_REQUEST_RETRY_LOOP_EXHAUSTED"
        )

    def fetch_with_coverage_retry(*, validator, **kwargs):
        """Retry incomplete responses and validate the merged observations."""
        errors = []
        attempts = []
        last_error = None
        rows_by_timestamp = {}
        values_by_timestamp = {}
        conflicting_timestamps = set()
        unkeyed_rows = []
        successful_responses = 0

        def merged_observations():
            rows = list(rows_by_timestamp.values()) + list(unkeyed_rows)
            def sort_timestamp(item):
                try:
                    return int(item["timestamp"])
                except (KeyError, TypeError, ValueError, OverflowError):
                    return 0
            return sorted(rows, key=sort_timestamp)

        for attempt in range(1, max_attempts + 1):
            result, request_errors, error = fetch_with_bounded_retry(**kwargs)
            errors.extend(request_errors)
            if result is None:
                last_error = error
                attempts.append({
                    "attempt": attempt, "status": "REQUEST_FAILED",
                    "request_attempts": len(request_errors),
                    "merged_candles": len(rows_by_timestamp) + len(unkeyed_rows),
                    "conflicting_timestamps": len(conflicting_timestamps),
                })
                break

            successful_responses += 1
            for row in result:
                try:
                    stamp = int(row["timestamp"])
                    values = numeric_ohlcv(row)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    # Keep malformed observations visible to downstream integrity
                    # checks instead of silently dropping them during retry merging.
                    unkeyed_rows.append(row)
                    continue
                if stamp in conflicting_timestamps:
                    continue
                previous = values_by_timestamp.get(stamp)
                if previous is None:
                    rows_by_timestamp[stamp] = dict(row)
                    values_by_timestamp[stamp] = values
                elif previous != values:
                    rows_by_timestamp.pop(stamp, None)
                    values_by_timestamp.pop(stamp, None)
                    conflicting_timestamps.add(stamp)

            accumulated = merged_observations()
            rejection = {}
            try:
                complete = bool(validator(accumulated))
            except Exception as exc:
                complete = False
                rejection = {"status": "COVERAGE_CHECK_ERROR", "error_type": type(exc).__name__}
            attempts.append({
                "attempt": attempt,
                "status": "COMPLETE" if complete else "INCOMPLETE",
                "request_attempts": len(request_errors) + 1,
                "response_candles": len(result),
                "merged_candles": len(accumulated),
                "conflicting_timestamps": len(conflicting_timestamps),
                "rejection": rejection,
            })
            if complete:
                return accumulated, errors, None, attempts

        final_result = merged_observations() if successful_responses else None
        return final_result, errors, last_error, attempts

    def inspect_five_minute_rows(source_rows, range_start, range_end):
        """Apply completion, NSE-session filtering and coverage rules consistently."""
        completed_rows = []
        for item in source_rows or []:
            try:
                if candle_is_complete(
                    item["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now
                ):
                    completed_rows.append(item)
            except (KeyError, TypeError, ValueError, OverflowError):
                # Preserve malformed rows for the integrity filter to diagnose.
                completed_rows.append(item)
        filtered, filter_info = filter_nse_session_candles(
            {symbol: completed_rows}, holidays, special_sessions
        )
        invalid = (
            int((filter_info.get("invalid_by_symbol") or {}).get(symbol, 0) or 0)
            + int((filter_info.get("misaligned_by_symbol") or {}).get(symbol, 0) or 0)
        )
        coverage = _five_minute_coverage(
            filtered.get(symbol, []), start_date=range_start,
            end_date=range_end, holidays=holidays, now=now,
            special_sessions=special_sessions,
        )
        coverage["invalid_timestamps"] = invalid
        coverage["excluded_non_session_candles"] = int(
            (filter_info.get("excluded_by_symbol") or {}).get(symbol, 0) or 0
        ) - invalid
        if invalid:
            coverage["status"] = "INVALID_ROWS"
        return coverage, filter_info

    def make_five_minute_validator(range_start, range_end, rejection):
        def validate(cached):
            try:
                completed = [
                    item for item in cached
                    if candle_is_complete(
                        item["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now
                    )
                ]
                completed = [
                    item for item in completed
                    if range_start <= datetime.fromtimestamp(
                        int(item["timestamp"]), timezone.utc
                    ).astimezone(IST).date() <= range_end
                ]
                coverage, _ = inspect_five_minute_rows(
                    completed, range_start, range_end
                )
                rejection.clear()
                if coverage["status"] != "COMPLETE":
                    rejection.update({
                        "status": coverage["status"],
                        "missing_candles": coverage["missing_candles"],
                        "duplicate_timestamps": coverage.get("duplicate_timestamps", 0),
                        "unexpected_timestamps": coverage.get("unexpected_timestamps", 0),
                        "invalid_timestamps": coverage.get("invalid_timestamps", 0),
                        "gap_samples": coverage.get("gap_samples", [])[:3],
                        "gap_sessions": [
                            item["session_date"] for item in coverage.get("sessions", [])
                            if item.get("missing_candles", 0) > 0
                        ],
                    })
                    return False
                return True
            except Exception as exc:
                rejection.clear()
                rejection.update({
                    "status": "COVERAGE_CHECK_ERROR",
                    "error_type": type(exc).__name__,
                })
                return False
        return validate

    def rows_in_range(source_rows, range_start, range_end):
        accepted = []
        for item in source_rows or []:
            try:
                item_day = datetime.fromtimestamp(
                    int(item["timestamp"]), timezone.utc
                ).astimezone(IST).date()
                if not range_start <= item_day <= range_end:
                    continue
                if resolution == "D" and item_day >= local_today:
                    continue
                accepted.append(item)
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                accepted.append(item)
        return accepted

    def numeric_ohlcv(row):
        values = tuple(
            Decimal(str(row[field]))
            for field in ("open", "high", "low", "close", "volume")
        )
        if not all(value.is_finite() for value in values):
            raise ValueError("NON_FINITE_OHLCV_DURING_RECOVERY_MERGE")
        return values

    while cursor_end >= start_date:
        chunk_start = max(
            start_date,
            cursor_end - timedelta(days=max_request_calendar_days),
        )
        span_days = (cursor_end - chunk_start).days
        request_days = max(1, (span_days + 1) // 2)
        coverage_rejection = {}
        cache_validator = None

        if resolution == "D":
            def cache_validator(cached, _start=chunk_start, _end=cursor_end):
                try:
                    completed = _completed_nse_daily_rows(
                        cached, as_of_date=local_today, holidays=holidays,
                        special_sessions=special_sessions,
                    )
                    coverage_end = min(_end, local_today - timedelta(days=1))
                    if coverage_end < _start:
                        return True
                    return _daily_coverage(
                        completed, start_date=_start, end_date=coverage_end,
                        holidays=holidays, as_of_date=local_today,
                        special_sessions=special_sessions,
                    )["status"] == "COMPLETE"
                except Exception:
                    return False
        elif resolution == "5":
            cache_validator = make_five_minute_validator(
                chunk_start, cursor_end, coverage_rejection
            )

        # Recovered replay data is stored separately from scanner history.
        replay_cached = None
        replay_cache_diagnostic = {"status": "MISS"}
        if resolution == "5" and request_days * 2 == (cursor_end - chunk_start).days:
            replay_cached, replay_cache_diagnostic = read_replay_recovery_cache(
                symbol, request_days, cursor_end, cache_validator=cache_validator
            )

        # Use identical retry behavior for initial requests and recovery requests.
        initial_kwargs = {
            "symbol": symbol,
            "resolution": resolution,
            "days": request_days,
            "end_date": cursor_end,
            "use_cache": True,
            "single_flight": True,
            "cache_result": True,
            "return_incomplete_for_replay": resolution == "5",
            "budget_wait_seconds": 65,
            "cache_validator": cache_validator,
            "cancel_check": _check_research_window,
        }
        if replay_cached is not None:
            fetched, request_attempt_errors, final_request_error = replay_cached, [], None
        else:
            fetched, request_attempt_errors, final_request_error = fetch_with_bounded_retry(
                **initial_kwargs
            )

        initial_request_failed = fetched is None
        initial_request_failure = None
        if initial_request_failed:
            initial_request_failure = {
                "start_date": chunk_start.isoformat(),
                "end_date": cursor_end.isoformat(),
                "error": str(final_request_error)[:240],
                "request_failed": True,
                "failure_type": "HISTORY_REQUEST_OR_DATA_FAILURE",
                "attempt_errors": request_attempt_errors,
                **(
                    {"last_cache_candidate_validation": dict(coverage_rejection)}
                    if coverage_rejection else {}
                ),
            }
            if resolution != "5" or not retryable_history_error(final_request_error):
                chunk_errors.append(initial_request_failure)
                # Do not fan out into many smaller provider calls for permanent
                # failures such as exhausted daily quota or unsupported history.
                cursor_end = chunk_start - timedelta(days=1)
                continue
            # Keep a recoverable failed 5m chunk in the normal coverage/recovery path.
            # Empty initial observations make every eligible session explicit
            # as a gap; bounded session recovery can still recover it.
            fetched = []

        diagnostic = history_diagnostics(
            symbol, resolution, request_days, end_date=cursor_end
        )
        diagnostic["start_date"] = chunk_start.isoformat()
        diagnostic["end_date"] = cursor_end.isoformat()
        diagnostic["request_days_argument"] = request_days
        diagnostic["request_attempts"] = (
            0 if replay_cached is not None else
            (len(request_attempt_errors) if initial_request_failed else len(request_attempt_errors) + 1)
        )
        diagnostic["initial_request_failed"] = initial_request_failed
        if initial_request_failure is not None:
            diagnostic["initial_request_failure"] = initial_request_failure
        diagnostic["replay_recovery_cache"] = replay_cache_diagnostic
        if replay_cached is not None:
            diagnostic["source"] = "VALIDATED_REPLAY_RECOVERY_CACHE"
        if request_attempt_errors:
            diagnostic["retry_attempt_errors"] = request_attempt_errors

        chunk_rows = rows_in_range(fetched, chunk_start, cursor_end)

        if resolution == "5":
            initial_rejection = dict(coverage_rejection)
            initial_coverage, _ = inspect_five_minute_rows(
                chunk_rows, chunk_start, cursor_end
            )
            initial_incomplete = (
                initial_coverage["status"] != "COMPLETE"
                or bool(initial_rejection)
            )

            # Build recovery windows from both the validator's rejection and
            # the independently recomputed coverage. This prevents stale or
            # incomplete validator diagnostics from suppressing recovery.
            gap_days = {
                date.fromisoformat(value)
                for value in (initial_rejection.get("gap_sessions") or [])
            }
            gap_days.update(
                date.fromisoformat(item["session_date"])
                for item in initial_coverage.get("sessions", [])
                if item.get("missing_candles", 0) > 0
            )
            recovery_windows = {}
            for gap_day in gap_days:
                offset = (gap_day - chunk_start).days
                block_start = chunk_start + timedelta(days=(offset // 7) * 7)
                block_end = min(cursor_end, block_start + timedelta(days=6))
                recovery_windows[(block_start, block_end)] = True

            recovered_rows = []
            recovery_details = []
            for block_start, block_end in sorted(recovery_windows):
                _check_research_window()
                block_rejection = {}
                block_validator = make_five_minute_validator(
                    block_start, block_end, block_rejection
                )
                block_span_days = (block_end - block_start).days
                block_request_days = max(1, (block_span_days + 1) // 2)
                recovery_kwargs = {
                    "symbol": symbol,
                    "resolution": "5",
                    "days": block_request_days,
                    "end_date": block_end,
                    "use_cache": False,
                    "single_flight": False,
                    "cache_result": False,
                    "return_incomplete_for_replay": True,
                    "budget_wait_seconds": 65,
                    "cache_validator": block_validator,
                    "cancel_check": _check_research_window,
                }
                recovery_result, recovery_attempt_errors, recovery_error, coverage_attempts = (
                    fetch_with_coverage_retry(validator=block_validator, **recovery_kwargs)
                )
                split_recovery_details = []
                # Recompute gaps from the combined initial and block-recovery
                # observations. Deduplicate identical timestamps for coverage,
                # but quarantine conflicting OHLCV timestamps so they remain gaps.
                first_rows = (
                    rows_in_range(recovery_result, block_start, block_end)
                    if recovery_result is not None else []
                )
                coverage_rows_by_timestamp = {}
                coverage_values_by_timestamp = {}
                coverage_conflicts = set()
                for coverage_row in chunk_rows + first_rows:
                    try:
                        coverage_stamp = int(coverage_row["timestamp"])
                        coverage_values = numeric_ohlcv(coverage_row)
                    except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                        continue
                    if coverage_stamp in coverage_conflicts:
                        continue
                    previous_values = coverage_values_by_timestamp.get(coverage_stamp)
                    if previous_values is None:
                        coverage_rows_by_timestamp[coverage_stamp] = coverage_row
                        coverage_values_by_timestamp[coverage_stamp] = coverage_values
                    elif previous_values != coverage_values:
                        coverage_rows_by_timestamp.pop(coverage_stamp, None)
                        coverage_values_by_timestamp.pop(coverage_stamp, None)
                        coverage_conflicts.add(coverage_stamp)
                combined_coverage, _ = inspect_five_minute_rows(
                    list(coverage_rows_by_timestamp.values()), block_start, block_end
                )
                remaining_gap_days = sorted(
                    date.fromisoformat(item["session_date"])
                    for item in combined_coverage.get("sessions", [])
                    if item.get("missing_candles", 0) > 0
                )
                allow_split_recovery = not (
                    recovery_error is not None
                    and not retryable_history_error(recovery_error)
                )
                for gap_day in (remaining_gap_days if allow_split_recovery else []):
                        _check_research_window()
                        day_rejection = {}
                        day_validator = make_five_minute_validator(gap_day, gap_day, day_rejection)
                        day_kwargs = {
                            "symbol": symbol, "resolution": "5", "days": 1,
                            "end_date": gap_day, "use_cache": False,
                            "single_flight": False, "cache_result": False,
                            "return_incomplete_for_replay": True,
                            "budget_wait_seconds": 65,
                            "cache_validator": day_validator,
                            "cancel_check": _check_research_window,
                        }
                        day_result, day_errors, day_error, day_attempts = (
                            fetch_with_coverage_retry(validator=day_validator, **day_kwargs)
                        )
                        day_rows = rows_in_range(day_result, gap_day, gap_day) if day_result else []
                        recovered_rows.extend(day_rows)
                        day_coverage, _ = inspect_five_minute_rows(day_rows, gap_day, gap_day)
                        split_recovery_details.append({
                            "session_date": gap_day.isoformat(),
                            "status": (
                                "PARTIAL_REQUEST_FAILED" if day_result is not None and day_error is not None
                                else day_coverage["status"] if day_result else "REQUEST_FAILED"
                            ),
                            "missing_candles": day_coverage.get("missing_candles"),
                            "request_attempts": sum(
                                int(item.get("request_attempts", 0))
                                for item in day_attempts
                            ),
                            "request_errors": day_errors,
                            "coverage_attempts": day_attempts,
                            "error": str(day_error)[:200] if day_error else None,
                            "error_type": type(day_error).__name__ if day_error else None,
                            "request_failure_retryable": (
                                retryable_history_error(day_error) if day_error else None
                            ),
                            "coverage_rejection": dict(day_rejection),
                        })
                        if day_error is not None and not retryable_history_error(day_error):
                            allow_split_recovery = False
                            break
                if recovery_result is None:
                    recovery_details.append({
                        "start_date": block_start.isoformat(),
                        "end_date": block_end.isoformat(),
                        "request_days_argument": block_request_days,
                        "status": "REQUEST_FAILED",
                        "error": str(recovery_error)[:240],
                        "error_type": type(recovery_error).__name__,
                        "request_attempts": sum(
                            int(item.get("request_attempts", 0))
                            for item in coverage_attempts
                        ),
                        "attempt_errors": recovery_attempt_errors,
                        "coverage_rejection": dict(block_rejection),
                        "coverage_attempts": coverage_attempts,
                        "split_recovery": split_recovery_details,
                    })
                    continue

                block_rows = rows_in_range(
                    recovery_result, block_start, block_end
                )
                recovered_rows.extend(block_rows)
                block_coverage, _ = inspect_five_minute_rows(
                    block_rows, block_start, block_end
                )
                recovery_details.append({
                    "start_date": block_start.isoformat(),
                    "end_date": block_end.isoformat(),
                    "request_days_argument": block_request_days,
                    "status": (
                        "PARTIAL_REQUEST_FAILED" if recovery_error is not None
                        else block_coverage["status"]
                    ),
                    "missing_candles": block_coverage["missing_candles"],
                    "observed_candles": block_coverage["observed_candles"],
                    "error": str(recovery_error)[:240] if recovery_error else None,
                    "error_type": type(recovery_error).__name__ if recovery_error else None,
                    "request_failure_retryable": (
                        retryable_history_error(recovery_error) if recovery_error else None
                    ),
                    "invalid_timestamps": block_coverage.get("invalid_timestamps", 0),
                    "gap_sessions": [
                        item["session_date"] for item in block_coverage.get("sessions", [])
                        if item.get("missing_candles", 0) > 0
                    ],
                    "request_attempts": sum(
                        int(item.get("request_attempts", 0))
                        for item in coverage_attempts
                    ),
                    "attempt_errors": recovery_attempt_errors,
                    "coverage_attempts": coverage_attempts,
                    "split_recovery": split_recovery_details,
                    "coverage_rejection": dict(block_rejection),
                    "source_diagnostics": history_diagnostics(
                        symbol, "5", block_request_days, end_date=block_end
                    ),
                })

            # Merge with Decimal equality: textual formatting differences such
            # as "100.0" and "100.00" are the same OHLCV value, not conflicts.
            merged_by_timestamp = {}
            values_by_timestamp = {}
            conflicting_recovery_timestamps = set()
            conflicting_recovery_samples = []
            exact_duplicates_collapsed = 0
            invalid_merge_rows = 0
            invalid_merge_samples = []
            for item in chunk_rows + recovered_rows:
                try:
                    stamp = int(item["timestamp"])
                    values = numeric_ohlcv(item)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    invalid_merge_rows += 1
                    if len(invalid_merge_samples) < 10:
                        invalid_merge_samples.append({
                            "timestamp": item.get("timestamp") if isinstance(item, dict) else None,
                            "action": "EXCLUDED_INVALID_MERGE_ROW",
                        })
                    continue

                if stamp in conflicting_recovery_timestamps:
                    continue
                existing_values = values_by_timestamp.get(stamp)
                if existing_values is None:
                    merged_by_timestamp[stamp] = dict(item)
                    values_by_timestamp[stamp] = values
                    continue
                if existing_values == values:
                    exact_duplicates_collapsed += 1
                    continue

                merged_by_timestamp.pop(stamp, None)
                values_by_timestamp.pop(stamp, None)
                conflicting_recovery_timestamps.add(stamp)
                if len(conflicting_recovery_samples) < 10:
                    fields = ("open", "high", "low", "close", "volume")
                    conflicting_recovery_samples.append({
                        "timestamp": stamp,
                        "first_ohlcv": {
                            field: str(value)
                            for field, value in zip(fields, existing_values)
                        },
                        "recovery_ohlcv": {
                            field: str(value)
                            for field, value in zip(fields, values)
                        },
                        "action": "EXCLUDED_AMBIGUOUS_TIMESTAMP",
                    })

            chunk_rows = sorted(
                merged_by_timestamp.values(), key=lambda item: int(item["timestamp"])
            )
            final_coverage, final_filter_info = inspect_five_minute_rows(
                chunk_rows, chunk_start, cursor_end
            )
            final_status = final_coverage["status"]
            # Any row that cannot be represented as finite OHLCV is a data
            # integrity failure, even if the remaining expected timestamps exist.
            if invalid_merge_rows:
                final_status = "INVALID_ROWS"
                final_coverage["status"] = final_status
            initial_status = (
                initial_rejection.get("status") or "REJECTED"
                if initial_rejection else initial_coverage["status"]
            )
            diagnostic["request_failed"] = bool(
                initial_request_failed and final_status != "COMPLETE"
            )
            diagnostic["coverage_validation"] = {
                "status": (
                    "RECOVERED" if final_status == "COMPLETE" and initial_incomplete
                    else "PASSED" if final_status == "COMPLETE"
                    else "REJECTED"
                ),
                "initial_status": initial_status,
                "final_status": final_status,
                "initial_missing_candles": initial_coverage["missing_candles"],
                "missing_candles": final_coverage["missing_candles"],
                "duplicate_timestamps": final_coverage["duplicate_timestamps"],
                "unexpected_timestamps": final_coverage["unexpected_timestamps"],
                "invalid_timestamps": final_coverage.get("invalid_timestamps", 0),
                "invalid_merge_rows": invalid_merge_rows,
                "unexpected_timestamps_from_filter": (
                    final_filter_info.get("misaligned_by_symbol") or {}
                ).get(symbol, 0),
                "gap_sessions": [
                    item["session_date"] for item in final_coverage["sessions"]
                    if item.get("missing_candles", 0) > 0
                ],
                "gap_samples": final_coverage["gap_samples"][:3],
            }

            cache_persistence = {"status": "NOT_REQUIRED"}
            if initial_incomplete and recovery_details and final_status == "COMPLETE":
                cache_request_start = cursor_end - timedelta(days=request_days * 2)
                if cache_request_start != chunk_start:
                    cache_persistence = {
                        "status": "SKIPPED_CACHE_WINDOW_MISMATCH",
                        "cache_start_date": cache_request_start.isoformat(),
                        "validated_start_date": chunk_start.isoformat(),
                        "reason": "The key interval extends beyond the validated chunk; cache write refused.",
                    }
                else:
                    try:
                        cacheable_rows = [
                            item for item in chunk_rows
                            if candle_is_complete(
                                item["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now
                            )
                        ]
                        isolated_validator = make_five_minute_validator(
                            cache_request_start, cursor_end, {}
                        )
                        persisted = persist_replay_recovery_cache(
                            symbol, request_days, cursor_end, cacheable_rows,
                            cache_validator=isolated_validator,
                        )
                        cache_persistence = {
                            **persisted, "status": "PERSISTED" if persisted.get("sqlite") else "NOT_PERSISTED",
                        }
                    except (MarketDataUnavailable, TypeError, ValueError) as exc:
                        cache_persistence = {
                            "status": "REFUSED", "error": str(exc)[:240],
                            "reason": "Recovered replay data failed isolated full-window validation.",
                        }
            elif initial_incomplete:
                cache_persistence = {
                    "status": "SKIPPED_INCOMPLETE",
                    "reason": "Only fully validated recovered ranges may be persisted.",
                }
            diagnostic["cache_persistence"] = cache_persistence
            diagnostic["coverage_recovery"] = {
                "status": (
                    "NOT_NEEDED" if not initial_incomplete
                    else "COMPLETE" if final_status == "COMPLETE" and recovery_details
                    else "NO_RECOVERABLE_SESSION_GAPS" if not recovery_details
                    else "PARTIAL"
                ),
                "recovery_windows_requested": len(recovery_details),
                "recovery_windows_complete": sum(
                    item.get("status") == "COMPLETE" for item in recovery_details
                ),
                "recovery_windows_failed": sum(
                    item.get("status") == "REQUEST_FAILED" for item in recovery_details
                ),
                "recovery_windows_partial": sum(
                    item.get("status") not in {"COMPLETE", "REQUEST_FAILED"}
                    for item in recovery_details
                ),
                "exact_duplicates_collapsed_during_merge": exact_duplicates_collapsed,
                "conflicting_timestamps_quarantined": len(
                    conflicting_recovery_timestamps
                ),
                "conflicting_timestamp_samples": conflicting_recovery_samples,
                "invalid_merge_rows_excluded": invalid_merge_rows,
                "invalid_merge_row_samples": invalid_merge_samples,
                "details": recovery_details,
            }

        chunk_diagnostics.append(diagnostic)
        rows.extend(chunk_rows)
        cursor_end = chunk_start - timedelta(days=1)

    def _sort_key(item):
        try:
            return int(item.get("timestamp", 0)) if isinstance(item, dict) else 0
        except (TypeError, ValueError, OverflowError):
            return 0

    rows.sort(key=_sort_key)
    known_duplicates = [
        item.get("duplicate_rows_collapsed")
        for item in chunk_diagnostics
        if isinstance(item.get("duplicate_rows_collapsed"), int)
    ]
    known_conflicts = [
        item.get("conflicting_duplicate_timestamps")
        for item in chunk_diagnostics
        if isinstance(item.get("conflicting_duplicate_timestamps"), int)
    ]
    conflict_samples = [
        sample
        for item in chunk_diagnostics
        for sample in (item.get("conflicting_duplicate_samples") or [])
        if isinstance(sample, dict)
    ][:COVERAGE_GAP_SAMPLE_LIMIT]
    diagnostics = {
        "source": "CHUNKED_HISTORY" if len(chunk_diagnostics) > 1 else (
            chunk_diagnostics[0].get("source", "UNKNOWN") if chunk_diagnostics else "NO_CHUNK_RETURNED"
        ),
        "chunks_requested": len(chunk_diagnostics) + len(chunk_errors),
        "chunks_completed": len(chunk_diagnostics),
        "chunks_returned": len(chunk_diagnostics),
        "chunks_failed": (
            sum(bool(item.get("request_failed", True)) for item in chunk_errors)
            + sum(bool(item.get("request_failed", False)) for item in chunk_diagnostics)
        ),
        "chunks_coverage_rejected": (
            sum(
                item.get("coverage_validation", {}).get("status") == "REJECTED"
                for item in chunk_diagnostics
            )
            + sum(
                item.get("failure_type") == "COVERAGE_VALIDATION_REJECTED"
                for item in chunk_errors
            )
        ),
        "chunk_details": chunk_diagnostics,
        "chunk_errors": chunk_errors,
        "duplicate_rows_collapsed": (
            sum(known_duplicates) if len(known_duplicates) == len(chunk_diagnostics) else None
        ),
        "conflicting_duplicate_timestamps": sum(known_conflicts),
        "ambiguous_timestamps_excluded": sum(known_conflicts),
        "conflicting_duplicate_samples": conflict_samples,
        "conflict_policy": (
            "DECIMAL_OHLCV_EQUALITY; EXACT_DUPLICATES_COLLAPSED; "
            "AMBIGUOUS_TIMESTAMP_QUARANTINED; NO_SYNTHETIC_CANDLES; "
            "TARGETED_7_DAY_GAP_RECOVERY; BOUNDED_RETRIES; "
            "RECOVERED_RANGE_CACHED_ONLY_AFTER_COMPLETE_VALIDATION"
        ),
    }
    return rows, diagnostics, chunk_errors

class _ResearchWindowClosed(Exception):
    """Legacy control-flow sentinel retained for compatibility; no market gate raises it."""
    pass


def _check_research_window():
    """Historical replay is market-hours independent; REST calls remain quota-governed.

    Keep this callback for fetch_history cancellation compatibility. Market-hours
    pausing remains in place for the separate current-session missed-trade audit.
    """
    from services.deferred_research_scheduler import shutdown_requested
    if shutdown_requested():
        raise _ResearchWindowClosed("APPLICATION_SHUTDOWN")


def _run(period=DEFAULT_HISTORICAL_REPLAY_PERIOD, selected_months=None):
    period = str(period or DEFAULT_HISTORICAL_REPLAY_PERIOD).upper()
    if period not in HISTORICAL_REPLAY_PERIOD_MONTHS:
        raise ValueError("UNSUPPORTED_HISTORICAL_REPLAY_PERIOD")
    selected_months = list(selected_months or [])
    _update(status="RUNNING", stage="STARTING", progress=1, requested_period=period,
            requested_months=selected_months,
            detail=f"Preparing {period} historical replay and verified FYERS history")
    try:
        now = datetime.now(timezone.utc)
        local_date = now.astimezone(IST).date()
        run_started_at = snapshot().get("started_at") or datetime.now(timezone.utc).isoformat()
        code_provenance = _running_code_provenance()
        # The selected calendar window is anchored to the last completed
        # session, not the current date when the market is still trading.
        _check_research_window()
        master = load_instrument_tick_sizes()
        if not master.get("valid"):
            raise RuntimeError("VERIFIED_FYERS_INSTRUMENT_MASTER_UNAVAILABLE")
        # Refresh the current CM calendar from NSE at most once per 24 hours.
        # If NSE is temporarily unavailable, a locally verified snapshot remains
        # usable; a missing current/replay year still fails closed below.
        calendar_refresh = refresh_nse_holiday_calendar({local_date.year})
        calendar = load_nse_holidays()
        if not calendar.get("available"):
            raise RuntimeError(
                str(calendar.get("reason") or "VERIFIED_NSE_HOLIDAY_CALENDAR_UNAVAILABLE")
            )
        if local_date.year not in set(calendar.get("calendar_years") or []):
            raise RuntimeError(
                "NSE_HOLIDAY_CALENDAR_MISSING_CURRENT_YEAR: "
                f"year={local_date.year}; refresh_errors={calendar_refresh.get('errors')}"
            )
        nse_holidays = calendar["holidays"]
        nse_special_sessions = calendar.get("special_sessions") or {}
        last_completed_session_date = _last_completed_session_end_date(
            local_date, now, nse_holidays, nse_special_sessions
        )
        month_anchor_date = local_date if selected_months else last_completed_session_date
        selected_months = _normalize_selected_months(
            period, selected_months, anchor_date=month_anchor_date
        )
        if selected_months:
            first_month = datetime.strptime(selected_months[0], "%Y-%m").date().replace(day=1)
            last_month = datetime.strptime(selected_months[-1], "%Y-%m").date()
            history_start_date = first_month
            selected_month_end = last_month.replace(
                day=monthrange(last_month.year, last_month.month)[1]
            )
            evaluation_end_date = min(last_completed_session_date, selected_month_end)
            if evaluation_end_date < history_start_date:
                raise ValueError("Selected replay months contain no completed NSE sessions yet.")
        else:
            evaluation_end_date = last_completed_session_date
            history_start_date = _period_start_date(evaluation_end_date, period)
        daily_history_start_date = history_start_date - timedelta(
            days=DAILY_HISTORY_WARMUP_CALENDAR_DAYS
        )
        # Intraday warm-up supplies the 20 prior regular sessions required by
        # same-time RVOL and enough NIFTY 5m/15m context for regime indicators.
        intraday_history_start_date = history_start_date - timedelta(
            days=INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS
        )
        required_calendar_start_date = min(
            daily_history_start_date, intraday_history_start_date
        )
        required_calendar_years = set(range(
            required_calendar_start_date.year, evaluation_end_date.year + 1
        ))
        calendar = ensure_nse_calendar_years(
            required_calendar_years, refresh_current_year=False
        )
        calendar["initial_refresh"] = calendar_refresh
        if not calendar.get("available"):
            raise RuntimeError(
                "NSE_HOLIDAY_CALENDAR_MISSING_REQUIRED_REPLAY_YEARS: "
                f"missing={calendar.get('missing_calendar_years')}; "
                f"required={sorted(required_calendar_years)}; "
                f"available={calendar.get('calendar_years')}; "
                f"refresh_errors={calendar.get('refresh', {}).get('errors')}"
            )
        nse_holidays = calendar["holidays"]
        nse_special_sessions = calendar.get("special_sessions") or {}
        # Build the exact evaluation-session set once. Non-consecutive selected
        # months must not inherit coverage requirements from unselected months.
        evaluation_sessions = [
            day for day in _nse_session_dates(
                history_start_date, evaluation_end_date, nse_holidays, nse_special_sessions
            )
            if not selected_months or day.strftime("%Y-%m") in set(selected_months)
        ]
        if not evaluation_sessions:
            raise RuntimeError("NO_NSE_SESSIONS_IN_SELECTED_REPLAY_PERIOD")
        if selected_months:
            evaluated_months = {day.strftime("%Y-%m") for day in evaluation_sessions}
            missing_months = sorted(set(selected_months) - evaluated_months)
            if missing_months:
                raise ValueError(
                    "Selected month(s) have no completed NSE sessions: "
                    + ", ".join(missing_months)
                )
        evaluation_session_dates = {day.isoformat() for day in evaluation_sessions}
        requested_calendar_days = (evaluation_end_date - history_start_date).days + 1
        symbols = list(WATCHLIST)
        daily_by_symbol, candles_by_symbol = {}, {}
        daily_coverage_by_symbol = {}
        history_failures = {"daily": {}, "intraday_5m": {}, "index_intraday_5m": {}, "vix_intraday_5m": {}, "sector_intraday_5m": {}}
        history_integrity = {"daily": {}, "intraday_5m": {}, "index_daily": {}, "index_intraday_5m": {}, "vix_intraday_5m": {}, "sector_intraday_5m": {}}
        expected = len(symbols) * 2 + 3 + len(SECTOR_INDEX_SYMBOLS)
        completed_requests = 0
        # Each call can wait for a shared FYERS REST slot. This job deliberately
        # yields to the live scanner and never bypasses the shared quota limiter.
        # A bad provider series quarantines that symbol only; it never gets
        # repaired, rounded, or filled with synthetic candles.
        # Historical OHLCV loading is I/O-bound. Use a small bounded thread pool;
        # every request still passes through fetch_history's shared FYERS quota gate.
        # Validation remains per-symbol and all result publication stays in this thread.
        history_load_workers = min(3, len(symbols)) if symbols else 1

        def publish_history_progress(stage, *, current_symbol=None, detail=None):
            # Progress counts completed retrieval attempts, including isolated
            # failures/empty responses. This avoids treating failed symbols as
            # unfinished work and reaches 78% only after every history request.
            completed = min(expected, max(0, completed_requests))
            progress = int(78 * completed / max(1, expected))
            progress_payload = {
                "history_tasks_completed": completed,
                "history_tasks_expected": expected,
                "daily_symbols_completed": len(daily_by_symbol),
                "daily_symbols_expected": len(symbols),
                "daily_symbols_loaded": sum(bool(value) for value in daily_by_symbol.values()),
                "daily_symbols_failed": len(history_failures["daily"]),
                "intraday_symbols_completed": len(candles_by_symbol),
                "intraday_symbols_expected": len(symbols),
                "intraday_symbols_loaded": sum(bool(value) for value in candles_by_symbol.values()),
                "intraday_symbols_failed": len(history_failures["intraday_5m"]),
                "workers": history_load_workers,
                "current_symbol": current_symbol,
            }
            _update(
                stage=stage,
                progress=progress,
                detail=detail or (
                    f"Historical history tasks {completed}/{expected} completed "
                    f"· {progress}% overall"
                ),
                history_progress=progress_payload,
            )

        def load_daily_symbol(symbol):
            try:
                rows, range_diagnostics, range_errors = _fetch_history_range(
                    symbol, "D", start_date=daily_history_start_date, end_date=local_date,
                    max_request_calendar_days=FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS,
                    now=now, holidays=nse_holidays, special_sessions=nse_special_sessions,
                )
                integrity_record = dict(range_diagnostics)
                failure = None
                if range_errors:
                    failure = "DAILY_HISTORY_CHUNK_FAILURE: " + str(range_errors[:2])[:240]
                raw_daily_integrity = validate_candles(rows)
                integrity_record["ohlcv_validation"] = raw_daily_integrity
                if not raw_daily_integrity["valid"]:
                    failure = (
                        "INVALID_RAW_DAILY_OHLCV_HISTORY: "
                        + str(raw_daily_integrity.get("errors") or [])[:240]
                    )
                    rows = _valid_candle_prefix(rows, raw_daily_integrity)
                daily_rows = _completed_nse_daily_rows(
                    rows, as_of_date=local_date, holidays=nse_holidays,
                    special_sessions=nse_special_sessions
                )
                daily_integrity = validate_candles(daily_rows)
                period_coverage = _daily_coverage(
                    rows, start_date=history_start_date,
                    end_date=evaluation_end_date, holidays=nse_holidays,
                    as_of_date=local_date, special_sessions=nse_special_sessions,
                    session_dates=evaluation_sessions,
                )
                prior_daily_rows = [
                    item for item in daily_rows
                    if datetime.fromtimestamp(
                        int(item["timestamp"]), timezone.utc
                    ).astimezone(IST).date() < history_start_date
                ]
                prior_daily_ready = _daily_history_is_ready(
                    prior_daily_rows, as_of_date=history_start_date,
                    holidays=nse_holidays, special_sessions=nse_special_sessions,
                    minimum_sessions=GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                )
                coverage = {
                    **period_coverage,
                    "prior_warmup_sessions_ready": prior_daily_ready,
                }
                if not daily_rows:
                    failure = "INSUFFICIENT_OR_MISSING_PRIOR_NSE_SESSION_DAILY_HISTORY"
                elif not daily_integrity["valid"]:
                    failure = (
                        "INVALID_DAILY_OHLCV_HISTORY: "
                        + str(daily_integrity.get("errors") or [])[:240]
                    )
                    daily_rows = []
                elif period_coverage["status"] != "COMPLETE" or not prior_daily_ready:
                    failure = "INCOMPLETE_DAILY_REPLAY_CONTEXT: " + str(coverage)[:240]
                    # Keep valid rows: each session independently checks its own
                    # prior daily context, so a later gap cannot erase earlier signals.
                return symbol, daily_rows, integrity_record, failure, coverage
            except _ResearchWindowClosed:
                raise
            except MarketDataUnavailable as exc:
                return symbol, [], {}, str(exc)[:240], {}
            except Exception as exc:
                return symbol, [], {}, (
                    f"UNEXPECTED_DAILY_SYMBOL_ERROR: {type(exc).__name__}: {str(exc)[:180]}"
                ), {}

        def load_intraday_symbol(symbol):
            try:
                rows, range_diagnostics, range_errors = _fetch_history_range(
                    symbol, "5", start_date=intraday_history_start_date, end_date=local_date,
                    max_request_calendar_days=FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
                    now=now, holidays=nse_holidays, special_sessions=nse_special_sessions,
                )
                integrity_record = dict(range_diagnostics)
                failure = None
                if range_errors:
                    failure = (
                        "INTRADAY_5M_HISTORY_CHUNK_FAILURE: " + str(range_errors[:2])[:480]
                    )
                raw_integrity = validate_candles(rows)
                integrity_record["ohlcv_validation"] = raw_integrity
                if not raw_integrity["valid"]:
                    reason = (
                        "INVALID_RAW_INTRADAY_5M_OHLCV_HISTORY: "
                        + str(raw_integrity.get("errors") or [])[:240]
                        if rows else "EMPTY_RAW_INTRADAY_5M_HISTORY"
                    )
                    failure = failure or reason
                    rows = _valid_candle_prefix(rows, raw_integrity)
                completed_rows = [
                    row for row in rows
                    if candle_is_complete(
                        row["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now
                    )
                ]
                return symbol, completed_rows, integrity_record, failure
            except _ResearchWindowClosed:
                raise
            except MarketDataUnavailable as exc:
                return symbol, [], {}, str(exc)[:240]
            except Exception as exc:
                return symbol, [], {}, (
                    f"UNEXPECTED_INTRADAY_SYMBOL_ERROR: {type(exc).__name__}: {str(exc)[:180]}"
                )

        _check_research_window()
        publish_history_progress(
            "DAILY_HISTORY",
            detail=f"Loading daily history for {len(symbols)} symbols · {history_load_workers} concurrent workers",
        )
        with ThreadPoolExecutor(
            max_workers=history_load_workers,
            thread_name_prefix="HistoricalReplayDaily",
        ) as pool:
            futures = {pool.submit(load_daily_symbol, symbol): symbol for symbol in symbols}
            for future in as_completed(futures):
                _check_research_window()
                symbol, rows, integrity_record, failure, coverage = future.result()
                daily_by_symbol[symbol] = rows
                history_integrity["daily"][symbol] = integrity_record
                if failure:
                    history_failures["daily"][symbol] = failure
                if coverage:
                    daily_coverage_by_symbol[symbol] = coverage
                completed_requests += 1
                publish_history_progress(
                    "DAILY_HISTORY",
                    current_symbol=symbol,
                    detail=f"Daily history completed for {symbol} · {len(daily_by_symbol)}/{len(symbols)} symbols · {completed_requests}/{expected} requests",
                )
                _publish_partial_result(
                    "history_loading",
                    history_progress={
                        "daily_symbols_loaded": sum(bool(value) for value in daily_by_symbol.values()),
                        "daily_symbols_expected": len(symbols),
                        "intraday_symbols_loaded": sum(bool(value) for value in candles_by_symbol.values()),
                        "intraday_symbols_expected": len(symbols),
                        "daily_failures": dict(history_failures["daily"]),
                        "intraday_5m_failures": dict(history_failures["intraday_5m"]),
                        "history_load_parallelism": {
                            "enabled": history_load_workers > 1,
                            "workers": history_load_workers,
                            "completed_requests": completed_requests,
                        },
                    },
                )

        _check_research_window()
        publish_history_progress(
            "INTRADAY_HISTORY",
            detail=f"Loading 5-minute history for {len(symbols)} symbols · {history_load_workers} concurrent workers",
        )
        with ThreadPoolExecutor(
            max_workers=history_load_workers,
            thread_name_prefix="HistoricalReplay5m",
        ) as pool:
            futures = {pool.submit(load_intraday_symbol, symbol): symbol for symbol in symbols}
            for future in as_completed(futures):
                _check_research_window()
                symbol, rows, integrity_record, failure = future.result()
                candles_by_symbol[symbol] = rows
                history_integrity["intraday_5m"][symbol] = integrity_record
                if failure:
                    history_failures["intraday_5m"][symbol] = failure
                completed_requests += 1
                _update(
                    symbols_loaded=sum(bool(value) for value in candles_by_symbol.values()),
                )
                publish_history_progress(
                    "INTRADAY_HISTORY",
                    current_symbol=symbol,
                    detail=f"5-minute history completed for {symbol} · {len(candles_by_symbol)}/{len(symbols)} symbols · {completed_requests}/{expected} requests",
                )
                _publish_partial_result(
                    "history_loading",
                    history_progress={
                        "daily_symbols_loaded": sum(bool(value) for value in daily_by_symbol.values()),
                        "daily_symbols_expected": len(symbols),
                        "intraday_symbols_loaded": sum(bool(value) for value in candles_by_symbol.values()),
                        "intraday_symbols_expected": len(symbols),
                        "daily_failures": dict(history_failures["daily"]),
                        "intraday_5m_failures": dict(history_failures["intraday_5m"]),
                        "history_load_parallelism": {
                            "enabled": history_load_workers > 1,
                            "workers": history_load_workers,
                            "completed_requests": completed_requests,
                        },
                    },
                )
        candles_by_symbol, candle_session_diagnostics = filter_nse_session_candles(
            {symbol: rows for symbol, rows in candles_by_symbol.items() if rows},
            nse_holidays, nse_special_sessions
        )
        # Invalid or misaligned source timestamps are integrity failures even
        # when all expected session bars also exist; do not silently discard
        # suspicious provider rows and call the resulting series complete.
        invalid_timestamp_symbols = set(
            (candle_session_diagnostics.get("invalid_by_symbol") or {}).keys()
        )
        misaligned_timestamp_symbols = set(
            (candle_session_diagnostics.get("misaligned_by_symbol") or {}).keys()
        )
        for symbol in invalid_timestamp_symbols | misaligned_timestamp_symbols:
            history_failures["intraday_5m"][symbol] = (
                "INVALID_OR_MISALIGNED_5M_SOURCE_TIMESTAMP: "
                + str({
                    "invalid": (candle_session_diagnostics.get("invalid_by_symbol") or {}).get(symbol, 0),
                    "misaligned": (candle_session_diagnostics.get("misaligned_by_symbol") or {}).get(symbol, 0),
                })
            )
            candles_by_symbol[symbol] = []
        # Validate OHLCV before constructing the shared breadth timeline.
        # A symbol rejected later in signal generation must not still affect
        # the market-regime denominator or advancer/decliner counts.
        for symbol, rows in list(candles_by_symbol.items()):
            try:
                candle_integrity = validate_candles(
                    rows, interval_seconds=FIVE_MINUTE_INTERVAL_SECONDS
                )
                if not candle_integrity["valid"]:
                    history_failures["intraday_5m"][symbol] = (
                        "INVALID_INTRADAY_5M_OHLCV_HISTORY: "
                        + str(candle_integrity.get("errors") or [])[:240]
                    )
                    candles_by_symbol[symbol] = []
            except Exception as exc:
                history_failures["intraday_5m"][symbol] = (
                    f"UNEXPECTED_INTRADAY_VALIDATION_ERROR: {type(exc).__name__}: {str(exc)[:180]}"
                )
                candles_by_symbol[symbol] = []
        intraday_symbols_with_data = sum(bool(rows) for rows in candles_by_symbol.values())
        intraday_5m_coverage = {
            symbol: _five_minute_coverage(
                candles_by_symbol.get(symbol, []),
                start_date=history_start_date, end_date=evaluation_end_date,
                holidays=nse_holidays, now=now,
                special_sessions=nse_special_sessions,
                session_dates=evaluation_sessions,
            )
            for symbol in symbols
        }
        # Indicator and time-of-day RVOL calculations also depend on the
        # pre-evaluation prefix. Validate its expected NSE timestamps separately
        # so an incomplete warm-up cannot silently influence evaluation bars.
        intraday_5m_warmup_coverage = {
            symbol: _five_minute_coverage(
                candles_by_symbol.get(symbol, []),
                start_date=intraday_history_start_date,
                end_date=history_start_date - timedelta(days=1),
                holidays=nse_holidays, now=now,
                special_sessions=nse_special_sessions,
            )
            for symbol in symbols
        }
        coverage_gap_symbols = {
            symbol: item for symbol, item in intraday_5m_coverage.items()
            if item["status"] != "COMPLETE"
        }
        intraday_5m_warmup_gap_symbols = {
            symbol: item for symbol, item in intraday_5m_warmup_coverage.items()
            if item["status"] != "COMPLETE"
        }
        # Retain valid observed bars for point-in-time replay. Missing bars
        # reset indicator prefixes at the gap. Coverage still blocks aggregate
        # inference for the incomplete run.
        for symbol in coverage_gap_symbols:
            item = coverage_gap_symbols[symbol]
            history_failures["intraday_5m"].setdefault(
                symbol,
                f"INVALID_OR_INCOMPLETE_5M_EVALUATION_HISTORY: {item['status']} "
                f"(missing={item['missing_candles']}, "
                f"duplicates={item.get('duplicate_timestamps', 0)}, "
                f"unexpected={item.get('unexpected_timestamps', 0)}, "
                f"invalid_rows={item.get('invalid_rows', 0)})",
            )
        for symbol in intraday_5m_warmup_gap_symbols:
            item = intraday_5m_warmup_gap_symbols[symbol]
            history_failures["intraday_5m"].setdefault(
                symbol,
                f"INVALID_OR_INCOMPLETE_5M_INDICATOR_WARMUP: {item['status']} "
                f"(missing={item['missing_candles']}, "
                f"duplicates={item.get('duplicate_timestamps', 0)}, "
                f"unexpected={item.get('unexpected_timestamps', 0)}, "
                f"invalid_rows={item.get('invalid_rows', 0)})",
            )
        valid_intraday_symbols = sum(bool(rows) for rows in candles_by_symbol.values())
        for symbol in symbols:
            candles_by_symbol.setdefault(symbol, [])
        if valid_intraday_symbols == 0:
            raise RuntimeError("NO_VALID_INTRADAY_HISTORY_FOR_REPLAY: " + str(history_failures["intraday_5m"])[:500])
        _update(symbols_loaded=valid_intraday_symbols)
        # Define the chronological evaluation window before publishing coverage;
        # the coverage payload below reports these exact sessions and replay reuses them.
        # Keep warm-up candles in the indicator/research feature prefix, but
        # isolate the selected replay window for every portfolio simulation.
        # Otherwise flat pre-window bars inflate daily observations and can
        # distort Sharpe/Sortino and other period-level accounting.
        evaluation_candles_by_symbol = {
            symbol: [
                row for row in rows
                if epoch_ist_date(row["timestamp"]).isoformat() in evaluation_session_dates
            ]
            for symbol, rows in candles_by_symbol.items()
        }
        _publish_partial_result(
            "history_coverage",
            universe=symbols,
            history_coverage={
                "symbols_expected": len(symbols),
                "daily_symbols_loaded": sum(
                    daily_coverage_by_symbol.get(symbol, {}).get("status") == "COMPLETE"
                    and daily_coverage_by_symbol.get(symbol, {}).get("prior_warmup_sessions_ready", False)
                    and symbol not in history_failures["daily"]
                    for symbol in symbols
                ),
                "intraday_5m_symbols_loaded": intraday_symbols_with_data,
                "intraday_5m_symbols_replay_eligible": valid_intraday_symbols,
                "requested_period": period,
                "requested_period_start": history_start_date.isoformat(),
                "requested_period_end": evaluation_end_date.isoformat(),
                "requested_calendar_days": requested_calendar_days,
                "daily_warmup_start": daily_history_start_date.isoformat(),
                "intraday_5m_warmup_start": intraday_history_start_date.isoformat(),
                "intraday_5m_warmup_end": (history_start_date - timedelta(days=1)).isoformat(),
                "intraday_5m_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
                "intraday_rvol_reference_sessions_required": TIME_OF_DAY_RVOL_SESSIONS,
                "minimum_nifty_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
                "intraday_5m_request_start": intraday_history_start_date.isoformat(),
                "daily_history_coverage_status": "COMPLETE" if not history_failures["daily"] else "PARTIAL",
                "daily_history_coverage_by_symbol": daily_coverage_by_symbol,
                "daily_warmup_sessions_required": GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                "provider_chunk_policy": {
                    "intraday_max_calendar_day_span": FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
                    "daily_max_calendar_day_span": FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS,
                    "intraday_resolution": "5m",
                    "intraday_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
                    "no_synthetic_candle_fill": True,
                },
                "history_request_calendar_days": requested_calendar_days,
                "intraday_5m_coverage_start": history_start_date.isoformat(),
                "intraday_5m_coverage_end": evaluation_end_date.isoformat(),
                "evaluation_session_days": len(evaluation_sessions),
                "selected_months": selected_months,
                "evaluation_session_policy": (
                    "ONLY_OPERATOR_SELECTED_CALENDAR_MONTHS" if selected_months
                    else "ALL_NSE_SESSIONS_IN_SELECTED_REPLAY_PERIOD"
                ),
                "evaluation_session_start": evaluation_sessions[0].isoformat(),
                "evaluation_session_end": evaluation_sessions[-1].isoformat(),
                "intraday_5m_by_symbol": intraday_5m_coverage,
                "intraday_5m_gap_symbols": coverage_gap_symbols,
                "intraday_5m_warmup_by_symbol": intraday_5m_warmup_coverage,
                "intraday_5m_warmup_gap_symbols": intraday_5m_warmup_gap_symbols,
                "daily_failures": dict(history_failures["daily"]),
                "intraday_5m_failures": dict(history_failures["intraday_5m"]),
                "status": "PARTIAL" if history_failures["daily"] or history_failures["intraday_5m"] or coverage_gap_symbols or intraday_5m_warmup_gap_symbols else "IN_PROGRESS",
            },
            intraday_session_filter=candle_session_diagnostics,
        )
        _check_research_window()
        publish_history_progress(
            "INDEX_CONTEXT",
            detail=("Loading completed NIFTY daily context · excluded "
                    f"{candle_session_diagnostics['excluded_non_session_candles']} "
                    "non-session intraday candles"),
        )
        _check_research_window()
        index_daily_raw, index_daily_diagnostics, index_daily_errors = _fetch_history_range(
            "NSE:NIFTY50-INDEX", "D", start_date=daily_history_start_date,
            end_date=local_date, max_request_calendar_days=FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS,
            now=now, holidays=nse_holidays, special_sessions=nse_special_sessions,
        )
        history_integrity["index_daily"]["NSE:NIFTY50-INDEX"] = index_daily_diagnostics
        if index_daily_errors:
            history_failures["daily"]["NSE:NIFTY50-INDEX"] = (
                "NIFTY_DAILY_HISTORY_CHUNK_FAILURE: " + str(index_daily_errors[:2])[:240]
            )
        index_daily_raw_integrity = validate_candles(index_daily_raw)
        history_integrity["index_daily"]["NSE:NIFTY50-INDEX"]["ohlcv_validation"] = index_daily_raw_integrity
        if not index_daily_raw_integrity["valid"]:
            history_failures["daily"]["NSE:NIFTY50-INDEX"] = (
                "INVALID_RAW_NIFTY_DAILY_OHLCV_HISTORY: "
                + str(index_daily_raw_integrity.get("errors") or [])[:300]
            )
            index_daily_raw = _valid_candle_prefix(index_daily_raw, index_daily_raw_integrity)
        index_daily = _completed_nse_daily_rows(
            index_daily_raw, as_of_date=local_date, holidays=nse_holidays,
            special_sessions=nse_special_sessions
        )
        if not index_daily:
            raise RuntimeError("INSUFFICIENT_OR_MISSING_PRIOR_NSE_SESSION_NIFTY_DAILY_HISTORY")
        index_daily_integrity = validate_candles(index_daily)
        if not index_daily_integrity["valid"]:
            raise RuntimeError(
                "INVALID_NIFTY_DAILY_OHLCV_HISTORY: "
                + str(index_daily_integrity.get("errors") or [])[:300]
            )
        index_daily_coverage = _daily_coverage(
            index_daily_raw, start_date=history_start_date,
            end_date=evaluation_end_date, holidays=nse_holidays,
            as_of_date=local_date, special_sessions=nse_special_sessions,
        )
        index_prior_daily_rows = [
            item for item in index_daily
            if datetime.fromtimestamp(int(item["timestamp"]), timezone.utc).astimezone(IST).date()
            < history_start_date
        ]
        index_prior_daily_ready = _daily_history_is_ready(
            index_prior_daily_rows, as_of_date=history_start_date,
            holidays=nse_holidays, special_sessions=nse_special_sessions,
        )
        if index_daily_coverage["status"] != "COMPLETE" or not index_prior_daily_ready:
            history_failures["daily"]["NSE:NIFTY50-INDEX"] = (
                "INCOMPLETE_NIFTY_DAILY_REPLAY_CONTEXT: "
                + str(index_daily_coverage)[:400]
            )
        completed_requests += 1
        publish_history_progress(
            "INDEX_CONTEXT",
            current_symbol="NSE:NIFTY50-INDEX",
            detail=f"NIFTY daily history completed · {completed_requests}/{expected} history requests",
        )
        # Historical intraday index and India VIX are required for the same
        # market-regime calculation used by the live scanner. Missing series
        # are retained as explicit failures; replay must not fall back to the
        # former daily-only regime proxy for entry authorization.
        index_intraday_5m = []
        vix_intraday_5m = []
        for market_symbol, failure_key, integrity_key in (
            ("NSE:NIFTY50-INDEX", "index_intraday_5m", "index_intraday_5m"),
            ("NSE:INDIAVIX-INDEX", "vix_intraday_5m", "vix_intraday_5m"),
        ):
            _check_research_window()
            try:
                raw_market_rows, market_range_diagnostics, market_range_errors = _fetch_history_range(
                    market_symbol, "5", start_date=intraday_history_start_date, end_date=local_date,
                    max_request_calendar_days=FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
                    now=now, holidays=nse_holidays, special_sessions=nse_special_sessions,
                )
                history_integrity[integrity_key][market_symbol] = market_range_diagnostics
                if market_range_errors:
                    history_failures[failure_key][market_symbol] = (
                        "MARKET_5M_HISTORY_CHUNK_FAILURE: " + str(market_range_errors[:2])[:240]
                    )
                raw_market_integrity = validate_candles(raw_market_rows)
                history_integrity[integrity_key][market_symbol]["ohlcv_validation"] = raw_market_integrity
                if not raw_market_integrity["valid"]:
                    history_failures[failure_key][market_symbol] = (
                        "INVALID_RAW_MARKET_5M_OHLCV_HISTORY: "
                        + str(raw_market_integrity.get("errors") or [])[:300]
                    )
                    raw_market_rows = _valid_candle_prefix(raw_market_rows, raw_market_integrity)
                completed_market_rows = [
                    row for row in raw_market_rows
                    if candle_is_complete(row["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now)
                ]
                filtered_market, market_filter_diagnostics = filter_nse_session_candles(
                    {market_symbol: completed_market_rows}, nse_holidays, nse_special_sessions
                )
                invalid_market_timestamps = (
                    (market_filter_diagnostics.get("invalid_by_symbol") or {}).get(market_symbol, 0)
                    or (market_filter_diagnostics.get("misaligned_by_symbol") or {}).get(market_symbol, 0)
                )
                if invalid_market_timestamps:
                    history_failures[failure_key][market_symbol] = (
                        "INVALID_OR_MISALIGNED_MARKET_5M_SOURCE_TIMESTAMP: "
                        + str(market_filter_diagnostics)
                    )
                    filtered_market[market_symbol] = []
                if market_symbol == "NSE:NIFTY50-INDEX":
                    index_intraday_5m = filtered_market.get(market_symbol, [])
                else:
                    vix_intraday_5m = filtered_market.get(market_symbol, [])
                if not filtered_market.get(market_symbol):
                    history_failures[failure_key].setdefault(
                        market_symbol, "NO_VERIFIED_COMPLETED_INTRADAY_CANDLES"
                    )
            except MarketDataUnavailable as exc:
                history_failures[failure_key][market_symbol] = str(exc)[:240]
            finally:
                completed_requests += 1
                publish_history_progress(
                    "INDEX_CONTEXT",
                    current_symbol=market_symbol,
                    detail=f"{market_symbol} 5-minute context completed · {completed_requests}/{expected} history requests",
                )
        index_intraday_integrity = validate_candles(
            index_intraday_5m, interval_seconds=FIVE_MINUTE_INTERVAL_SECONDS
        )
        if not index_intraday_integrity["valid"]:
            history_failures["index_intraday_5m"]["NSE:NIFTY50-INDEX"] = (
                "INVALID_NIFTY_5M_OHLCV_HISTORY: "
                + str(index_intraday_integrity.get("errors") or [])[:300]
            )
            raise RuntimeError(
                "INVALID_NIFTY_5M_OHLCV_HISTORY: historical regime indicators "
                "cannot be trusted without valid OHLCV rows"
            )
        if vix_intraday_5m:
            vix_intraday_integrity = validate_candles(
                vix_intraday_5m, interval_seconds=FIVE_MINUTE_INTERVAL_SECONDS
            )
            if not vix_intraday_integrity["valid"]:
                history_failures["vix_intraday_5m"]["NSE:INDIAVIX-INDEX"] = (
                    "INVALID_VIX_5M_OHLCV_HISTORY: "
                    + str(vix_intraday_integrity.get("errors") or [])[:300]
                )
                vix_intraday_5m = []
        # Validate the pre-evaluation NIFTY warm-up independently. These bars
        # seed EMA/ADX/ATR used by every later market-regime decision; checking
        # only the selected evaluation window can silently admit a corrupted
        # indicator prefix when an earlier session contains missing candles.
        index_intraday_warmup_coverage = _five_minute_coverage(
            index_intraday_5m,
            start_date=intraday_history_start_date,
            end_date=history_start_date - timedelta(days=1),
            holidays=nse_holidays, now=now, special_sessions=nse_special_sessions,
        )
        index_intraday_coverage = _five_minute_coverage(
            index_intraday_5m,
            start_date=history_start_date, end_date=evaluation_end_date,
            holidays=nse_holidays, now=now, special_sessions=nse_special_sessions,
        )
        vix_intraday_coverage = _five_minute_coverage(
            vix_intraday_5m,
            start_date=history_start_date, end_date=evaluation_end_date,
            holidays=nse_holidays, now=now, special_sessions=nse_special_sessions,
        )
        # Shared index gaps reset the historical indicator prefix. Preserve
        # observations before and after a gap, and report incomplete coverage.
        if index_intraday_warmup_coverage.get("status") != "COMPLETE":
            history_failures["index_intraday_5m"]["NSE:NIFTY50-INDEX"] = (
                "INCOMPLETE_NIFTY_5M_INDICATOR_WARMUP: "
                + str(index_intraday_warmup_coverage)
            )
        if index_intraday_coverage.get("status") != "COMPLETE":
            history_failures["index_intraday_5m"]["NSE:NIFTY50-INDEX"] = (
                "INVALID_OR_INCOMPLETE_NIFTY_5M_EVALUATION_HISTORY: "
                + str(index_intraday_coverage)
            )
        # Duplicate/unexpected VIX rows make the corresponding historical
        # observations ambiguous. Keep the run diagnostic, but remove the
        # entire VIX series so the shared regime function fails closed at every
        # timestamp rather than selecting an arbitrary duplicate row.
        if (
            vix_intraday_coverage.get("duplicate_timestamps", 0)
            or vix_intraday_coverage.get("unexpected_timestamps", 0)
            or vix_intraday_coverage.get("invalid_rows", 0)
        ):
            history_failures["vix_intraday_5m"]["NSE:INDIAVIX-INDEX"] = (
                "VIX_SERIES_REJECTED_FOR_TIMESTAMP_INTEGRITY: "
                + str(vix_intraday_coverage)
            )
            vix_intraday_5m = []
        # Gold Master v2.0 requires the actual sector index (not a synthetic
        # constituent basket) to be above/below its own session VWAP. Fetch each
        # official sector index independently so a failed sector only blocks its
        # mapped symbols, not unrelated peers.
        sector_intraday_5m = {}
        sector_intraday_coverage = {}
        for sector_symbol in SECTOR_INDEX_SYMBOLS:
            _check_research_window()
            try:
                raw_sector_rows, sector_range_diagnostics, sector_range_errors = _fetch_history_range(
                    sector_symbol, "5", start_date=intraday_history_start_date,
                    end_date=local_date,
                    max_request_calendar_days=FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
                    now=now, holidays=nse_holidays, special_sessions=nse_special_sessions,
                )
                history_integrity["sector_intraday_5m"][sector_symbol] = sector_range_diagnostics
                if sector_range_errors:
                    history_failures["sector_intraday_5m"][sector_symbol] = (
                        "SECTOR_5M_HISTORY_CHUNK_FAILURE: " + str(sector_range_errors[:2])[:240]
                    )
                raw_sector_integrity = validate_candles(raw_sector_rows)
                history_integrity["sector_intraday_5m"][sector_symbol]["ohlcv_validation"] = raw_sector_integrity
                if not raw_sector_integrity["valid"]:
                    history_failures["sector_intraday_5m"][sector_symbol] = (
                        "INVALID_RAW_SECTOR_5M_OHLCV_HISTORY: "
                        + str(raw_sector_integrity.get("errors") or [])[:260]
                    )
                    raw_sector_rows = _valid_candle_prefix(raw_sector_rows, raw_sector_integrity)
                completed_sector_rows = [
                    row for row in raw_sector_rows
                    if candle_is_complete(row["timestamp"], FIVE_MINUTE_INTERVAL_SECONDS, now=now)
                ]
                filtered_sector, sector_filter_diagnostics = filter_nse_session_candles(
                    {sector_symbol: completed_sector_rows}, nse_holidays, nse_special_sessions
                )
                invalid_sector_timestamps = (
                    (sector_filter_diagnostics.get("invalid_by_symbol") or {}).get(sector_symbol, 0)
                    or (sector_filter_diagnostics.get("misaligned_by_symbol") or {}).get(sector_symbol, 0)
                )
                if invalid_sector_timestamps:
                    history_failures["sector_intraday_5m"][sector_symbol] = (
                        "INVALID_OR_MISALIGNED_SECTOR_5M_TIMESTAMP: " + str(sector_filter_diagnostics)
                    )
                    filtered_sector[sector_symbol] = []
                rows = filtered_sector.get(sector_symbol, [])
                sector_integrity = validate_candles(rows, interval_seconds=FIVE_MINUTE_INTERVAL_SECONDS)
                if not sector_integrity["valid"]:
                    history_failures["sector_intraday_5m"][sector_symbol] = (
                        "INVALID_SECTOR_5M_OHLCV_HISTORY: " + str(sector_integrity.get("errors") or [])[:260]
                    )
                    rows = []
                sector_intraday_5m[sector_symbol] = rows
                coverage = _five_minute_coverage(
                    rows, start_date=history_start_date, end_date=evaluation_end_date,
                    holidays=nse_holidays, now=now, special_sessions=nse_special_sessions,
                )
                sector_intraday_coverage[sector_symbol] = coverage
                if not rows:
                    history_failures["sector_intraday_5m"].setdefault(
                        sector_symbol, "NO_VERIFIED_COMPLETED_SECTOR_INDEX_CANDLES"
                    )
                elif coverage.get("status") != "COMPLETE":
                    history_failures["sector_intraday_5m"].setdefault(
                        sector_symbol,
                        "INCOMPLETE_SECTOR_5M_HISTORY: " + str(coverage)[:260],
                    )
            except _ResearchWindowClosed:
                raise
            except MarketDataUnavailable as exc:
                history_failures["sector_intraday_5m"][sector_symbol] = str(exc)[:240]
                sector_intraday_5m[sector_symbol] = []
            except Exception as exc:
                history_failures["sector_intraday_5m"][sector_symbol] = (
                    f"UNEXPECTED_SECTOR_HISTORY_ERROR: {type(exc).__name__}: {str(exc)[:180]}"
                )
                sector_intraday_5m[sector_symbol] = []
            finally:
                completed_requests += 1
                publish_history_progress(
                    "SECTOR_CONTEXT",
                    current_symbol=sector_symbol,
                    detail=f"{sector_symbol} sector history completed · {completed_requests}/{expected} history requests",
                )

        _check_research_window()
        _update(stage="POINT_IN_TIME_REPLAY", progress=78,
                detail="Replaying each completed 5-minute candle using prefix-only inputs")
        def replay_progress(info):
            _check_research_window()
            done = int(info.get("symbols_completed", 0))
            total = max(1, int(info.get("symbols_total", len(symbols))))
            progress = 78 + int(min(1.0, done / total) * 7)
            detail = info.get("detail") or "Replaying completed 5-minute candles"
            if info.get("symbol_bars_evaluated") is not None:
                detail += f" · total evaluated {info.get('bars_evaluated', 0)}"
            _update(stage="POINT_IN_TIME_REPLAY", progress=progress, detail=detail,
                    replay_symbol=info.get("symbol"), replay_symbols_completed=done,
                    replay_symbols_total=total, replay_bars_evaluated=info.get("bars_evaluated", 0))

        # Build the baseline replay independently. Sensitivity thresholds are
        # replayed separately below rather than reusing this signal population.
        replay_at_70 = generate_point_in_time_signals(
            candles_by_symbol, daily_by_symbol, master["tick_sizes"], index_daily,
            minimum_score=SENSITIVITY_SCORE_THRESHOLDS[0], progress_callback=replay_progress,
            evaluation_session_dates=evaluation_session_dates,
            holidays=nse_holidays, special_sessions=nse_special_sessions,
            calendar_years=calendar.get("calendar_years"),
            index_5m=index_intraday_5m, vix_5m=vix_intraday_5m,
            sector_5m_by_symbol=sector_intraday_5m,
        )
        # Gold Master v2.0 has no legacy absolute score floor. Every fully
        # validated candidate enters the centralized priority-ranked portfolio.
        baseline_signals = list(replay_at_70["signals"])
        replay = {
            **replay_at_70,
            "signals": baseline_signals,
            "diagnostics": {**replay_at_70["diagnostics"], "signals": len(baseline_signals),
                            },
        }
        _publish_partial_result(
            "point_in_time_replay",
            point_in_time_replay={
                "method": replay.get("method"),
                "diagnostics": replay.get("diagnostics", {}),
                "limitations": replay.get("limitations", []),
                "signal_count": len(replay.get("signals", [])),
                "signal_samples": replay.get("signals", [])[:50],
            },
        )
        _check_research_window()
        _update(stage="TRADE_SIMULATION", progress=86,
                detail="Simulating next-bar entries, costs, structural/trailing-stop and EOD exits")
        simulation_kwargs = historical_simulation_kwargs()
        # Let simulate_trades apply its own imported paper-policy slot and
        # daily-loss defaults. Passing a second snapshot of those same limits
        # can become stale across a module/config reload and fail the policy
        # consistency check before any replay trade is simulated.
        simulation_kwargs.pop("max_slots", None)
        simulation_kwargs.pop("max_daily_losses", None)
        backtest = simulate_trades(
            evaluation_candles_by_symbol, replay["signals"], **simulation_kwargs,
            fixed_cost="0", atr_candles_by_symbol=candles_by_symbol,
            holidays=nse_holidays, special_sessions=nse_special_sessions,
            calendar_years=calendar.get("calendar_years"),
        )
        _check_research_window()
        # Research-only analysis: consumes immutable entry-time snapshots and
        # completed net outcomes. It does not alter the replay trade set.
        try:
            backtest["trade_discriminator"] = analyze_single_best_discriminator(
                backtest.get("trades", [])
            )
        except Exception as discriminator_exc:
            backtest["trade_discriminator"] = {
                "status": "ANALYSIS_ERROR",
                "reason": f"{type(discriminator_exc).__name__}: {str(discriminator_exc)[:240]}",
                "minimum_trade_retention_pct": 80.0,
            }
        coverage_partial = bool(
            history_failures["daily"] or history_failures["intraday_5m"]
            or coverage_gap_symbols or intraday_5m_warmup_gap_symbols
            or replay.get("diagnostics", {}).get("symbols_skipped", {})
            or history_failures["index_intraday_5m"]
            or history_failures["sector_intraday_5m"]
            or index_intraday_coverage.get("missing_candles", 0) > 0
            or valid_intraday_symbols != len(symbols)
            or replay.get("diagnostics", {}).get("symbols_valid", 0) != len(symbols)
            or bool(replay.get("diagnostics", {}).get("rvol_unavailable_reasons"))
        )
        if coverage_partial:
            risk_adjusted = dict(backtest.get("risk_adjusted_metrics") or {})
            risk_adjusted.update({
                "status": "BLOCKED_INCOMPLETE_HISTORY",
                "sharpe_ratio": None,
                "sortino_ratio": None,
                "blocked_by_history_coverage": True,
                "warning": (
                    "Risk-adjusted ratios are withheld because one or more expected "
                    "symbols or market-context history series are incomplete."
                ),
            })
            backtest["risk_adjusted_metrics"] = risk_adjusted
        optional_stage_errors = {}
        try:
            regime = regime_breakdown(backtest.get("trades", []))
        except Exception as regime_exc:
            error = f"{type(regime_exc).__name__}: {str(regime_exc)[:240]}"
            optional_stage_errors["regime_breakdown"] = error
            regime = {"status": "ERROR", "error": error}
        try:
            per_symbol_performance = _aggregate_trades_by_symbol(
                backtest.get("trades", []), symbols,
                history_failures=history_failures,
                replay_diagnostics=replay.get("diagnostics", {}),
            )
        except Exception as symbol_summary_exc:
            error = f"{type(symbol_summary_exc).__name__}: {str(symbol_summary_exc)[:240]}"
            optional_stage_errors["per_symbol_performance"] = error
            per_symbol_performance = []
        backtest["per_symbol_performance"] = per_symbol_performance
        # Publish the primary replay immediately. Optional diagnostics must not
        # hide valid baseline trades/P&L if a sensitivity scenario fails.
        _publish_partial_result(
            "trade_simulation",
            backtest={
                **{key: value for key, value in backtest.items()
                   if key not in {"trades", "equity_curve"}},
                "trades": _dashboard_trade_rows(
                    backtest.get("trades", []), candles_by_symbol,
                    holidays=nse_holidays, special_sessions=nse_special_sessions,
                ),
                "per_symbol_performance": per_symbol_performance,
            },
            regime_breakdown=regime,
        )
        _check_research_window()
        try:
            strategy_diagnostics = run_strategy_diagnostics(
                evaluation_candles_by_symbol, baseline_signals, baseline_result=backtest,
                atr_candles_by_symbol=candles_by_symbol,
            )
        except _ResearchWindowClosed:
            raise
        except Exception as diagnostics_exc:
            strategy_diagnostics = {
                "status": "ERROR",
                "error": f"{type(diagnostics_exc).__name__}: {str(diagnostics_exc)[:240]}",
                "entry_authorized": False, "live_orders_enabled": False,
            }
        _publish_partial_result(
            "strategy_diagnostics",
            strategy_diagnostics=strategy_diagnostics,
        )
        _check_research_window()
        _update(stage="INDEPENDENT_STRATEGY_DISCOVERY", progress=90,
                detail="Exploring independent entry and exit strategy families on chronological data")
        strategy_discovery = None
        try:
            from services.strategy_discovery import discover_strategies
            def discovery_progress(info):
                _check_research_window()
                done = int(info.get("candidate_index", 0))
                total = max(1, int(info.get("candidates_total", 1)))
                _update(
                    stage="INDEPENDENT_STRATEGY_DISCOVERY",
                    progress=90 + int(min(1.0, done / total) * 2),
                    detail=info.get("detail") or "Evaluating independent strategy candidates",
                    discovery_candidate=info.get("candidate"),
                    discovery_candidates_completed=done,
                    discovery_candidates_total=total,
                )
            daily_symbols_valid = sum(
                _daily_history_is_ready(
                    value, as_of_date=local_date, holidays=nse_holidays,
                    special_sessions=nse_special_sessions,
                    minimum_sessions=GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                )
                for value in daily_by_symbol.values()
            )
            missing_or_invalid_symbols = sorted(
                set(history_failures["daily"])
                | set(history_failures["intraday_5m"])
                | set(coverage_gap_symbols)
                | {
                    symbol for symbol in symbols
                    if not candles_by_symbol.get(symbol)
                    or not _daily_history_is_ready(
                        daily_by_symbol.get(symbol, []),
                        as_of_date=local_date, holidays=nse_holidays,
                        special_sessions=nse_special_sessions,
                        minimum_sessions=GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                    )
                }
            )
            discovery_coverage_complete = (
                valid_intraday_symbols == len(symbols)
                and daily_symbols_valid == len(symbols)
                and not missing_or_invalid_symbols
            )
            strategy_discovery = discover_strategies(
                candles_by_symbol, master["tick_sizes"],
                simulation_kwargs=historical_simulation_kwargs(),
                progress_callback=discovery_progress,
                evaluation_session_dates=evaluation_session_dates,
                coverage_context={
                    "complete": discovery_coverage_complete,
                    "status": "COMPLETE" if discovery_coverage_complete else "PARTIAL",
                    "symbols_expected": len(symbols),
                    "symbols_with_valid_intraday": valid_intraday_symbols,
                    "symbols_with_valid_daily": daily_symbols_valid,
                    "symbols_missing_or_invalid": missing_or_invalid_symbols,
                },
            )
        except _ResearchWindowClosed:
            raise
        except Exception as discovery_exc:
            # Discovery is an optional research track. A candidate-search failure
            # must not erase a valid baseline replay or block scanner/paper work.
            strategy_discovery = {
                "status": "ERROR",
                "error": f"{type(discovery_exc).__name__}: {str(discovery_exc)[:240]}",
                "entry_authorized": False, "live_orders_enabled": False,
            }
        _publish_partial_result(
            "strategy_discovery",
            strategy_discovery=strategy_discovery,
        )
        _check_research_window()
        _update(stage="SENSITIVITY_AND_RECONCILIATION", progress=93,
                detail="Running score-threshold sensitivity and paper-ledger comparison")
        def sensitivity_progress(info):
            _check_research_window()
            threshold_index = int(info.get("threshold_index", 1))
            progress = 93 + int(min(1.0, max(0.0, (threshold_index - 1) / 3)) * 5)
            if info.get("threshold_results") is not None:
                _publish_partial_result(
                    "parameter_sensitivity",
                    parameter_sensitivity={
                        "baseline_threshold": str(BASELINE_SCORE_THRESHOLD),
                        "baseline_score_policy": HISTORICAL_SCORE_POLICY_LABEL,
                        "thresholds": info["threshold_results"],
                        "replay_passes": 1,
                        "signal_generation_passes": 1,
                        "portfolio_simulation_passes": len(SENSITIVITY_SCORE_THRESHOLDS),
                        "candidate_generation_score_floor": min(SENSITIVITY_SCORE_THRESHOLDS),
                        "status": "IN_PROGRESS",
                    },
                )
            _update(stage="SENSITIVITY_AND_RECONCILIATION", progress=progress,
                    detail=info.get("detail") or "Calculating score-threshold sensitivity",
                    sensitivity_threshold=info.get("threshold"),
                    sensitivity_threshold_index=threshold_index,
                    sensitivity_symbols_completed=info.get("symbols_completed", 0),
                    sensitivity_symbols_total=info.get("symbols_total", len(symbols)))

        try:
            sensitivity = parameter_sensitivity(
                candles_by_symbol, daily_by_symbol, master["tick_sizes"], index_daily,
                progress_callback=sensitivity_progress,
                atr_candles_by_symbol=candles_by_symbol,
                evaluation_candles_by_symbol=evaluation_candles_by_symbol,
                index_5m=index_intraday_5m, vix_5m=vix_intraday_5m,
                evaluation_session_dates=evaluation_session_dates,
                holidays=nse_holidays, special_sessions=nse_special_sessions,
                calendar_years=calendar.get("calendar_years"),
            )
            _publish_partial_result(
                "parameter_sensitivity",
                parameter_sensitivity={**sensitivity, "status": (
                    "NOT_APPLICABLE_GOLD_MASTER_V2"
                    if sensitivity.get("status", "").startswith("NOT_APPLICABLE_GOLD_MASTER_V2")
                    else "COMPLETE"
                )},
            )
            threshold_runs = sensitivity.get("thresholds") or {}
            # Compare candidates against the actual regime-adaptive baseline portfolio,
            # not the static score-75 sensitivity run.
            baseline_closed_rows = list(backtest.get("trades") or [])
            baseline_realised_r = [
                Decimal(str(row["realised_r"])) for row in baseline_closed_rows
                if row.get("realised_r") is not None
            ]
            baseline_threshold = {
                "closed_trades": backtest.get("closed_trades", len(baseline_closed_rows)),
                "win_rate_pct": backtest.get("win_rate_pct"),
                "average_net_r": (
                    str(sum(baseline_realised_r, Decimal(0)) / Decimal(len(baseline_realised_r)))
                    if baseline_realised_r else None
                ),
                "ending_equity": backtest.get("ending_equity"),
                "max_drawdown_pct": backtest.get("max_drawdown_pct"),
                "basis": ("GOLD_MASTER_V2_FIXED_PRIORITY_BASELINE_SIMULATION"
                          if sensitivity.get("status", "").startswith("NOT_APPLICABLE_GOLD_MASTER_V2")
                          else f"ACTUAL_ADAPTIVE_{HISTORICAL_SCORE_POLICY_LABEL}_BASELINE_SIMULATION"),
            }
            baseline_avg_r = baseline_threshold.get("average_net_r")
            baseline_win_rate = baseline_threshold.get("win_rate_pct")
            comparable = [
                (threshold, row) for threshold, row in threshold_runs.items()
                if int(row.get("closed_trades") or 0) >= MINIMUM_SENSITIVITY_COMPARISON_TRADES
                and row.get("average_net_r") is not None
                and row.get("win_rate_pct") is not None
                and baseline_avg_r is not None and baseline_win_rate is not None
                and Decimal(str(row["average_net_r"])) > Decimal(str(baseline_avg_r))
                and Decimal(str(row["win_rate_pct"])) > Decimal(str(baseline_win_rate))
            ]
            comparable.sort(
                key=lambda item: Decimal(str(item[1]["average_net_r"])),
                reverse=True,
            )
            best_threshold, best_threshold_metrics = comparable[0] if comparable else (None, None)
            existing_strategy_enhancement = {
                "status": ("NOT_APPLICABLE_GOLD_MASTER_V2"
                           if sensitivity.get("status", "").startswith("NOT_APPLICABLE_GOLD_MASTER_V2")
                           else "EXPLORATORY_ONLY" if best_threshold else "INSUFFICIENT_SAMPLE"),
                "baseline_threshold": ("NOT_USED_GOLD_MASTER_V2"
                                       if sensitivity.get("status", "").startswith("NOT_APPLICABLE_GOLD_MASTER_V2")
                                       else HISTORICAL_SCORE_POLICY_LABEL),
                "baseline": baseline_threshold,
                "candidate_threshold": best_threshold,
                "candidate": best_threshold_metrics,
                "win_rate_delta_percentage_points": (
                    str(Decimal(str(best_threshold_metrics.get("win_rate_pct") or 0))
                        - Decimal(str(baseline_win_rate or 0)))
                    if best_threshold_metrics and baseline_win_rate is not None
                    and best_threshold_metrics.get("win_rate_pct") is not None else None
                ),
                "average_net_r_delta": (
                    str(Decimal(str(best_threshold_metrics.get("average_net_r") or 0))
                        - Decimal(str(baseline_avg_r or 0)))
                    if best_threshold_metrics and baseline_avg_r is not None else None
                ),
                "warning": (
                    "Gold Master v2.0 uses a fixed rule set and priority ranking; absolute score-threshold variants are not applicable."
                    if sensitivity.get("status", "").startswith("NOT_APPLICABLE_GOLD_MASTER_V2")
                    else "Threshold variants use the same historical sample as the baseline. This is a diagnostic lead only, not an out-of-sample improvement or an adoption recommendation."
                ),
            }
            _publish_partial_result(
                "existing_strategy_enhancement",
                existing_strategy_enhancement=existing_strategy_enhancement,
            )
        except _ResearchWindowClosed:
            raise
        except Exception as sensitivity_exc:
            error = f"{type(sensitivity_exc).__name__}: {str(sensitivity_exc)[:240]}"
            optional_stage_errors["parameter_sensitivity"] = error
            sensitivity = {
                "baseline_threshold": str(BASELINE_SCORE_THRESHOLD),
                "baseline_score_policy": HISTORICAL_SCORE_POLICY_LABEL,
                "thresholds": {},
                "replay_passes": 1,
                "status": "ERROR",
                "history_coverage_status": "PARTIAL" if coverage_partial else "UNKNOWN",
                "warning": "Optional score-threshold sensitivity failed; the published baseline simulation remains available. " + error,
            }
            existing_strategy_enhancement = {
                "status": "BLOCKED_SENSITIVITY_ERROR",
                "baseline_threshold": str(BASELINE_SCORE_THRESHOLD),
                "error": error,
            }
            _publish_partial_result("parameter_sensitivity", parameter_sensitivity=sensitivity)
            _publish_partial_result(
                "existing_strategy_enhancement",
                existing_strategy_enhancement=existing_strategy_enhancement,
            )
        # Reconcile each replay entry against contemporaneous scanner-cycle journal evidence.
        # Absence of a detailed cycle/outcome is reported as unknown, never as NO_SIGNAL.
        try:
            from core.database import connect
            import json
            trades_for_reconciliation = backtest.get("trades", [])
            scanner_events = []
            signal_timestamps = [
                int(row.get("timestamp") or 0) for row in replay.get("signals", [])
                if int(row.get("timestamp") or 0) > 0
            ]
            journal_rows = []
            if signal_timestamps:
                # Scanner evidence is only meaningful near the replay signal dates.
                # Expand the UTC date bounds by one day to tolerate IST/UTC rollover.
                journal_start = (
                    datetime.fromtimestamp(min(signal_timestamps), timezone.utc) - timedelta(days=1)
                ).date().isoformat()
                journal_end = (
                    datetime.fromtimestamp(max(signal_timestamps), timezone.utc) + timedelta(days=1)
                ).date().isoformat()
                with connect() as db:
                    journal_rows = db.execute(
                        "SELECT event_type, payload, created_at FROM journal "
                        "WHERE event_type IN ("
                        "'STRATEGY_SCAN_CYCLE','STRATEGY_SCAN_DECISION',"
                        "'MISSED_TRADE_PROTECTION_CYCLE'"
                        ") AND substr(created_at,1,10) BETWEEN ? AND ? ORDER BY seq",
                        (journal_start, journal_end),
                    ).fetchall()
            for journal_row in journal_rows:
                _check_research_window()
                try:
                    payload = json.loads(journal_row["payload"])
                except (TypeError, ValueError):
                    continue
                scanner_events.append({"event_type": journal_row["event_type"],
                                       "created_at": journal_row["created_at"], **payload})
            candidates_by_symbol = {}
            for event in scanner_events:
                if event.get("event_type") in {
                    "STRATEGY_SCAN_CYCLE", "MISSED_TRADE_PROTECTION_CYCLE"
                }:
                    outcomes = event.get("outcomes") or event.get("scanner_outcomes") or []
                    for outcome in outcomes:
                        if not isinstance(outcome, dict):
                            continue
                        symbol_key = str(outcome.get("symbol") or "").upper()
                        candidates_by_symbol.setdefault(symbol_key, []).append({
                            **outcome,
                            "scan_started_at": event.get("scan_started_at"),
                            "scan_completed_at": event.get("scan_completed_at"),
                            "created_at": event.get("created_at"),
                            "event_type": event.get("event_type"),
                        })
                else:
                    symbol_key = str(event.get("symbol") or "").upper()
                    candidates_by_symbol.setdefault(symbol_key, []).append(event)
            reconciliation = []
            for trade in trades_for_reconciliation:
                _check_research_window()
                symbol = str(trade.get("symbol") or "").upper()
                side = str(trade.get("side") or "").upper()
                signal_ts = int(trade.get("signal_timestamp") or 0)
                candidates = candidates_by_symbol.get(symbol, [])
                def observed_stamp(row, key):
                    try:
                        return normalize_epoch_seconds(row.get(key))
                    except (TypeError, ValueError, OverflowError):
                        return None

                def contemporaneous(row):
                    stamps = [observed_stamp(row, key) for key in
                              ("trigger_bar_timestamp", "scan_observed_bar_timestamp")]
                    if any(stamp is not None for stamp in stamps):
                        return any(stamp is not None and
                                   abs(stamp - signal_ts) <= FIFTEEN_MINUTE_INTERVAL_SECONDS
                                   for stamp in stamps)
                    raw_time = row.get("scan_started_at") or row.get("scan_completed_at") or row.get("created_at")
                    try:
                        scan_time = datetime.fromisoformat(str(raw_time).replace("Z", "+00:00"))
                        if scan_time.tzinfo is None:
                            scan_time = scan_time.replace(tzinfo=timezone.utc)
                        return abs(scan_time.timestamp() - (signal_ts + FIVE_MINUTE_INTERVAL_SECONDS)) <= FIVE_MINUTE_INTERVAL_SECONDS * 2
                    except (TypeError, ValueError, OverflowError):
                        return False

                candidates = [row for row in candidates if contemporaneous(row)]
                exact = [row for row in candidates
                         if observed_stamp(row, "trigger_bar_timestamp") == signal_ts
                         and str(row.get("side") or "").upper() == side]
                nearby = [row for row in candidates
                          if str(row.get("side") or "").upper() == side
                          and any(stamp is not None and abs(stamp - signal_ts) <= FIFTEEN_MINUTE_INTERVAL_SECONDS
                                  for stamp in (observed_stamp(row, "trigger_bar_timestamp"),
                                                observed_stamp(row, "scan_observed_bar_timestamp")))
                          and observed_stamp(row, "trigger_bar_timestamp") != signal_ts]
                if exact:
                    evidence = exact[-1]
                    status = "EXACT_TRIGGER_RECORDED"
                    reason = evidence.get("reason") or evidence.get("status") or "SCANNER_RECORDED_TRIGGER"
                elif nearby:
                    evidence = min(
                        nearby,
                        key=lambda row: min(abs(stamp - signal_ts) for stamp in (
                            observed_stamp(row, "trigger_bar_timestamp"),
                            observed_stamp(row, "scan_observed_bar_timestamp")
                        ) if stamp is not None),
                    )
                    status = "NEARBY_SCAN_NO_EXACT_TRIGGER"
                    reason = evidence.get("reason") or evidence.get("status") or "DIFFERENT_TRIGGER_TIMESTAMP"
                elif candidates:
                    evidence = candidates[-1]
                    status = "SYMBOL_SCANNED_NO_MATCHING_TRIGGER"
                    reason = evidence.get("reason") or evidence.get("status") or "NO_MATCHING_TRIGGER_RECORDED"
                else:
                    evidence = None
                    status = "NO_RECORDED_SCANNER_EVIDENCE"
                    reason = "NO_DETAILED_SYMBOL_DECISION_IN_JOURNAL"
                reconciliation.append({
                    "symbol": symbol, "side": side, "signal_timestamp": signal_ts,
                    "entry_timestamp": trade.get("entry_timestamp"),
                    "exit_timestamp": trade.get("exit_timestamp"),
                    "trade_result": trade.get("exit_reason"), "net_pnl": trade.get("net_pnl"),
                    "scanner_status": status, "scanner_reason": reason,
                    "scanner_evidence": evidence,
                    "entry_authorized": False, "live_orders_enabled": False,
                })
            scanner_reconciliation = {
                "status": "COMPLETE" if reconciliation else "NO_CLOSED_TRADES",
                "trades_checked": len(reconciliation),
                "exact_trigger_matches": sum(x["scanner_status"] == "EXACT_TRIGGER_RECORDED" for x in reconciliation),
                "nearby_scan_matches": sum(x["scanner_status"] == "NEARBY_SCAN_NO_EXACT_TRIGGER" for x in reconciliation),
                "without_recorded_evidence": sum(x["scanner_status"] == "NO_RECORDED_SCANNER_EVIDENCE" for x in reconciliation),
                "symbol_scanned_no_matching_trigger": sum(x["scanner_status"] == "SYMBOL_SCANNED_NO_MATCHING_TRIGGER" for x in reconciliation),
                "trades": reconciliation,
                "warning": "Scanner journal evidence is observational. Missing historical records are UNKNOWN, not proof the scanner failed. Development versions and configuration may differ from the replay.",
            }
        except _ResearchWindowClosed:
            raise
        except Exception as scanner_exc:
            error = f"{type(scanner_exc).__name__}: {str(scanner_exc)[:240]}"
            optional_stage_errors["scanner_reconciliation"] = error
            scanner_reconciliation = {
                "status": "ERROR",
                "trades_checked": 0,
                "trades": [],
                "error": error,
                "warning": "Optional scanner-journal reconciliation failed; the baseline replay trade results are unchanged.",
            }
        try:
            paper_compare = compare_paper_to_backtest(positions(), backtest.get("trades", []))
        except Exception as paper_compare_exc:
            error = f"{type(paper_compare_exc).__name__}: {str(paper_compare_exc)[:240]}"
            optional_stage_errors["paper_comparison"] = error
            paper_compare = {
                "status": "ERROR", "paper_closed_trades": 0, "matched": 0,
                "unmatched_paper_trades": 0, "matches": [], "error": error,
            }
        _publish_partial_result(
            "scanner_reconciliation",
            scanner_reconciliation=scanner_reconciliation,
            paper_comparison=paper_compare,
        )
        replay_skipped_symbols = replay.get("diagnostics", {}).get("symbols_skipped", {})
        sensitivity["history_coverage_status"] = "PARTIAL" if coverage_partial else "COMPLETE"
        if coverage_partial:
            sensitivity["warning"] += (
                " This sensitivity is calculated on an incomplete symbol/history subset and is descriptive only."
            )
        _check_research_window()
        _update(symbols_loaded=replay.get("diagnostics", {}).get("symbols_valid", 0),
                symbols_expected=len(symbols))
        result = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "started_at": run_started_at,
            "code_provenance": code_provenance,
            "exchange_calendar": {
                "exchange": "NSE",
                "segment": "CM",
                "calendar_years": calendar.get("calendar_years", []),
                "required_calendar_years": calendar.get("required_calendar_years", []),
                "calendar_sources": calendar.get("calendar_sources", {}),
                "refresh": {
                    "current_year": calendar.get("initial_refresh", {}),
                    "missing_years": calendar.get("refresh", {}),
                },
                "special_sessions": {
                    day: {
                        "session": item.get("session"),
                        "status": item.get("status"),
                        "source": item.get("source"),
                    }
                    for day, item in nse_special_sessions.items()
                },
                "coverage_start": required_calendar_start_date.isoformat(),
                "coverage_end": evaluation_end_date.isoformat(),
            },
            "requested_period": period,
            "replay_period": {
                "key": period,
                "label": (
                    f"{period} · " + ", ".join(selected_months)
                    if selected_months else
                    {"1M": "1 month", "3M": "3 months", "6M": "6 months", "1Y": "1 year"}[period]
                ),
                "selected_months": selected_months,
                "start_date": history_start_date.isoformat(),
                "end_date": evaluation_end_date.isoformat(),
                "requested_calendar_days": requested_calendar_days,
                "daily_warmup_start": daily_history_start_date.isoformat(),
                "intraday_5m_warmup_start": intraday_history_start_date.isoformat(),
                "intraday_5m_warmup_end": (history_start_date - timedelta(days=1)).isoformat(),
                "intraday_5m_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
                "intraday_rvol_reference_sessions_required": TIME_OF_DAY_RVOL_SESSIONS,
                "minimum_nifty_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
                "intraday_5m_request_start": intraday_history_start_date.isoformat(),
            },
            "universe": symbols,
            "intraday_session_filter": candle_session_diagnostics,
            "history_coverage": {
                "symbols_expected": len(symbols),
                "daily_symbols_loaded": sum(
                    daily_coverage_by_symbol.get(symbol, {}).get("status") == "COMPLETE"
                    and daily_coverage_by_symbol.get(symbol, {}).get("prior_warmup_sessions_ready", False)
                    and symbol not in history_failures["daily"]
                    for symbol in symbols
                ),
                "intraday_5m_symbols_loaded": intraday_symbols_with_data,
                "intraday_5m_symbols_replay_eligible": valid_intraday_symbols,
                "symbols_skipped_by_replay": replay.get("diagnostics", {}).get("symbols_skipped", {}),
                "daily_required_sessions": GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                "requested_period": period,
                "requested_period_start": history_start_date.isoformat(),
                "requested_period_end": evaluation_end_date.isoformat(),
                "requested_calendar_days": requested_calendar_days,
                "daily_warmup_start": daily_history_start_date.isoformat(),
                "intraday_5m_warmup_start": intraday_history_start_date.isoformat(),
                "intraday_5m_warmup_end": (history_start_date - timedelta(days=1)).isoformat(),
                "intraday_5m_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
                "intraday_rvol_reference_sessions_required": TIME_OF_DAY_RVOL_SESSIONS,
                "minimum_nifty_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
                "intraday_5m_request_start": intraday_history_start_date.isoformat(),
                "daily_history_coverage_status": "COMPLETE" if not history_failures["daily"] else "PARTIAL",
                "daily_history_coverage_by_symbol": daily_coverage_by_symbol,
                "daily_warmup_sessions_required": GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS,
                "provider_chunk_policy": {
                    "intraday_max_calendar_day_span": FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
                    "daily_max_calendar_day_span": FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS,
                    "intraday_resolution": "5m",
                    "intraday_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
                    "no_synthetic_candle_fill": True,
                },
                "history_request_calendar_days": requested_calendar_days,
                "intraday_5m_coverage_start": history_start_date.isoformat(),
                "intraday_5m_coverage_end": evaluation_end_date.isoformat(),
                "evaluation_session_days": len(evaluation_sessions),
                "selected_months": selected_months,
                "evaluation_session_policy": (
                    "ONLY_OPERATOR_SELECTED_CALENDAR_MONTHS" if selected_months
                    else "ALL_NSE_SESSIONS_IN_SELECTED_REPLAY_PERIOD"
                ),
                "evaluation_session_start": evaluation_sessions[0].isoformat(),
                "evaluation_session_end": evaluation_sessions[-1].isoformat(),
                "nifty_daily_context_status": ("COMPLETE" if index_daily_coverage.get("status") == "COMPLETE" and index_prior_daily_ready and "NSE:NIFTY50-INDEX" not in history_failures["daily"] else "PARTIAL"),
                "nifty_daily_sessions_available": len(index_daily),
                "nifty_intraday_5m_rows": len(index_intraday_5m),
                "nifty_intraday_5m_status": "AVAILABLE" if index_intraday_5m else "UNAVAILABLE",
                "india_vix_intraday_5m_rows": len(vix_intraday_5m),
                "india_vix_intraday_5m_status": "AVAILABLE" if vix_intraday_5m else "UNAVAILABLE",
                "nifty_intraday_5m_coverage": index_intraday_coverage,
                "nifty_intraday_5m_warmup_coverage": index_intraday_warmup_coverage,
                "india_vix_intraday_5m_coverage": vix_intraday_coverage,
                "historical_market_context": replay.get("diagnostics", {}).get("historical_market_context"),
                "index_intraday_5m_failures": history_failures["index_intraday_5m"],
                "vix_intraday_5m_failures": history_failures["vix_intraday_5m"],
                "intraday_5m_by_symbol": intraday_5m_coverage,
                "intraday_5m_gap_symbols": coverage_gap_symbols,
                "intraday_5m_warmup_by_symbol": intraday_5m_warmup_coverage,
                "intraday_5m_warmup_gap_symbols": intraday_5m_warmup_gap_symbols,
                "intraday_5m_expected_candles": sum(x["expected_candles"] for x in intraday_5m_coverage.values()),
                "intraday_5m_observed_candles": sum(x["observed_candles"] for x in intraday_5m_coverage.values()),
                "intraday_5m_missing_candles": sum(x["missing_candles"] for x in intraday_5m_coverage.values()),
                "rvol_unavailable_reasons": dict(replay.get("diagnostics", {}).get("rvol_unavailable_reasons", {})),
                "intraday_5m_coverage_status": ("PARTIAL" if history_failures["intraday_5m"] else
                                                "GAPS_DETECTED" if coverage_gap_symbols or intraday_5m_warmup_gap_symbols else "COMPLETE"),
                "daily_failures": history_failures["daily"],
                "intraday_5m_failures": history_failures["intraday_5m"],
                "integrity_diagnostics": history_integrity,
                "intraday_5m_cache_policy": "VALIDATED_CACHE_READS_AND_SINGLE_FLIGHT; COMPLETE_5M_RESPONSES_CACHED; INCOMPLETE_5M_RESPONSES_NOT_CACHED; TARGETED_7_DAY_GAP_RECOVERY",
                "duplicate_rows_collapsed": sum(
                    int(item.get("duplicate_rows_collapsed") or 0)
                    for group in history_integrity.values() for item in group.values()
                ),
                "duplicate_diagnostics_complete": (
                    all(symbol in history_integrity["daily"] and
                        history_integrity["daily"][symbol].get("duplicate_rows_collapsed") is not None
                        for symbol in symbols)
                    and all(symbol in history_integrity["intraday_5m"] and
                            history_integrity["intraday_5m"][symbol].get("duplicate_rows_collapsed") is not None
                            for symbol in symbols)
                    and history_integrity["index_daily"].get("NSE:NIFTY50-INDEX", {}).get(
                        "duplicate_rows_collapsed"
                    ) is not None
                    and history_integrity["index_intraday_5m"].get("NSE:NIFTY50-INDEX", {}).get(
                        "duplicate_rows_collapsed"
                    ) is not None
                ),
                "status": ("PARTIAL" if (
                               history_failures["daily"] or history_failures["intraday_5m"]
                               or history_failures["index_intraday_5m"]
                               or history_failures["sector_intraday_5m"]
                               or index_intraday_coverage.get("missing_candles", 0) > 0
                               or index_intraday_warmup_coverage.get("missing_candles", 0) > 0
                               or coverage_gap_symbols or intraday_5m_warmup_gap_symbols
                               or replay.get("diagnostics", {}).get("symbols_skipped")
                               or replay.get("diagnostics", {}).get("symbols_valid", 0) != len(symbols)
                               or bool(replay.get("diagnostics", {}).get("rvol_unavailable_reasons"))
                           ) else "COMPLETE"),
            },
            "point_in_time_replay": replay,
            "backtest": backtest,
            "risk_configuration": {
                **{
                    key: value for key, value in historical_simulation_kwargs().items()
                    if key not in {"slippage_per_share", "cash_utilization_cap", "max_participation_pct", "max_daily_losses", "daily_loss_limit_pct"}
                },
                "effective_execution_cost_model": "GOLD_MASTER_V2_ROUND_TRIP_COST_MODEL",
                "generic_slippage_setting_applied": False,
                "generic_cash_utilization_cap_applied": False,
                "generic_participation_cap_applied": False,
                "legacy_generic_settings_not_applied": {
                    key: historical_simulation_kwargs()[key]
                    for key in ("slippage_per_share", "cash_utilization_cap", "max_participation_pct", "max_daily_losses", "daily_loss_limit_pct")
                },
            },
            "historical_policy": historical_policy_snapshot(),
            "parity_assessment": {
                "strategy_decisions": "RECONSTRUCTED_WITH_HISTORICAL_CANDLE_INPUTS_AND_INDEPENDENT_SETUP_VALIDATION",
                "market_regime": "GOLD_MASTER_V2_NIFTY_VWAP_5M_ADX_ATR_ER_AND_COMPLETED_15M_EMA20_EMA50",
                "adaptive_score": "NOT_APPLIED_FIXED_GOLD_MASTER_V2_RULES",
                "candidate_order": "ABS_INTRADAY_ALPHA_TIMES_RVOL_THEN_SYMBOL",
                "spread_score_basis": "NOT_APPLICABLE_NO_SPREAD_SCORE_IN_GOLD_MASTER_V2",
                "entry_authority": "NOT_RECONSTRUCTED",
                "risk_governance_basis": "SIMULATED_FROM_CONFIGURED_STARTING_EQUITY_WITHIN_REPLAY_RANGE",
                "execution": "OHLC_SIMULATION_NOT_LIVE_QUOTE_EXECUTION",
                "unavailable_historical_evidence": [
                    "ARCHIVED_BID_ASK_AND_MARKET_DEPTH",
                    "QUOTE_FRESHNESS_AND_TICK_BY_TICK_LTP",
                    "LIVE_CANDLE_STORE_GENERATION_AND_PUBLICATION_STATE",
                    "HISTORICAL_CLOCK_SYNC_AND_TRANSPORT_HEALTH",
                    "HISTORICAL_JOURNAL_KILL_SWITCH_AND_SECURITY_MASTER_STATE",
                    "HISTORICAL_GUARDIAN_READINESS_AND_BROKER_STATE",
                    "QUEUE_POSITION_PARTIAL_FILLS_AND_ACTUAL_EXECUTION_SLIPPAGE",
                    "MANUAL_OR_EXTERNAL_ACCOUNT_POSITIONS",
                    "ACCOUNT_HIGH_WATER_MARK_BEFORE_REPLAY_START",
                    "PRE_REPLAY_WEEKLY_AND_CONSECUTIVE_LOSS_STATE",
                ],
            },
            "strategy_diagnostics": strategy_diagnostics,
            "regime_breakdown": regime,
            "parameter_sensitivity": sensitivity,
            "existing_strategy_enhancement": existing_strategy_enhancement,
            "strategy_discovery": strategy_discovery,
            "paper_comparison": paper_compare,
            "scanner_reconciliation": scanner_reconciliation,
            "optional_stage_errors": dict(optional_stage_errors),
            "walk_forward": {
                "status": "BLOCKED_INCOMPLETE_HISTORY" if coverage_partial else "INSUFFICIENT_SAMPLE",
                "trades_available": len(backtest.get("trades", [])),
                "minimum_required": MINIMUM_WALK_FORWARD_TRADES,
                "reason": (
                    "Walk-forward validation is blocked because one or more symbols or history windows failed coverage."
                    if coverage_partial else
                    f"Three chronological development folds plus a locked {str(WALK_FORWARD_HOLDOUT_FRACTION)} holdout require at least {MINIMUM_WALK_FORWARD_TRADES} closed replay trades."
                ),
            },
            "entry_authorized": False, "live_orders_enabled": False,
            "research_warning": (
                "Historical strategy decisions are reconstructed from completed candle evidence; exact live execution and authority parity are unavailable from OHLC history. "
                "Gold Master v2.0 market regime uses NIFTY VWAP, 15m EMA20/EMA50 alignment, 5m ADX/ATR/ER and VWAP-cross controls; VIX and breadth are not entry gates in this strategy. "
                "Historical spread/depth and executable quote data are unavailable. Gold Master v2.0 disables the separate generic per-share slippage setting and applies its explicit ₹0.10/share execution buffer within the round-trip cost model, alongside statutory charges; actual execution friction may differ. "
                "No live or paper orders are created by this workflow."
            ),
        }
        trades = backtest.get("trades", [])
        from services.validation import validate_outcomes
        r_multiples = []
        invalid_realised_r_count = 0
        for trade in trades:
            raw_r = trade.get("realised_r")
            if raw_r is None:
                continue
            try:
                parsed_r = Decimal(str(raw_r))
                if not parsed_r.is_finite():
                    invalid_realised_r_count += 1
                    continue
                r_multiples.append(str(parsed_r))
            except (TypeError, ValueError, ArithmeticError):
                invalid_realised_r_count += 1
        missing_realised_r_count = len(trades) - len(r_multiples) - invalid_realised_r_count
        try:
            result["outcome_validation"] = (
                {"status": "BLOCKED_INCOMPLETE_HISTORY", "trades": len(r_multiples),
                 "reason": "Outcome inference is blocked because the replay did not have complete symbol and history coverage.",
                 "warning": "No bootstrap confidence interval or expected-shortfall inference is presented for incomplete history."}
                if coverage_partial else
                {"status": "BLOCKED_INVALID_R_DATA", "trades": len(r_multiples),
                 "closed_trades": len(trades), "invalid_realised_r": invalid_realised_r_count,
                 "warning": "Outcome inference is blocked because one or more closed trades have invalid realised-R values."}
                if invalid_realised_r_count else
                {"status": "BLOCKED_INCOMPLETE_R_COVERAGE", "trades": len(r_multiples),
                 "closed_trades": len(trades), "missing_realised_r": missing_realised_r_count,
                 "warning": "Outcome inference is blocked because not every closed trade has realised-R evidence."}
                if missing_realised_r_count else
                validate_outcomes(r_multiples, bootstrap_samples=OUTCOME_BOOTSTRAP_SAMPLES)
                if len(r_multiples) >= MINIMUM_OUTCOME_SAMPLE_TRADES else {
                    "status": "INSUFFICIENT_SAMPLE", "trades": len(r_multiples),
                    "minimum_required": MINIMUM_OUTCOME_SAMPLE_TRADES,
                }
            )
        except Exception as outcome_exc:
            error = f"{type(outcome_exc).__name__}: {str(outcome_exc)[:240]}"
            optional_stage_errors["outcome_validation"] = error
            result["outcome_validation"] = {
                "status": "ERROR", "trades": len(r_multiples), "error": error,
                "warning": "Optional outcome bootstrap/robustness calculation failed; baseline trade simulation remains valid.",
            }
        if not coverage_partial and (invalid_realised_r_count or missing_realised_r_count):
            result["walk_forward"] = {
                "status": "BLOCKED_INVALID_R_DATA" if invalid_realised_r_count else "BLOCKED_INCOMPLETE_R_COVERAGE",
                "trades_available": len(r_multiples), "closed_trades": len(trades),
                "reason": "Chronological validation requires finite realised-R evidence for every closed trade.",
            }
        elif len(r_multiples) >= MINIMUM_WALK_FORWARD_TRADES and not coverage_partial:
            try:
                from services.walk_forward import chronological_validation
                wf_rows = [{
                    "timestamp": x.get("exit_timestamp"),
                    "entry_timestamp": x.get("entry_timestamp"),
                    "r_multiple": str(x.get("realised_r")),
                } for x in trades]
                result["walk_forward"] = chronological_validation(
                    wf_rows, folds=WALK_FORWARD_FOLDS,
                    holdout_fraction=str(WALK_FORWARD_HOLDOUT_FRACTION),
                    embargo_trades=WALK_FORWARD_EMBARGO_TRADES,
                )
            except Exception as walk_forward_exc:
                error = f"{type(walk_forward_exc).__name__}: {str(walk_forward_exc)[:240]}"
                optional_stage_errors["walk_forward"] = error
                result["walk_forward"] = {
                    "status": "ERROR", "trades_available": len(r_multiples),
                    "error": error,
                }
        _check_research_window()
        try:
            from core.journal import append_event
            journal = append_event("HISTORICAL_VALIDATION_COMPLETED", {
                "created_at": result["created_at"],
                "signals": len(replay["signals"]),
                "closed_trades": backtest.get("closed_trades", 0),
                "entry_authorized": False, "live_orders_enabled": False,
                "method": replay["method"],
            })
            result["journal_persisted"] = bool(journal.get("event_id"))
        except Exception as journal_exc:
            error = f"{type(journal_exc).__name__}: {str(journal_exc)[:240]}"
            optional_stage_errors["completion_journal"] = error
            result["journal_persisted"] = False
            result["journal_error"] = error
        # Include failures from late optional robustness/journal steps as well.
        result["optional_stage_errors"] = dict(optional_stage_errors)
        # Keep the status API compact: raw candle arrays and full equity curves
        # are omitted; a selected closed-trade ledger is rendered by the dashboard.
        result["point_in_time_replay"] = {
            "method": replay.get("method"),
            "diagnostics": replay.get("diagnostics", {}),
            "limitations": replay.get("limitations", []),
            "signal_count": len(replay.get("signals", [])),
            "signal_samples": replay.get("signals", [])[:50],
            "entry_authorized": False, "live_orders_enabled": False,
        }
        result["backtest"] = {
            **{
                key: value for key, value in backtest.items()
                if key not in {"trades", "equity_curve"}
            },
            "trades": _dashboard_trade_rows(
                    backtest.get("trades", []), candles_by_symbol,
                    holidays=nse_holidays, special_sessions=nse_special_sessions,
                ),
            "per_symbol_performance": per_symbol_performance,
        }
        result["per_symbol_performance"] = per_symbol_performance
        result["research_warning"] += (
            " HISTORY COVERAGE IS PARTIAL: one or more FYERS symbol series failed validation or retrieval; "
            "those symbol or market-context series were excluded rather than repaired. Review history_coverage before interpreting metrics."
            if (history_failures["daily"] or history_failures["intraday_5m"] or history_failures["index_intraday_5m"] or history_failures["sector_intraday_5m"] or index_intraday_coverage.get("missing_candles", 0) > 0) else ""
        )
        if coverage_gap_symbols or intraday_5m_warmup_gap_symbols:
            result["research_warning"] += (
                " 5M CANDLE GAPS DETECTED: affected symbols were quarantined from replay; "
                "evaluation and indicator-warm-up coverage are reported separately. "
                "No candles were synthesized; complete-history peers were replayed independently."
            )
        if replay_skipped_symbols:
            result["research_warning"] += (
                " REPLAY SYMBOLS SKIPPED: see history_coverage.symbols_skipped_by_replay; "
                "the overall result is PARTIAL and must not be interpreted as full-universe validation."
            )
        result["available_sections"] = [
            "history_loading", "history_coverage", "point_in_time_replay",
            "trade_simulation", "strategy_diagnostics", "strategy_discovery", "parameter_sensitivity",
            "existing_strategy_enhancement", "scanner_reconciliation",
        ]
        # Publication completeness and data-coverage quality are separate states.
        # A completed PARTIAL-coverage report is final, not an in-progress report.
        result["is_partial"] = False
        result["coverage_partial"] = bool(coverage_partial)
        result["durable_persistence_status"] = "PERSISTED"
        try:
            saved_state = {
                "status": "PARTIAL" if coverage_partial else "COMPLETE",
                "started_at": result.get("started_at"),
                "completed_at": datetime.now(timezone.utc).isoformat(),
                "symbols_loaded": _STATE.get("symbols_loaded", 0),
                "symbols_expected": len(symbols),
                "requested_period": period,
                "requested_months": selected_months,
                "result": result,
            }
            from core.database import connect
            with connect() as db:
                db.execute(
                    "INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                    (_PERSISTED_REPORT_KEY, json.dumps(saved_state, default=str, separators=(",", ":"))),
                )
        except Exception as persistence_exc:
            result["durable_persistence_status"] = "FAILED"
            result["durable_persistence_error"] = (
                f"{type(persistence_exc).__name__}: {str(persistence_exc)[:240]}"
            )
        _update(status="PARTIAL" if coverage_partial else "COMPLETE", progress=100,
                stage="PARTIAL" if coverage_partial else "COMPLETE",
                completed_at=datetime.now(timezone.utc).isoformat(),
                detail=("Historical validation completed with incomplete history coverage"
                        if coverage_partial else "Historical validation completed"),
                result=result, last_error=None)
    except _ResearchWindowClosed:
        _update(status="QUEUED_FOR_SAFE_WINDOW", stage="PAUSED_FOR_SHUTDOWN",
                completed_at=None, detail="Research paused for application shutdown; the queued job can resume after restart.",
                entry_authorized=False, live_orders_enabled=False)
    except Exception as exc:
        failed_stage = snapshot().get("stage") or "UNKNOWN"
        error_detail = f"{type(exc).__name__}: {str(exc)[:500]}"
        _update(status="ERROR", stage="ERROR", failed_stage=failed_stage,
                failed_at=datetime.now(timezone.utc).isoformat(),
                completed_at=datetime.now(timezone.utc).isoformat(),
                last_error=error_detail,
                detail=(f"Historical validation failed during {failed_stage}: "
                        f"{error_detail}. No execution was attempted."))


def _start_now():
    """Start historical replay independently of the NSE market-hours window."""
    global _THREAD
    with _LOCK:
        if _THREAD and _THREAD.is_alive():
            return {"status": _STATE["status"], "message": "Historical validation is already active."}
        period = str(_STATE.get("requested_period") or DEFAULT_HISTORICAL_REPLAY_PERIOD).upper()
        if period not in HISTORICAL_REPLAY_PERIOD_MONTHS:
            period = DEFAULT_HISTORICAL_REPLAY_PERIOD
        _STATE.update(
            status="QUEUED", progress=0, stage="QUEUED",
            requested_period=period,
            started_at=datetime.now(timezone.utc).isoformat(),
            completed_at=None, symbols_loaded=0, last_error=None,
            failed_stage=None, failed_at=None, result=None,
            detail="Historical replay queued for FYERS read-only authentication.",
            history_progress=None, replay_progress=None,
            discovery_progress=None, sensitivity_progress=None,
            walk_forward_progress=None,
            entry_authorized=False, live_orders_enabled=False,
        )
        selected_months = list(_STATE.get("requested_months") or [])
        _THREAD = threading.Thread(
            target=_run, args=(period, selected_months), name="HistoricalValidation", daemon=True
        )
        _THREAD.start()
        return {
            "status": "QUEUED", "requested_period": period,
            "message": f"{period} historical replay started using chunked FYERS history requests and the shared REST quota limiter.",
        }


def start(period=DEFAULT_HISTORICAL_REPLAY_PERIOD, *, months=None):
    """Queue isolated historical validation; it never bypasses shared REST quota controls."""
    period = str(period or DEFAULT_HISTORICAL_REPLAY_PERIOD).upper()
    if period not in HISTORICAL_REPLAY_PERIOD_MONTHS:
        raise ValueError("UNSUPPORTED_HISTORICAL_REPLAY_PERIOD")
    normalized_months = (
        _normalize_selected_months(
            period, months, anchor_date=datetime.now(IST).date()
        ) if months else []
    )
    # Serialize operator requests across the period assignment and durable queue
    # publication. Otherwise two concurrent requests can overwrite requested_period
    # before the scheduler snapshots it, so the first caller may run the second
    # caller's selected window.
    with _START_LOCK:
        with _LOCK:
            current_status = str(_STATE.get("status") or "IDLE").upper()
            active_statuses = {
                "QUEUED", "RUNNING", "QUEUED_FOR_SAFE_WINDOW",
                "QUEUED_UNTIL_MARKET_CLOSE",
            }
            if (_THREAD and _THREAD.is_alive()) or current_status in active_statuses:
                return {
                    "status": current_status,
                    "requested_period": _STATE.get("requested_period"),
                    "message": (
                        "A historical replay is already queued or running; "
                        "wait for it to finish before selecting another period."
                    ),
                }
            _STATE["requested_period"] = period
            _STATE["requested_months"] = normalized_months
        from services.deferred_research_scheduler import request
        result = request("historical_validation")
        return {
            **result, "requested_period": period,
            "requested_months": normalized_months,
        }
