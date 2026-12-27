"""Chronological, research-only audit for setup patterns between scheduled scans.

This module never opens paper positions. Historical market regime, live spread/depth,
relative strength, and historical portfolio state are intentionally not inferred.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from threading import RLock, Thread
from concurrent.futures import ProcessPoolExecutor, as_completed
from time import sleep
from zoneinfo import ZoneInfo

from core.time_utils import epoch_datetime, epoch_ist_date, normalize_epoch_seconds
from services.fyers_history import fetch_history, fetch_strategy_history
from services.market_data import MarketDataUnavailable, WATCHLIST
from core.concurrency import worker_count
from services.session_guard import session_policy
from services.market_context import time_of_day_relative_volume
from services.strategy_engine import aggregate_15m
from services.historical_strategy_engine import evaluate_setup
from services.scan_validation import validate_candles
from services.historical_replay_policy import (
    ADR_LOOKBACK_SESSIONS, MISSED_AUDIT_DAILY_CONTEXT_SESSIONS,
    MISSED_AUDIT_INTRADAY_HISTORY_DAYS,
    MISSED_AUDIT_SPECIAL_SESSION_ENTRY_BUFFER_MINUTES,
    DAILY_HISTORY_PROVIDER_DAYS, TIME_OF_DAY_RVOL_SESSIONS,
    BASELINE_SCORE_THRESHOLD, FIVE_MINUTE_INTERVAL_MINUTES,
    FIVE_MINUTE_INTERVAL_SECONDS, FIFTEEN_MINUTE_INTERVAL_SECONDS,
    FIVE_MINUTE_BARS_PER_15M, INDICATOR_WARMUP_5M_BARS,
    MINIMUM_15M_CONTEXT_BARS, SESSION_WARMUP_5M_BARS,
    MISSED_AUDIT_NEARBY_SCAN_TOLERANCE_SECONDS,
    MISSED_AUDIT_NEUTRAL_CONTEXT_SCORE,
    MISSED_AUDIT_SHUTDOWN_POLL_ATTEMPTS,
    MISSED_AUDIT_SHUTDOWN_POLL_INTERVAL_SECONDS,
    NSE_REGULAR_SESSION_CLOSE_MINUTES,
)

IST = ZoneInfo("Asia/Kolkata")
_LOCK = RLock()
_AUDIT_THREAD = None
_JOB = {"status": "NOT_RUN", "job_id": None, "started_at": None,
        "completed_at": None, "symbols_total": 0, "symbols_done": 0,
        "stage": "NOT_RUN", "progress_pct": 0, "history_symbols_done": 0,
        "replay_symbols_done": 0, "replay_symbols_total": 0, "heartbeat_at": None,
        "results": [], "potential_setups": [], "failures": [],
        "scanner_reconciliation": {"status": "NOT_RUN", "scan_cycles_found": 0, "records_found": 0,
                                   "patterns_compared": 0, "counts_by_status": {}},
        "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False,
        "parallel_fallback": None, "replay_coverage": {"status": "NOT_RUN"}}


def worker_thread():
    return _AUDIT_THREAD


def snapshot():
    with _LOCK:
        return {**_JOB, "results": list(_JOB["results"]),
                "potential_setups": list(_JOB["potential_setups"]),
                "failures": list(_JOB["failures"]),
                "scanner_reconciliation": dict(_JOB.get("scanner_reconciliation") or {}),
                "entry_authorized": False, "live_orders_enabled": False}



def build_execution_reconciliation(decisions, opened, rejected):
    """Reconcile final scanner SIGNAL decisions with confirmed paper outcomes."""
    opened_by_symbol = {}
    for row in opened or []:
        if isinstance(row, dict) and row.get("symbol"):
            opened_by_symbol.setdefault(str(row["symbol"]).upper(), []).append(row)
    rejected_by_symbol = {}
    for row in rejected or []:
        if isinstance(row, dict) and row.get("symbol"):
            rejected_by_symbol.setdefault(str(row["symbol"]).upper(), []).append(row)
    outcomes = []
    for decision in decisions or []:
        if not isinstance(decision, dict):
            continue
        symbol = str(decision.get("symbol") or "").upper()
        if not symbol or str(decision.get("status") or "UNKNOWN").upper() != "SIGNAL":
            continue
        if opened_by_symbol.get(symbol):
            status, reason = "PAPER_ENTRY_CONFIRMED", None
        elif rejected_by_symbol.get(symbol):
            status = "BLOCKED_BY_FINAL_ENTRY_GATE"
            reason = str(rejected_by_symbol[symbol][-1].get("reason") or "FINAL_ENTRY_GATE_REJECTED")
        else:
            status, reason = "EXECUTION_UNCONFIRMED", "NO_MATCHING_PAPER_OPEN_OR_REJECTION_RECORD"
        outcomes.append({"symbol": symbol, "side": decision.get("side"),
            "trigger_bar_timestamp": decision.get("trigger_bar_timestamp"),
            "execution_status": status, "reason": reason})
    counts = {
        "PAPER_ENTRY_CONFIRMED": sum(x["execution_status"] == "PAPER_ENTRY_CONFIRMED" for x in outcomes),
        "BLOCKED_BY_FINAL_ENTRY_GATE": sum(x["execution_status"] == "BLOCKED_BY_FINAL_ENTRY_GATE" for x in outcomes),
        "EXECUTION_UNCONFIRMED": sum(x["execution_status"] == "EXECUTION_UNCONFIRMED" for x in outcomes),
    }
    eligible = len(outcomes)
    unconfirmed = counts["EXECUTION_UNCONFIRMED"]
    return {"status": "RECONCILED" if not unconfirmed else "ATTENTION_REQUIRED",
        "eligible_signal_count": eligible, "paper_entry_confirmed": counts["PAPER_ENTRY_CONFIRMED"],
        "blocked_by_final_entry_gate": counts["BLOCKED_BY_FINAL_ENTRY_GATE"],
        "execution_unconfirmed": unconfirmed,
        "execution_gap_rate_pct": round(unconfirmed / eligible * 100, 2) if eligible else None,
        "counts_by_status": counts, "outcomes": outcomes,
        "entry_authorized": False, "live_orders_enabled": False, "automatic_retry": False}

def _daily_context(daily, target_day, holidays, special_sessions=None):
    completed = [x for x in daily if epoch_ist_date(x["timestamp"]) < target_day]
    if len(completed) < MISSED_AUDIT_DAILY_CONTEXT_SESSIONS:
        raise ValueError("INSUFFICIENT_COMPLETED_DAILY_HISTORY")
    from services.exchange_calendar import previous_nse_session
    expected_days = []
    cursor = target_day
    for _ in range(MISSED_AUDIT_DAILY_CONTEXT_SESSIONS):
        cursor = previous_nse_session(cursor, holidays, special_sessions)
        expected_days.append(cursor)
    expected_days.reverse()
    observed_days = [epoch_ist_date(row["timestamp"]) for row in completed[-MISSED_AUDIT_DAILY_CONTEXT_SESSIONS:]]
    if observed_days != expected_days:
        raise ValueError("DAILY_HISTORY_MISSING_OR_MISALIGNED_WITH_LAST_20_NSE_SESSIONS")
    recent = completed[-ADR_LOOKBACK_SESSIONS:]
    adr = sum(float(x["high"]) - float(x["low"]) for x in recent) / len(recent)
    previous = completed[-1]
    return adr, [float(previous["high"]), float(previous["low"])]


def replay_symbol(symbol, daily, m5, *, tick_size, now=None, target_session_date=None):
    """Replay the latest available completed NSE session without future bars.

    On weekends and exchange holidays, the latest session in the supplied
    verified history is used rather than treating the calendar date as a
    trading session with missing candles.
    """
    moment = now or datetime.now(timezone.utc)
    local_day = moment.astimezone(IST).date()
    daily = sorted((dict(x) for x in daily), key=lambda x: x["timestamp"])
    m5 = sorted((dict(x) for x in m5
                 if epoch_ist_date(x["timestamp"]) <= local_day
                 and epoch_datetime(x["timestamp"]) + timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES) <= moment),
                key=lambda x: x["timestamp"])
    if not validate_candles(daily)["valid"]:
        raise ValueError("DAILY_CANDLE_INTEGRITY_FAILED")
    if not validate_candles(m5, interval_seconds=FIVE_MINUTE_INTERVAL_SECONDS)["valid"]:
        raise ValueError("INTRADAY_CANDLE_INTEGRITY_FAILED")
    from services.exchange_calendar import load_nse_holidays, nse_session_schedule
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        raise ValueError("NSE_HOLIDAY_CALENDAR_UNAVAILABLE_FOR_SESSION_REPLAY")
    holidays = calendar.get("holidays") or set()
    special_sessions = calendar.get("special_sessions") or {}
    # Admit only bars inside a verified date-specific session. Known provider
    # extended bars at the regular close and one interval after it remain excluded.
    regular_close = (
        datetime.min + timedelta(minutes=NSE_REGULAR_SESSION_CLOSE_MINUTES)
    ).time()
    provider_extended_close = (
        datetime.min + timedelta(
            minutes=NSE_REGULAR_SESSION_CLOSE_MINUTES + FIVE_MINUTE_INTERVAL_MINUTES
        )
    ).time()
    regular_m5 = []
    for row in m5:
        stamp = normalize_epoch_seconds(row["timestamp"])
        local = epoch_datetime(stamp).astimezone(IST)
        clock = local.time().replace(tzinfo=None)
        if stamp % FIVE_MINUTE_INTERVAL_SECONDS:
            raise ValueError("MISALIGNED_5M_CANDLE_TIMESTAMP")
        schedule = nse_session_schedule(local.date(), holidays, special_sessions)
        if (schedule and schedule["open_time"] <= clock < schedule["close_time"]
                and (clock.hour * 60 + clock.minute
                     - (schedule["open_time"].hour * 60 + schedule["open_time"].minute)) % FIVE_MINUTE_INTERVAL_MINUTES == 0):
            regular_m5.append(row)
        elif clock in {regular_close, provider_extended_close}:
            continue
        else:
            raise ValueError("UNRECOGNIZED_OUT_OF_SESSION_5M_CANDLE")
    m5 = regular_m5
    available_days = sorted({epoch_ist_date(x["timestamp"]) for x in m5
                             if epoch_ist_date(x["timestamp"]) <= local_day})
    if not available_days:
        raise ValueError("NO_COMPLETED_NSE_SESSION_5M_CANDLES_IN_HISTORY")
    if target_session_date is not None:
        target_day = (target_session_date if hasattr(target_session_date, "isoformat")
                      else datetime.fromisoformat(str(target_session_date)).date())
        if target_day not in available_days:
            raise ValueError("COMMON_AUDIT_SESSION_MISSING_FOR_SYMBOL")
    else:
        current_schedule = nse_session_schedule(local_day, holidays, special_sessions)
        if local_day in available_days:
            target_day = local_day
        elif current_schedule is None:
            target_day = available_days[-1]
        else:
            raise ValueError("NO_CURRENT_SESSION_5M_CANDLES")
    daily = [x for x in daily if epoch_ist_date(x["timestamp"]) < target_day]
    adr_abs, obstacles = _daily_context(daily, target_day, holidays, special_sessions)
    session_rows = [x for x in m5 if epoch_ist_date(x["timestamp"]) == target_day]
    if not session_rows:
        raise ValueError("NO_COMPLETED_SESSION_5M_CANDLES")
    target_schedule = nse_session_schedule(target_day, holidays, special_sessions)
    if target_schedule is None:
        raise ValueError("TARGET_DATE_HAS_NO_VERIFIED_NSE_SESSION_SCHEDULE")
    session_open = datetime.combine(target_day, target_schedule["open_time"], tzinfo=IST)
    expected_session_stamps = [
        int((session_open + timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES * index)).timestamp())
        for index in range(target_schedule["expected_candles"])
    ]
    observed_session_stamps = [
        normalize_epoch_seconds(row["timestamp"]) for row in session_rows
    ]
    if not observed_session_stamps or observed_session_stamps[0] != expected_session_stamps[0]:
        raise ValueError("SESSION_OPENING_CANDLE_MISSING_OR_MISALIGNED")
    # A contiguous prefix is not a complete session: a truncated tail can
    # otherwise inflate replay coverage and be labelled COMPLETE.
    session_schedule_complete = observed_session_stamps == expected_session_stamps
    expected_stamp_set = set(expected_session_stamps)
    found = []
    evaluated = 0
    decision_reasons = {}
    skipped_reasons = {}
    # Build the prior-session prefix once. Append each completed current-session
    # candle and only aggregate the newly completed 15m bucket.
    prefix = [x for x in m5 if epoch_ist_date(x["timestamp"]) < target_day]
    prefix15 = aggregate_15m(prefix)
    session_prefix = []
    session_contiguous = True
    day_high = None
    day_low = None
    previous_session_stamp = None
    reference_days = []
    cursor = target_day
    while len(reference_days) < TIME_OF_DAY_RVOL_SESSIONS:
        cursor = previous_nse_session(cursor, holidays, special_sessions)
        reference_schedule = nse_session_schedule(cursor, holidays, special_sessions)
        # Same-time RVOL must compare like-for-like regular sessions. A
        # shortened Muhurat session is valid for daily context, not as a
        # substitute for a full regular-session volume baseline.
        if reference_schedule and reference_schedule.get("kind") == "REGULAR":
            reference_days.append(cursor)
    reference_days.reverse()
    for candle in session_rows:
        stamp = normalize_epoch_seconds(candle["timestamp"])
        if stamp not in expected_stamp_set:
            session_contiguous = False
            continue
        prefix.append(candle)
        session_prefix.append(candle)
        if previous_session_stamp is not None and stamp - previous_session_stamp != FIVE_MINUTE_INTERVAL_SECONDS:
            session_contiguous = False
        previous_session_stamp = stamp
        high = float(candle["high"])
        low = float(candle["low"])
        day_high = high if day_high is None else max(day_high, high)
        day_low = low if day_low is None else min(day_low, low)
        if len(prefix) >= FIVE_MINUTE_BARS_PER_15M:
            prefix15.extend(aggregate_15m(prefix[-FIVE_MINUTE_BARS_PER_15M:]))
        if (len(prefix) < INDICATOR_WARMUP_5M_BARS
                or len(prefix15) < MINIMUM_15M_CONTEXT_BARS
                or len(session_prefix) < SESSION_WARMUP_5M_BARS):
            skipped_reasons["INDICATOR_WARMUP_OR_MINIMUM_SESSION_BARS"] = skipped_reasons.get("INDICATOR_WARMUP_OR_MINIMUM_SESSION_BARS", 0) + 1
            continue
        if not session_contiguous:
            skipped_reasons["SESSION_CANDLE_GAP_OR_INTEGRITY"] = skipped_reasons.get("SESSION_CANDLE_GAP_OR_INTEGRITY", 0) + 1
            continue
        evaluated += 1
        # This audit has no archived quote/depth or contemporaneous breadth
        # evidence. Keep unavailable inputs explicit and use neutral context
        # scores; never substitute a fabricated historical spread.
        tod_rvol = time_of_day_relative_volume(
            prefix, lookback=TIME_OF_DAY_RVOL_SESSIONS,
            expected_sessions=reference_days,
            special_sessions=special_sessions, holidays=holidays,
        )
        # The main historical replay requires same-time RVOL. Do not let the
        # shared setup engine silently fall back to ordinary per-bar RVOL here.
        if tod_rvol is None:
            skipped_reasons["TIME_OF_DAY_RVOL_UNAVAILABLE"] = (
                skipped_reasons.get("TIME_OF_DAY_RVOL_UNAVAILABLE", 0) + 1
            )
            continue
        args = {
            "tick_size": str(tick_size),
            "obstacles": obstacles + [day_high, day_low],
            "adr_abs": str(adr_abs),
            "day_range": str(day_high - day_low),
            "relative_strength": str(MISSED_AUDIT_NEUTRAL_CONTEXT_SCORE),
            "liquidity": str(MISSED_AUDIT_NEUTRAL_CONTEXT_SCORE),
            "minimum_score": BASELINE_SCORE_THRESHOLD,
            "session_candles": session_prefix,
            "time_of_day_rvol": tod_rvol,
            "day_open": session_prefix[0]["open"],
            "spread_pct": None,
        }
        decision = evaluate_setup(symbol, prefix, prefix15, **args)
        if decision.get("status") != "SIGNAL":
            reason = str(decision.get("reason") or decision.get("status") or "UNCLASSIFIED_REJECTION")
            decision_reasons[reason] = decision_reasons.get(reason, 0) + 1
            continue
        close_time = epoch_datetime(candle["timestamp"]) + timedelta(minutes=FIVE_MINUTE_INTERVAL_MINUTES)
        if target_schedule.get("kind") == "REGULAR":
            clock = session_policy(close_time)
            clock_entry_allowed = bool(clock.get("new_entries_allowed_by_clock"))
        else:
            session_day = close_time.astimezone(IST).date()
            entry_window_start = datetime.combine(session_day, target_schedule["open_time"]) + timedelta(minutes=MISSED_AUDIT_SPECIAL_SESSION_ENTRY_BUFFER_MINUTES)
            entry_window_end = datetime.combine(session_day, target_schedule["close_time"]) - timedelta(minutes=MISSED_AUDIT_SPECIAL_SESSION_ENTRY_BUFFER_MINUTES)
            entry_clock = close_time.astimezone(IST).time().replace(tzinfo=None)
            clock_entry_allowed = entry_window_start.time() <= entry_clock < entry_window_end.time()
        found.append({
            "symbol": symbol,
            "side": decision.get("side"),
            "score": decision.get("score"),
            "trigger_bar_timestamp": decision.get("trigger_bar_timestamp"),
            "trigger_bar_close": close_time.astimezone(IST).isoformat(),
            "entry_reference": decision.get("entry_reference"),
            "stop_loss": decision.get("stop_loss"),
            "target_price": decision.get("target_price"),
            "runway_r": decision.get("runway_r"),
            "clock_entry_window_open": clock_entry_allowed,
            "classification": "CLOCK_ELIGIBLE_PATTERN_ONLY" if clock_entry_allowed
                              else "OUTSIDE_ENTRY_WINDOW",
            "reason": "Historical market regime, live spread/depth, ranking and portfolio risk were not replayed; this is not a confirmed missed paper trade.",
        })
    return {"symbol": symbol, "session_date": target_day.isoformat(),
            "bars_evaluated": evaluated, "session_bars": len(session_rows),
            "decision_reasons": dict(sorted(decision_reasons.items(), key=lambda item: (-item[1], item[0]))),
            "skipped_bars": sum(skipped_reasons.values()),
            "skipped_reasons": dict(sorted(skipped_reasons.items(), key=lambda item: (-item[1], item[0]))),
            "coverage_status": (
                "EVALUATED" if evaluated and session_contiguous and session_schedule_complete else
                "PARTIAL_SESSION" if evaluated else "NO_BARS_EVALUATED"
            ),
            "session_schedule_complete": session_schedule_complete,
            "expected_session_bars": len(expected_session_stamps),
            "expected_regular_session_bars": (
                len(expected_session_stamps)
                if target_schedule.get("kind") == "REGULAR" else None
            ),
            "session_kind": target_schedule.get("kind"),
            "observed_session_bars": len(observed_session_stamps),
            "observed_regular_session_bars": (
                sum(stamp in expected_stamp_set for stamp in observed_session_stamps)
                if target_schedule.get("kind") == "REGULAR" else None
            ),
            "potential_setup_count": len(found),
            "potential_setups": found}


def _audit_replay_worker(payload):
    """Run one symbol's CPU-heavy audit replay in an isolated process."""
    symbol, daily, intraday, tick_size, now, target_session_date = payload
    return replay_symbol(symbol, daily, intraday, tick_size=tick_size, now=now,
                         target_session_date=target_session_date)


def _terminate_replay_pool(pool):
    """Stop running child processes immediately when the research window closes."""
    terminate = getattr(pool, "terminate_workers", None)
    if callable(terminate):
        terminate()
        return
    processes = list((getattr(pool, "_processes", None) or {}).values())
    for process in processes:
        if process.is_alive():
            process.terminate()
    pool.shutdown(wait=True, cancel_futures=True)


def reconcile_scanner_pattern(setup, scan_records):
    """Compare an audit pattern with persisted scanner observations; never infer missing evidence."""
    symbol = str(setup.get("symbol") or "").upper()
    try:
        target = normalize_epoch_seconds(setup.get("trigger_bar_timestamp"))
    except (TypeError, ValueError, OverflowError):
        target = None
    symbol_rows = []
    for record in scan_records:
        for outcome in record.get("outcomes") or []:
            if str(outcome.get("symbol") or "").upper() == symbol:
                symbol_rows.append((record, outcome))
    exact, nearby = [], []
    for record, outcome in symbol_rows:
        raw = outcome.get("scan_observed_bar_timestamp") or outcome.get("trigger_bar_timestamp")
        try:
            observed = normalize_epoch_seconds(raw)
        except (TypeError, ValueError, OverflowError):
            observed = None
        if target is not None and observed is not None:
            delta = observed - target
            if delta == 0:
                exact.append((record, outcome))
            elif abs(delta) <= FIFTEEN_MINUTE_INTERVAL_SECONDS:
                nearby.append((abs(delta), record, outcome, delta))
    if exact:
        record, outcome = sorted(exact, key=lambda x: x[0].get("scan_completed_at") or "")[-1]
        status, same_bar, distance = "EXACT_TRIGGER_BAR_DECISION", True, 0
    elif nearby:
        _, record, outcome, signed_delta = sorted(nearby, key=lambda x: x[0])[0]
        status, same_bar, distance = "NEARBY_BAR_ONLY", False, signed_delta
    else:
        skipped = [(r, o) for r, o in symbol_rows if str(o.get("status") or "").upper() == "SKIPPED"]
        trigger_close = None
        try:
            trigger_close = datetime.fromisoformat(str(setup.get("trigger_bar_close")))
        except (TypeError, ValueError):
            if target is not None:
                trigger_close = epoch_datetime(target)
        near_skipped = []
        if trigger_close is not None:
            for record, outcome in skipped:
                raw_time = record.get("scan_started_at") or record.get("scan_completed_at")
                try:
                    scan_time = datetime.fromisoformat(str(raw_time))
                    if abs((scan_time - trigger_close).total_seconds()) <= MISSED_AUDIT_NEARBY_SCAN_TOLERANCE_SECONDS:
                        near_skipped.append((record, outcome))
                except (TypeError, ValueError):
                    continue
        if near_skipped:
            record, outcome = sorted(near_skipped, key=lambda x: x[0].get("scan_completed_at") or "")[-1]
            status = "NOT_SELECTED_FOR_SETUP_EVALUATION"
        elif symbol_rows:
            record, outcome = sorted(symbol_rows, key=lambda x: x[0].get("scan_completed_at") or "")[-1]
            status = "NO_MATCHING_TRIGGER_BAR"
        else:
            return {"status": "NO_SYMBOL_SCAN_EVIDENCE" if scan_records else "NO_HISTORICAL_SCAN_RECORDS",
                    "same_trigger_bar": False, "scanner_status": None,
                    "scanner_reason": "No persisted per-symbol scanner outcome exists for this session and symbol.",
                    "evidence_source": "NONE", "scan_started_at": None, "scan_completed_at": None,
                    "scanner_observed_bar_timestamp": None, "scan_validation_status": None,
                    "market_regime": None, "distance_seconds": None}
        same_bar, distance = False, None
    return {"status": status, "same_trigger_bar": same_bar,
            "scanner_status": outcome.get("status"),
            "scanner_reason": outcome.get("reason") or (
                "Symbol was not selected for setup evaluation in this scan." if status == "NOT_SELECTED_FOR_SETUP_EVALUATION"
                else "No rejection reason was persisted for this scanner outcome."),
            "evidence_source": record.get("evidence_source", "STRATEGY_SCAN_CYCLE"),
            "scan_started_at": record.get("scan_started_at"),
            "scan_completed_at": record.get("scan_completed_at"),
            "scanner_observed_bar_timestamp": outcome.get("scan_observed_bar_timestamp") or outcome.get("trigger_bar_timestamp"),
            "scan_validation_status": record.get("scan_validation_status"),
            "market_regime": record.get("market_regime"), "distance_seconds": distance}


def _load_scanner_records(session_date):
    """Read journal evidence for the audited NSE date without market-data requests."""
    from core.database import connect
    day = datetime.fromisoformat(str(session_date)).date()
    start = datetime.combine(day, datetime.min.time(), tzinfo=IST).astimezone(timezone.utc).isoformat()
    end = (datetime.combine(day, datetime.min.time(), tzinfo=IST) + timedelta(days=1)).astimezone(timezone.utc).isoformat()
    records = []
    with connect() as db:
        rows = db.execute(
            "SELECT event_type, payload, created_at FROM journal "
            "WHERE event_type IN ('STRATEGY_SCAN_CYCLE','STRATEGY_SCAN_DECISION','AUTOMATIC_PAPER_SCAN_SUMMARY') "
            "AND created_at >= ? AND created_at < ? ORDER BY seq", (start, end)
        ).fetchall()
    for row in rows:
        try:
            payload = json.loads(row["payload"])
        except (TypeError, ValueError):
            continue
        if row["event_type"] == "STRATEGY_SCAN_CYCLE":
            records.append({"evidence_source": "STRATEGY_SCAN_CYCLE",
                "scan_started_at": payload.get("scan_started_at"),
                "scan_completed_at": payload.get("scan_completed_at") or row["created_at"],
                "scan_validation_status": payload.get("scan_validation_status"),
                "market_regime": payload.get("market_regime"), "outcomes": payload.get("outcomes") or []})
        elif row["event_type"] == "STRATEGY_SCAN_DECISION":
            records.append({"evidence_source": "LEGACY_STRATEGY_SCAN_DECISION",
                "scan_started_at": None, "scan_completed_at": row["created_at"],
                "scan_validation_status": None, "market_regime": payload.get("market_regime"),
                "outcomes": [payload]})
        else:
            # Older automatic-worker summaries prove a scan cycle occurred, but
            # they did not persist symbol-level outcomes or trigger timestamps.
            records.append({"evidence_source": "AUTOMATIC_PAPER_SCAN_SUMMARY",
                "scan_started_at": None, "scan_completed_at": row["created_at"],
                "scan_validation_status": (payload.get("scan_validation") or {}).get("status"),
                "market_regime": payload.get("market_regime"),
                "summary_status": payload.get("scan_status"),
                "summary_reason": payload.get("reason"),
                "outcomes": []})
    return records


def _research_window_closed():
    # This is a historical point-in-time replay and journal reconciliation,
    # not a current-session trading audit. It may run during market hours;
    # application shutdown remains the only cooperative stop condition.
    from services.deferred_research_scheduler import shutdown_requested
    return shutdown_requested()


def _raise_if_research_shutdown():
    """Abort a queued FYERS REST wait promptly when the app is shutting down."""
    if _research_window_closed():
        raise InterruptedError("APPLICATION_SHUTDOWN")


def _pause_for_shutdown():
    with _LOCK:
        _JOB.update({"status": "QUEUED_FOR_SAFE_WINDOW", "stage": "PAUSED_FOR_SHUTDOWN",
                     "heartbeat_at": datetime.now(IST).isoformat(),
                     "detail": "Research paused for application shutdown; restart the app and submit the research job again.",
                     "entry_authorized": False, "live_orders_enabled": False})


def _run_job(job_id, symbols):
    started = datetime.now(IST).isoformat()
    with _LOCK:
        _JOB.update({"status": "RUNNING", "stage": "HISTORY_FETCH", "progress_pct": 0,
                     "history_symbols_done": 0, "replay_symbols_done": 0,
                     "heartbeat_at": started, "job_id": job_id, "started_at": started,
                     "completed_at": None, "symbols_total": len(symbols),
                     "symbols_done": 0, "results": [], "potential_setups": [],
                     "failures": [], "scanner_reconciliation": {"status": "PENDING", "scan_cycles_found": 0,
                         "records_found": 0, "patterns_compared": 0, "counts_by_status": {}},
                     "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False,
                     "parallel_fallback": None, "replay_coverage": {"status": "PENDING"}})
    try:
        from services.scanner import load_instrument_tick_sizes
        master = load_instrument_tick_sizes()
        if not master.get("valid"):
            raise ValueError("INSTRUMENT_MASTER_INVALID")
    except Exception as exc:
        with _LOCK:
            _JOB["status"] = "ERROR"
            _JOB["stage"] = "ERROR"
            _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
            _JOB["failures"] = [{"reason": str(exc)[:220] or "INSTRUMENT_MASTER_UNAVAILABLE"}]
            _JOB["completed_at"] = datetime.now(IST).isoformat()
        return
    replay_tasks = []
    # Keep broker history retrieval serial and quota-governed. Only the
    # independent CPU replay stage is parallelized after validated inputs
    # have been collected.
    for index, symbol in enumerate(symbols):
        if _research_window_closed():
            _pause_for_shutdown()
            return
        try:
            if symbol not in master.get("tick_sizes", {}):
                raise ValueError("INSTRUMENT_TICK_SIZE_MISSING")
            now = datetime.now(timezone.utc)
            # A 1.5-second wait was too short for the shared rolling
            # 60-second REST window. Wait for the governed slot instead of
            # turning temporary local-budget contention into a symbol failure.
            # Retry only that local deferral; authentication/provider failures
            # are surfaced immediately and are never disguised as quota retries.
            daily = None
            for attempt in range(3):
                try:
                    daily = fetch_history(
                        symbol, "D", DAILY_HISTORY_PROVIDER_DAYS, budget_wait_seconds=65.0,
                        cancel_check=_raise_if_research_shutdown,
                    )
                    break
                except MarketDataUnavailable as history_exc:
                    message = str(history_exc).lower()
                    local_budget_deferred = "local request budget is occupied" in message
                    if not local_budget_deferred or attempt >= 2:
                        raise
                    if _research_window_closed():
                        _pause_for_shutdown()
                        return
                    sleep(1.0 + attempt * 2.0)
            if daily is None:
                raise MarketDataUnavailable("DAILY_HISTORY_NOT_AVAILABLE_AFTER_BOUNDED_RETRY")
            intraday = fetch_strategy_history(symbol, "5", MISSED_AUDIT_INTRADAY_HISTORY_DAYS, now=now, budget_wait_seconds=5.5)
            replay_tasks.append((symbol, daily, intraday, master["tick_sizes"][symbol], now))
        except InterruptedError:
            # The REST adapter's cancellation callback uses this only when
            # application shutdown is requested; do not misclassify it as a
            # symbol-level history failure.
            pass
        except (MarketDataUnavailable, ValueError, TypeError, KeyError) as exc:
            reason = str(exc)[:220]
            with _LOCK:
                _JOB["failures"].append({"symbol": symbol, "reason": reason})
            # Authentication loss is global to this process. Stop issuing one
            # doomed REST request per remaining symbol; preserve their status
            # as unprocessed rather than inflating the failure count.
            if "authentication is unavailable or expired" in reason.lower():
                with _LOCK:
                    _JOB["detail"] = (
                        "FYERS REST authentication is unavailable or expired. "
                        "Reconnect FYERS; remaining symbols were not requested."
                    )
                break
        except Exception as exc:
            with _LOCK:
                _JOB["failures"].append({"symbol": symbol, "reason": type(exc).__name__})
        finally:
            with _LOCK:
                _JOB["history_symbols_done"] = index + 1
                # Keep the legacy footer counter aligned with the history-stage
                # counter. Previously it advanced only on failures, so the
                # progress line and footer disagreed during successful fetches.
                _JOB["symbols_done"] = index + 1
                _JOB["stage"] = "HISTORY_FETCH"
                _JOB["progress_pct"] = round(50 * (index + 1) / max(1, len(symbols)), 1)
                _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
        # Preserve the existing FYERS request pacing; parallel workers never
        # issue broker requests.
        if index < len(symbols) - 1:
            # Both historical replay jobs are explicitly market-hours independent.
            # Preserve the established REST pacing, but remain responsive to
            # application shutdown rather than the scheduler's market-window flag.
            for _ in range(MISSED_AUDIT_SHUTDOWN_POLL_ATTEMPTS):
                if _research_window_closed():
                    _pause_for_shutdown()
                    return
                sleep(MISSED_AUDIT_SHUTDOWN_POLL_INTERVAL_SECONDS)

    if _research_window_closed():
        _pause_for_shutdown()
        return

    if replay_tasks:
        # Select one common completed session for the entire weekend/holiday audit.
        audit_day = datetime.now(IST).date()
        try:
            from services.exchange_calendar import load_nse_holidays, nse_session_schedule
            calendar = load_nse_holidays()
            if calendar.get("available"):
                non_trading_day = nse_session_schedule(
                    audit_day, calendar.get("holidays") or set(),
                    calendar.get("special_sessions") or {},
                ) is None
            else:
                non_trading_day = True
        except Exception:
            calendar = {"available": False}
            non_trading_day = True
        if non_trading_day:
            if not calendar.get("available"):
                with _LOCK:
                    _JOB["failures"].append({"reason": "VERIFIED_NSE_CALENDAR_REQUIRED_FOR_COMMON_NON_TRADING_DAY_SESSION"})
                replay_tasks = []
            else:
                # The verified exchange calendar, not the intersection of
                # observed per-symbol data, defines the one target session.
                # Symbols missing this exact date fail individually; the audit
                # never moves the entire universe backward to hide coverage gaps.
                from services.exchange_calendar import previous_nse_session
                shared_session = previous_nse_session(
                    audit_day + timedelta(days=1), calendar.get("holidays") or set(),
                    calendar.get("special_sessions") or {}
                )
                replay_tasks = [(*task, shared_session) for task in replay_tasks]
        else:
            replay_tasks = [(*task, None) for task in replay_tasks]
    if replay_tasks:
        completed_symbols = set()
        with _LOCK:
            _JOB["stage"] = "POINT_IN_TIME_REPLAY"
            _JOB["replay_symbols_done"] = 0
            _JOB["replay_symbols_total"] = len(replay_tasks)
            _JOB["progress_pct"] = 50.0
            _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
        def publish_replay(symbol, result):
            with _LOCK:
                _JOB["results"].append({k: v for k, v in result.items() if k != "potential_setups"})
                _JOB["potential_setups"].extend(result["potential_setups"])
                _JOB["replay_symbols_done"] = min(len(replay_tasks), _JOB["replay_symbols_done"] + 1)
                _JOB["progress_pct"] = round(50 + 45 * _JOB["replay_symbols_done"] / max(1, len(replay_tasks)), 1)
                _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
            completed_symbols.add(symbol)

        def record_replay_failure(symbol, exc):
            with _LOCK:
                _JOB["failures"].append({"symbol": symbol,
                    "reason": (str(exc)[:220] if isinstance(exc, (MarketDataUnavailable, ValueError, TypeError, KeyError))
                               else type(exc).__name__)})
                _JOB["replay_symbols_done"] = min(len(replay_tasks), _JOB["replay_symbols_done"] + 1)
                _JOB["progress_pct"] = round(50 + 45 * _JOB["replay_symbols_done"] / max(1, len(replay_tasks)), 1)
                _JOB["heartbeat_at"] = datetime.now(IST).isoformat()

        pool = None
        try:
            pool = ProcessPoolExecutor(max_workers=max(1, worker_count("replay_workers", len(WATCHLIST), len(replay_tasks))))
            futures = {pool.submit(_audit_replay_worker, task): task[0] for task in replay_tasks}
            pending = set(futures)
            while pending:
                if _research_window_closed():
                    # Running CPU jobs must be terminated, not merely cancelled:
                    # Future.cancel() cannot stop a process that has already begun.
                    _terminate_replay_pool(pool)
                    pool = None
                    _pause_for_shutdown()
                    return
                done = {future for future in pending if future.done()}
                if not done:
                    sleep(0.25)
                    continue
                for future in done:
                    symbol = futures[future]
                    try:
                        publish_replay(symbol, future.result())
                    except Exception as replay_exc:
                        record_replay_failure(symbol, replay_exc)
                    pending.remove(future)
            pool.shutdown(wait=True)
            pool = None
        except Exception as exc:
            if _research_window_closed():
                if pool is not None:
                    _terminate_replay_pool(pool)
                    pool = None
                _pause_for_shutdown()
                return
            if pool is not None:
                pool.shutdown(wait=True, cancel_futures=True)
                pool = None
            # Windows spawn restrictions or a broken process pool must not leave
            # the audit stuck in RUNNING. Retry unfinished CPU work in this process.
            with _LOCK:
                _JOB["parallel_fallback"] = type(exc).__name__
            for task in replay_tasks:
                if _research_window_closed():
                    _pause_for_shutdown()
                    return
                symbol = task[0]
                if symbol in completed_symbols:
                    continue
                try:
                    publish_replay(symbol, _audit_replay_worker(task))
                except Exception as replay_exc:
                    record_replay_failure(symbol, replay_exc)
                    completed_symbols.add(symbol)

    if _research_window_closed():
        _pause_for_shutdown()
        return

    with _LOCK:
        _JOB["stage"] = "SCANNER_RECONCILIATION"
        _JOB["progress_pct"] = max(float(_JOB.get("progress_pct") or 0), 96.0)
        _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
        # Process completion order is nondeterministic; publish a stable symbol/time order.
        _JOB["results"].sort(key=lambda row: str(row.get("symbol") or ""))
        _JOB["potential_setups"].sort(key=lambda row: (
            str(row.get("symbol") or ""), row.get("trigger_bar_timestamp") or 0))
        _JOB["failures"].sort(key=lambda row: (
            str(row.get("symbol") or ""), str(row.get("reason") or "")))
        audit_session_date = (_JOB.get("results") or [{}])[0].get("session_date") or str(_JOB.get("started_at") or "")[:10]
        current_setups = list(_JOB["potential_setups"])
    scanner_read_error = None
    try:
        scanner_records = _load_scanner_records(audit_session_date) if audit_session_date else []
    except Exception as exc:
        scanner_records = []
        scanner_read_error = type(exc).__name__ + ": " + str(exc)[:180]
    reconciliation_counts = {}
    reconciled_setups = []
    for setup in current_setups:
        enriched = dict(setup)
        comparison = reconcile_scanner_pattern(enriched, scanner_records)
        enriched["scanner_reconciliation"] = comparison
        reconciliation_counts[comparison["status"]] = reconciliation_counts.get(comparison["status"], 0) + 1
        reconciled_setups.append(enriched)
    with _LOCK:
        _JOB["potential_setups"] = reconciled_setups
        _JOB["scanner_reconciliation"] = {
            "scan_cycles_found": sum(1 for x in scanner_records if x.get("evidence_source") == "STRATEGY_SCAN_CYCLE"),
            "summary_only_cycles": sum(1 for x in scanner_records if x.get("evidence_source") == "AUTOMATIC_PAPER_SCAN_SUMMARY"),
            "records_found": len(scanner_records), "patterns_compared": len(reconciled_setups),
            "counts_by_status": reconciliation_counts,
            "status": ("UNAVAILABLE" if scanner_read_error else
                       "AVAILABLE" if any(x.get("outcomes") for x in scanner_records) else
                       "SUMMARY_ONLY" if scanner_records else "NO_HISTORICAL_SCAN_RECORDS"),
            "read_error": scanner_read_error,
            "note": ("Scanner journal could not be read: " + scanner_read_error if scanner_read_error else
                     "Exact trigger-bar matches are distinguished from nearby scans and missing historical evidence. Older automatic summaries contain no per-symbol decisions."),
        }
        # Completion is based on actual replay coverage, never merely on the
        # absence of raised exceptions. A returned NO_BARS_EVALUATED result is
        # not a successful symbol replay.
        replay_results = list(_JOB.get("results") or [])
        evaluated_symbols = sum(
            1 for row in replay_results
            if int(row.get("bars_evaluated") or 0) > 0
            and str(row.get("coverage_status") or "").upper()
                in {"EVALUATED", "PARTIAL_SESSION"}
        )
        fully_covered_symbols = sum(
            1 for row in replay_results
            if int(row.get("bars_evaluated") or 0) > 0
            and str(row.get("coverage_status") or "").upper() == "EVALUATED"
        )
        bars_evaluated = sum(int(row.get("bars_evaluated") or 0) for row in replay_results)
        expected_symbols = int(_JOB.get("symbols_total") or 0)
        all_symbols_evaluated = (
            expected_symbols > 0
            and fully_covered_symbols == expected_symbols
            and len(replay_results) == expected_symbols
            and not _JOB["failures"]
        )
        if all_symbols_evaluated:
            final_status = "COMPLETE"
        elif evaluated_symbols > 0:
            final_status = "PARTIAL"
        else:
            final_status = "ERROR"
        _JOB["status"] = final_status
        _JOB["stage"] = final_status
        _JOB["replay_coverage"] = {
            "expected_symbols": expected_symbols,
            "symbols_with_evaluated_bars": evaluated_symbols,
            "symbols_fully_covered": fully_covered_symbols,
            "symbols_with_partial_session_coverage": sum(
                1 for row in replay_results
                if str(row.get("coverage_status") or "").upper() == "PARTIAL_SESSION"
            ),
            "symbols_without_evaluated_bars": max(0, expected_symbols - evaluated_symbols),
            "bars_evaluated": bars_evaluated,
            "status": final_status,
        }
        _JOB["progress_pct"] = 100.0
        _JOB["heartbeat_at"] = datetime.now(IST).isoformat()
        _JOB["completed_at"] = datetime.now(IST).isoformat()
        audit_payload = {
            "job_id": _JOB["job_id"], "status": _JOB["status"],
            "symbols_total": _JOB["symbols_total"], "symbols_done": _JOB["symbols_done"],
            "results": _JOB["results"], "replay_coverage": _JOB["replay_coverage"],
            "potential_setups": _JOB["potential_setups"],
            "scanner_reconciliation": _JOB["scanner_reconciliation"],
            "failures": _JOB["failures"], "entry_authorized": False,
            "live_orders_enabled": False, "classification": "RESEARCH_PATTERN_ONLY",
        }
    try:
        from core.journal import append_event
        append_event("MISSED_TRADE_AUDIT_COMPLETED", audit_payload)
        with _LOCK:
            _JOB["journal_persisted"] = True
    except Exception:
        with _LOCK:
            _JOB["journal_persisted"] = False


def _set_deferred(queued_at=None, *, stage="WAITING_FOR_FYERS_AUTH", detail=None):
    with _LOCK:
        if _JOB.get("status") == "RUNNING":
            return
        _JOB.update({"status": "QUEUED",
                     "stage": stage,
                     "detail": detail or (
                         "Waiting for FYERS read-only REST authentication before "
                         "historical requests are dispatched."
                     ),
                     "queued_at": queued_at or _JOB.get("queued_at") or datetime.now(IST).isoformat(),
                     "started_at": None, "completed_at": None,
                     "entry_authorized": False, "live_orders_enabled": False})


def _mark_start_error(message):
    with _LOCK:
        _JOB.update({"status": "ERROR", "completed_at": datetime.now(IST).isoformat(),
                     "failures": [{"symbol": "SCHEDULER", "reason": str(message)[:240]}],
                     "entry_authorized": False, "live_orders_enabled": False})


def _start_audit_now():
    global _AUDIT_THREAD
    with _LOCK:
        if _AUDIT_THREAD and _AUDIT_THREAD.is_alive():
            return snapshot()
        job_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        queued_at = datetime.now(IST).isoformat()
        _JOB.update({"status": "QUEUED", "stage": "QUEUED", "progress_pct": 0,
                     "history_symbols_done": 0, "replay_symbols_done": 0,
                     "heartbeat_at": queued_at, "job_id": job_id, "started_at": queued_at,
                     "queued_at": _JOB.get("queued_at"), "completed_at": None,
                     "symbols_total": len(WATCHLIST), "symbols_done": 0,
                     "results": [], "potential_setups": [], "failures": [],
                     "scanner_reconciliation": {"status": "PENDING", "scan_cycles_found": 0,
                         "summary_only_cycles": 0, "records_found": 0, "patterns_compared": 0,
                         "counts_by_status": {}},
                     "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False})
    thread = Thread(target=_run_job, args=(job_id, list(WATCHLIST.keys())),
                    name="missed-trade-audit", daemon=True)
    _AUDIT_THREAD = thread
    thread.start()
    return snapshot()


def start_audit():
    """Queue an operator-requested audit; dispatch waits for FYERS REST authentication."""
    from services.deferred_research_scheduler import request
    return request("missed_trade_audit")
