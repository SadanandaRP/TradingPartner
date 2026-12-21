"""Single-instance FYERS SymbolUpdate socket and validated local candle cache.

This feed is read-only. It never authorizes an entry; final paper entries still
require the existing REST depth, risk, session, instrument and release gates.
"""
from __future__ import annotations

import logging
import math
import os
import queue
import tempfile
import threading
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from services.market_data import WATCHLIST
from services.candle_integrity import classify_candle

_logger = logging.getLogger("tradingpartner.fyers_socket")
_IST = ZoneInfo("Asia/Kolkata")
_INDEX_SYMBOLS = ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX")
_INDEX_MAX_FEED_AGE_SECONDS = 60
_INDEX_FUTURE_TOLERANCE_SECONDS = 2
_SYMBOLS = tuple(WATCHLIST.values()) + _INDEX_SYMBOLS
_LOCK = threading.RLock()
# One global candle-build lock guarantees that only one symbol is aggregated at a time.
_SYMBOL_EVENT_LOCKS = {symbol: threading.RLock() for symbol in _SYMBOLS}
_CANDLE_BUILD_LOCK = threading.RLock()
# Exclusive in-process ownership of live candle state. SDK callbacks remain
# enqueue-only; queued tick application and candle construction serialize here.
_SOCKET_CANDLE_OWNERSHIP_LOCK = threading.RLock()
# Own the complete universe cycle: no second caller may interleave timeframe passes.
_CANDLE_PASS_LOCK = threading.Lock()
# Rolling-indicator handoff is isolated from the socket data lock. Only freshly
# constructed completed derived bars are copied into this small side buffer.
_ROLLING_CANDLE_UPDATES_LOCK = threading.Lock()
_ROLLING_CANDLE_UPDATES = {}
_ROLLING_CANDLE_GENERATION = 0
_ROLLING_FEED_GENERATION = 0
_CANDLE_BUILD_STATE = {
    "active_symbol": None, "last_symbol": None, "stage": "IDLE",
    "started_at": None, "completed_at": None,
    "initial_pass_complete": False, "initial_pass_symbols_checked": 0,
    "initial_15m_construction_complete": False, "initial_15m_construction_completed_at": None,
    "initial_15m_symbols_missing": [],
    "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
    "initial_pass_started_at": None, "initial_pass_completed_at": None,
    "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
    "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
    "phase_timings": {key: {"started_at": None, "completed_at": None, "duration_ms": None} for key in ("1m", "5m", "15m", "validation")},
    "between_passes_ms": {"1m_to_5m": None, "5m_to_15m": None, "15m_to_validation": None},
    "cycle_timing": {"started_at": None, "completed_at": None, "duration_ms": None},
    "builder_wakeups": 0, "cycles_started": 0, "cycles_completed": 0,
    "last_builder_wakeup_at": None,
    "feed_generation_started_at": None,
    "last_cycle_timing": {"started_at": None, "completed_at": None, "duration_ms": None},
    "last_phase_timings": {key: {"started_at": None, "completed_at": None, "duration_ms": None} for key in ("1m", "5m", "15m", "validation")},
}
# Validation is a distinct, universe-wide phase after all 15m construction.
# Results are published atomically; snapshots only read this completed audit.
_CANDLE_VALIDATION_STATE = {
    "status": "PENDING", "generation": 0, "started_at": None,
    "completed_at": None, "symbols_checked": 0,
    "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
    "results": {},
    "last_error": None,
}
# Structural source-chain diagnostics are published incrementally by the
# candle worker, independently of the all-symbol validation result.
_CANDLE_CONSTRUCTION_DIAGNOSTICS: dict[str, dict[str, dict]] = {}
_CANDLE_CONSTRUCTION_DIAGNOSTICS_LOCK = threading.RLock()
# Serialize start/stop transitions; the data lock remains dedicated to snapshots.
_lifecycle_lock = threading.RLock()
# OS-level exclusive ownership prevents a second app process from opening a
# competing FYERS socket for this checkout. The OS releases it on process exit.
_SOCKET_PROCESS_LOCK_HANDLE = None
_socket = None
_thread = None
_quotes: dict[str, dict] = {}
_depth_quotes: dict[str, dict] = {}
_candles: dict[tuple[str, int], dict[int, dict]] = {}
# Validated provider candles are tracked separately from tick-built local bars.
# They are a read-only bootstrap/fallback, never mislabeled as socket-built data.
_history_candles: dict[tuple[str, int], dict[int, dict]] = {}
_last_day_volume: dict[str, int] = {}
_last_volume_date: dict[str, str] = {}
_last_volume_timestamp: dict[str, int] = {}
# Independent cumulative-volume evidence for each live 5m bucket. 1m volume
# attribution can be ambiguous across minute boundaries even when the complete
# 5m bucket is provable from observations contained within that 5m interval.
_five_minute_volume_buckets: dict[tuple[str, int], dict] = {}
# Per-symbol timestamp index avoids scanning the entire multi-symbol volume
# cache while holding the hot 1m ingestion lock.
_five_minute_volume_bucket_stamps: dict[str, set[int]] = {}
# A mid-session counter reset invalidates cumulative-session RVOL until next day.
_session_volume_counter_integrity: dict[str, dict] = {}
_last_trade_timestamp: dict[str, int] = {}
_last_observation_timestamp: dict[str, int] = {}
# Bounded, payload-free diagnostics for the tick -> candle pipeline.
_candle_trace = {
    "messages_by_type": {}, "accepted_ticks": 0, "rejected_ticks": 0,
    "rejections_by_reason": {}, "bars_created": 0, "last_event_at": None,
    "processing": {
        "messages": 0, "last_duration_ms": 0.0, "max_duration_ms": 0.0,
        "last_lock_wait_ms": 0.0, "max_lock_wait_ms": 0.0,
        "last_lock_hold_ms": 0.0, "max_lock_hold_ms": 0.0,
        "symbols": {},
    },
    "symbols": {},
}
# Bounded transport/callback diagnostics. Provider payloads are never retained.
_socket_diagnostics = {
    "raw_messages_received": 0, "callback_errors": 0,
    "callback_duration_ms_last": None, "callback_duration_ms_max": 0.0,
    "reconnect_count": 0, "last_disconnect_at": None,
    "last_connect_at": None, "last_feed_gap_at": None,
    "last_reconnect_duration_seconds": None,
    "subscription_requests": {}, "subscription_acknowledgement": "NOT_EXPOSED_BY_SDK_CALLBACK",
    "symbol_subscriptions": {}, "symbol_callbacks": {},
}
def _classify_missing_minute(minute_stamp, callback_evidence, disconnect_at=None):
    """Classify a missing minute only from evidence attributable to that minute."""
    evidence = callback_evidence if isinstance(callback_evidence, dict) else {}
    # Callback evidence is grouped by local receipt minute. Compare the
    # exchange/source timestamp separately so delayed updates are not mistaken
    # for activity in the receipt minute. Older snapshots retain the legacy key.
    source_stamp = evidence.get(
        "latest_source_timestamp", evidence.get("latest_trade_timestamp")
    )
    if (
        int(evidence.get("symbol_update_count") or 0) > 0
        and source_stamp is not None
        and int(source_stamp) < int(minute_stamp)
    ):
        return "NO_TRADE"
    try:
        disconnected = float(disconnect_at)
    except (TypeError, ValueError, OverflowError):
        disconnected = None
    if disconnected is not None and int(minute_stamp) <= disconnected < int(minute_stamp) + 60:
        return "FEED_GAP"
    return "UNCONFIRMED"


def _one_minute_session_continuity_diagnostic(
    rows, callback_minute_observations, disconnect_at, now_epoch, *,
    generation_started_at=None, source_minute_observations=None,
    calendar_available=True, holidays=None,
):
    """Build read-only 1m coverage diagnostics for elapsed NSE session minutes.

    This function only classifies already-published rows. It never creates,
    finalizes, repairs, or mutates candles.
    """
    now = float(now_epoch)
    local_now = datetime.fromtimestamp(now, timezone.utc).astimezone(_IST)
    session_date = local_now.date()
    session_open = int(datetime.combine(
        session_date, datetime.min.time(), tzinfo=_IST,
    ).replace(hour=9, minute=15).timestamp())
    session_close = int(datetime.combine(
        session_date, datetime.min.time(), tzinfo=_IST,
    ).replace(hour=15, minute=30).timestamp())
    holiday_dates = holidays if isinstance(holidays, set) else set(holidays or ())
    is_trading_day = bool(
        calendar_available
        and session_date.weekday() < 5
        and session_date.isoformat() not in holiday_dates
    )

    if not calendar_available:
        session_state = "CALENDAR_UNVERIFIED"
        session_reason = "NSE holiday calendar is unavailable; session coverage is not inferred."
    elif not is_trading_day:
        session_state = "NON_TRADING_DAY"
        session_reason = "The date is a weekend or a configured NSE exchange holiday."
    else:
        session_state = "TRADING_DAY"
        session_reason = None

    valid_rows = []
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        try:
            stamp = int(row.get("timestamp"))
            ticks = row.get("ticks")
        except (TypeError, ValueError, OverflowError):
            continue
        if (
            stamp < session_open or stamp >= session_close
            or row.get("source") != "FYERS_SOCKET_1M"
            or not isinstance(ticks, int) or isinstance(ticks, bool) or ticks <= 0
        ):
            continue
        row_date = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST).date()
        if row_date == session_date:
            valid_rows.append((stamp, row))

    elapsed_rows = [
        (stamp, row) for stamp, row in valid_rows if stamp + 76 <= now
    ]
    observed_stamps = {stamp for stamp, _ in elapsed_rows}
    completed_stamps = {
        stamp for stamp, row in elapsed_rows if row.get("complete") is True
    }
    unconfirmed_stamps = observed_stamps - completed_stamps

    # A 16s close grace matches the live builder's late-tick acceptance
    # window; do not report the just-ended minute as missing/unconfirmed yet.
    latest_closed_minute = min(
        int((now - 76) // 60) * 60,
        session_close - 60,
    )
    expected_stamps = (
        set(range(session_open, latest_closed_minute + 1, 60))
        if is_trading_day and latest_closed_minute >= session_open
        else set()
    )
    missing_stamps = expected_stamps - observed_stamps
    callback_evidence = callback_minute_observations if isinstance(callback_minute_observations, dict) else {}
    source_evidence = source_minute_observations if isinstance(source_minute_observations, dict) else {}

    def classify_missing(stamps):
        result = {"NO_TRADE": [], "FEED_GAP": [], "UNCONFIRMED": []}
        for stamp in sorted(stamps):
            evidence = callback_evidence.get(stamp) or {}
            classification = _classify_missing_minute(
                stamp, evidence, disconnect_at=disconnect_at,
            )
            result[classification].append(stamp)
        return result

    full_classifications = classify_missing(missing_stamps)
    full_unconfirmed = sorted(
        unconfirmed_stamps | set(full_classifications["UNCONFIRMED"])
    )
    current_minute_start = int(now // 60) * 60
    forming_stamps = sorted({
        stamp for stamp, row in valid_rows
        if (
            is_trading_day
            and stamp == current_minute_start
            and session_open <= stamp < session_close
            and row.get("complete") is not True
        )
    })

    # The rolling continuity window starts at the first full minute in the
    # active socket generation. Minutes before that point cannot be expected
    # from the cleared in-memory live-candle cache.
    try:
        generation_start = float(generation_started_at)
    except (TypeError, ValueError, OverflowError):
        generation_start = float(session_open)
    first_generation_minute = max(
        session_open, int((generation_start + 59) // 60) * 60,
    )
    recent_expected = [
        stamp for stamp in sorted(expected_stamps)
        if stamp >= first_generation_minute
    ][-30:]
    recent_expected_set = set(recent_expected)
    recent_missing_set = recent_expected_set - observed_stamps
    recent_classifications = classify_missing(recent_missing_set)
    recent_unconfirmed = sorted(
        (recent_expected_set & unconfirmed_stamps)
        | set(recent_classifications["UNCONFIRMED"])
    )
    recent_completed = sorted(recent_expected_set & completed_stamps)
    recent_no_trade = recent_classifications["NO_TRADE"]
    recent_feed_gaps = recent_classifications["FEED_GAP"]
    recent_forming = [stamp for stamp in forming_stamps]

    if not calendar_available:
        session_status = "CALENDAR_UNVERIFIED"
        status = "CALENDAR_UNVERIFIED"
        coverage_status = "SESSION_CALENDAR_UNVERIFIED"
    elif not is_trading_day:
        session_status = "NON_TRADING_DAY"
        status = "NON_TRADING_DAY"
        coverage_status = "NO_SESSION_EXPECTED"
    else:
        session_status = (
            "VALID"
            if expected_stamps and len(completed_stamps) == len(expected_stamps)
            else "DEGRADED" if expected_stamps
            else "WAITING"
        )
        # The headline status describes the displayed rolling 30-minute window.
        # Earlier session minutes remain visible in session_status but do not
        # keep a healthy recent window degraded after a mid-session app start.
        if not recent_expected:
            status = "WAITING"
        elif (
            len(recent_completed) == len(recent_expected)
            and not recent_no_trade
            and not recent_feed_gaps
            and not recent_unconfirmed
        ):
            status = "VALID"
        else:
            status = "DEGRADED"
        coverage_status = (
            "RECENT_WINDOW_CONTIGUOUS_COMPLETED"
            if status == "VALID"
            else "RECENT_WINDOW_INCOMPLETE_OR_UNCONFIRMED"
        )

    elapsed_row_by_stamp = {stamp: row for stamp, row in elapsed_rows}
    unconfirmed_details = []
    for stamp in full_unconfirmed:
        row = elapsed_row_by_stamp.get(stamp)
        # Defensive: diagnostic inputs can contain stale/malformed cache values.
        # Never let a non-dict row abort application startup.
        if not isinstance(row, dict):
            row = None
        evidence = callback_evidence.get(stamp)
        if not isinstance(evidence, dict):
            evidence = {}
        callback_count = int(evidence.get("symbol_update_count") or 0)
        if row is not None:
            reason = (
                row.get("minute_coverage_reason")
                or row.get("completion_reason")
                or "ELAPSED_ROW_NOT_MARKED_COMPLETE"
            )
        elif callback_count:
            reason = "CALLBACK_OBSERVED_BUT_NO_VALID_1M_ROW"
        else:
            reason = "NO_CALLBACK_EVIDENCE_TO_CONFIRM_NO_TRADE_OR_FEED_GAP"
        unconfirmed_details.append({
            "timestamp": stamp,
            "reason": reason,
            "minute_coverage_valid": row.get("minute_coverage_valid") if row is not None else None,
            "callback_updates": callback_count,
        })
    recent_unconfirmed_details = [
        detail for detail in unconfirmed_details
        if detail["timestamp"] in recent_expected_set
    ]
    # Per-minute evidence snapshot: diagnostic only; never changes bucket state.
    rows_by_stamp = {stamp: row for stamp, row in valid_rows}
    recent_minute_diagnostics = []
    for stamp in recent_expected:
        row = rows_by_stamp.get(stamp)
        evidence = source_evidence.get(stamp) or {}
        receipt_evidence_for_minute = callback_evidence.get(stamp) or {}
        recent_minute_diagnostics.append({
            "timestamp": stamp,
            "observed": row is not None,
            "ticks": int(row.get("ticks") or 0) if row else 0,
            "complete": row.get("complete") is True if row else False,
            "minute_coverage_valid": row.get("minute_coverage_valid") if row else None,
            "coverage_reason": (
                (
                    row.get("minute_coverage_reason")
                    or row.get("completion_reason")
                    or "COVERAGE_REASON_NOT_RECORDED"
                )
                if isinstance(row, dict)
                else "ROW_NOT_CREATED"
            ),
            "callback_updates": int(evidence.get("symbol_update_count") or 0),
            "receipt_callback_updates": int(receipt_evidence_for_minute.get("symbol_update_count") or 0),
            "latest_source_timestamp": evidence.get("latest_source_timestamp"),
            "timestamp_source": evidence.get("timestamp_source"),
        })
    recent_row_unconfirmed = sorted(recent_expected_set & unconfirmed_stamps)
    recent_unobserved_unconfirmed = sorted(
        set(recent_classifications["UNCONFIRMED"])
    )
    recent_start = recent_expected[0] if recent_expected else None
    recent_end = recent_expected[-1] if recent_expected else None
    return {
        "status": status,
        "recent_status": status,
        "session_status": session_status,
        "session_date": session_date.isoformat(),
        "session_state": session_state,
        "session_reason": session_reason,
        "session_open_timestamp": session_open if is_trading_day else None,
        "session_close_timestamp": session_close if is_trading_day else None,
        "completed_minutes": len(completed_stamps),
        "expected_minutes_from_open": len(expected_stamps),
        "missing_minutes": len(missing_stamps),
        "no_trade_minutes": len(full_classifications["NO_TRADE"]),
        "feed_gap_minutes": len(full_classifications["FEED_GAP"]),
        "unconfirmed_minutes": len(full_unconfirmed),
        "no_trade_timestamps": full_classifications["NO_TRADE"][:30],
        "feed_gap_timestamps": full_classifications["FEED_GAP"][:30],
        "unconfirmed_timestamps": full_unconfirmed[:30],
        "unconfirmed_details": unconfirmed_details[:30],
        "feed_generation_started_at": generation_start,
        "first_expected_generation_minute": first_generation_minute,
        "recent_window_start": recent_start,
        "recent_window_end": recent_end,
        "recent_expected_minutes": len(recent_expected),
        "recent_observed_minutes": len(recent_expected_set & observed_stamps),
        "recent_completed_minutes": len(recent_completed),
        "recent_completed_timestamps": recent_completed,
        "recent_forming_minutes": len(recent_forming),
        "recent_missing_minutes": len(recent_no_trade),
        "recent_no_trade_minutes": len(recent_no_trade),
        "recent_feed_gap_minutes": len(recent_feed_gaps),
        "recent_unconfirmed_minutes": len(recent_unconfirmed),
        "recent_row_unconfirmed_minutes": len(recent_row_unconfirmed),
        "recent_unobserved_unconfirmed_minutes": len(recent_unobserved_unconfirmed),
        "recent_row_unconfirmed_timestamps": recent_row_unconfirmed[:30],
        "recent_unobserved_unconfirmed_timestamps": recent_unobserved_unconfirmed[:30],
        "recent_missing_timestamps": recent_no_trade[:30],
        "recent_no_trade_timestamps": recent_no_trade[:30],
        "recent_feed_gap_timestamps": recent_feed_gaps[:30],
        "recent_unconfirmed_timestamps": recent_unconfirmed[:30],
        "recent_unconfirmed_details": recent_unconfirmed_details[:30],
        "recent_forming_timestamps": recent_forming[:30],
        "recent_expected_timestamps": recent_expected,
        "recent_minute_diagnostics": recent_minute_diagnostics,
        "recent_window_status": (
            "READY" if recent_expected else
            "OUTSIDE_REGULAR_SESSION" if is_trading_day else session_state
        ),
        "coverage_status": coverage_status,
        "session_coverage_status": (
            "SESSION_CONTIGUOUS_COMPLETED" if session_status == "VALID"
            else "SESSION_INCOMPLETE_OR_UNCONFIRMED"
        ),
        "unobserved_intervals_are_not_proof_of_feed_loss": True,
        "classification_is_diagnostic_only": True,
        "first_timestamp": min(observed_stamps) if observed_stamps else None,
        "latest_timestamp": max(observed_stamps) if observed_stamps else None,
        "source": "COMPLETION_FLAGGED_SOCKET_1M_ROWS_PLUS_RAW_CALLBACK_MINUTE_EVIDENCE",
    }


def _trace_candle(symbol, event, reason=None, *, message_type=None, stamp=None):
    now = time.time()
    with _LOCK:
        if message_type:
            key = str(message_type) if message_type in ("sf", "if", "dp") else "OTHER"
            _candle_trace["messages_by_type"][key] = int(_candle_trace["messages_by_type"].get(key, 0)) + 1
        if event == "accepted":
            _candle_trace["accepted_ticks"] += 1
        elif event == "rejected":
            _candle_trace["rejected_ticks"] += 1
            reason = reason or "UNSPECIFIED"
            counts = _candle_trace["rejections_by_reason"]
            counts[reason] = int(counts.get(reason, 0)) + 1
        symbol_key = symbol if isinstance(symbol, str) and symbol in _SYMBOLS else "UNKNOWN"
        row = _candle_trace["symbols"].setdefault(symbol_key, {})
        row.update({
            "last_event": event, "last_reason": reason,
            "last_event_at": now, "last_exchange_timestamp": stamp,
            **({"last_message_type": message_type} if message_type else {}),
        })
        row["accepted_ticks"] = int(row.get("accepted_ticks", 0)) + (event == "accepted")
        row["rejected_ticks"] = int(row.get("rejected_ticks", 0)) + (event == "rejected")
        if message_type:
            type_counts = row.setdefault("messages_by_type", {})
            type_counts[key] = int(type_counts.get(key, 0)) + 1
        if event == "rejected":
            reasons = row.setdefault("rejections_by_reason", {})
            reasons[reason] = int(reasons.get(reason, 0)) + 1
            row["last_rejection_reason"] = reason
        _candle_trace["last_event_at"] = now

_recovery_cancel = threading.Event()
_stopping = threading.Event()

# The SDK callback only enqueues immutable message copies. A bounded queue keeps
# callback latency predictable; overflow latches a fail-closed data-gap state.
_MESSAGE_QUEUE_MAXSIZE = 20000
# One FIFO price worker avoids competing writers contending on the shared
# quote/candle state lock. SDK callbacks remain enqueue-only; depth stays isolated.
_MESSAGE_QUEUE_WORKERS = 1
_MESSAGE_QUEUE_SHARD_SIZE = (_MESSAGE_QUEUE_MAXSIZE + _MESSAGE_QUEUE_WORKERS - 1) // _MESSAGE_QUEUE_WORKERS
_MESSAGE_QUEUES = tuple(
    queue.Queue(maxsize=_MESSAGE_QUEUE_SHARD_SIZE)
    for _ in range(_MESSAGE_QUEUE_WORKERS)
)
_DEPTH_MESSAGE_QUEUE = queue.Queue(maxsize=10000)
_DEPTH_QUEUE_WORKER = None
_QUEUE_DIAGNOSTICS_LOCK = threading.RLock()
_CALLBACK_DIAGNOSTICS_LOCK = threading.RLock()
_CALLBACK_DIAGNOSTICS = {
    "raw_messages_received": 0, "callback_errors": 0,
    "callback_duration_ms_last": None, "callback_duration_ms_max": 0.0,
    "symbol_callbacks": {},
}
# Bounded raw callback evidence; diagnostic only, never used to create candles.
_CALLBACK_MINUTE_OBSERVATIONS = {}
_CALLBACK_SOURCE_MINUTE_OBSERVATIONS = {}
_QUEUE_OVERFLOW_EVENT = threading.Event()
_DEPTH_QUEUE_OVERFLOW_EVENT = threading.Event()
_DEPTH_QUEUE_DIAGNOSTICS = {
    "capacity": 10000, "enqueued": 0, "processed": 0,
    "overflow_count": 0, "overflow_latched": False,
    "worker_errors": 0, "pending": 0, "max_pending": 0,
    "last_queue_age_ms": None, "max_queue_age_ms": 0.0,
}
_SYMBOL_QUEUE_INDEX = {
    symbol: index % _MESSAGE_QUEUE_WORKERS
    for index, symbol in enumerate(_SYMBOLS)
}
_pipeline_stop = threading.Event()
_pipeline_worker_generation = 0
_candle_builder_wakeup = threading.Event()
_generation_process_lock = threading.RLock()
_message_worker_threads = {}
_candle_builder_thread = None
_pipeline_watchdog_thread = None
_last_finalized_minute_boundary: dict[str, int] = {}
_DERIVED_CANDLE_RETRY_SCAN_AT = 0.0
_queue_diagnostics = {
    "capacity": _MESSAGE_QUEUE_MAXSIZE, "enqueued": 0, "processed": 0,
    "overflow_count": 0, "dropped_after_overflow": 0,
    "worker_errors": 0, "last_queue_age_ms": None,
    "max_queue_age_ms": 0.0, "overflow_latched": False,
}
_queue_shard_diagnostics = {
    str(index): {
        "capacity": _MESSAGE_QUEUE_SHARD_SIZE, "enqueued": 0,
        "processed": 0, "worker_errors": 0, "overflow_count": 0,
        "pending": 0, "max_pending": 0, "last_processed_at": None,
        "last_queue_age_ms": None, "max_queue_age_ms": 0.0,
    }
    for index in range(_MESSAGE_QUEUE_WORKERS)
}


def _apply_price_queue_overflow():
    """Latch a candle-data gap without changing the underlying socket transport state."""
    if not _QUEUE_OVERFLOW_EVENT.is_set():
        return
    with _QUEUE_DIAGNOSTICS_LOCK:
        first_overflow = not _queue_diagnostics.get("overflow_latched")
        if first_overflow:
            _queue_diagnostics["overflow_count"] += 1
        _queue_diagnostics["overflow_latched"] = True
    if first_overflow:
        _invalidate_active_five_minute_volume_buckets("LOCAL_QUEUE_DATA_GAP")
        with _LOCK:
            _socket_diagnostics["last_feed_gap_at"] = time.time()
            # A local dropped-event gap is not a transport reconnect.
            # Keep the socket connected and let clean symbols continue scanning.
            _state.update(status="DEGRADED", local_queue_data_gap=True,
                          last_error="MESSAGE_QUEUE_OVERFLOW_DATA_GAP")
    _QUEUE_OVERFLOW_EVENT.clear()


def _message_queue_worker(message_queue, shard_index, pipeline_generation):
    """Consume price/index events only; keep SDK callbacks and candle builds isolated."""
    shard_key = str(shard_index)
    while (
        pipeline_generation == _pipeline_worker_generation
        and not _pipeline_stop.is_set()
    ):
        try:
            queued_at, generation, message = message_queue.get(timeout=0.25)
        except queue.Empty:
            _apply_price_queue_overflow()
            continue
        try:
            _apply_price_queue_overflow()
            age_ms = max(0.0, (time.perf_counter() - queued_at) * 1000.0)
            with _QUEUE_DIAGNOSTICS_LOCK:
                shard = _queue_shard_diagnostics[shard_key]
                shard["pending"] = message_queue.qsize()
                shard["last_queue_age_ms"] = round(age_ms, 3)
                shard["max_queue_age_ms"] = round(max(float(shard["max_queue_age_ms"]), age_ms), 3)
                _queue_diagnostics["last_queue_age_ms"] = round(age_ms, 3)
                _queue_diagnostics["max_queue_age_ms"] = round(max(float(_queue_diagnostics["max_queue_age_ms"]), age_ms), 3)
            with _generation_process_lock:
                with _LOCK:
                    current_generation = int(_state.get("feed_generation") or 0)
                if generation != current_generation:
                    handled = False
                else:
                    handled = handle_message(message)
            if handled and isinstance(message, dict) and message.get("type") in {"sf", "if"}:
                _candle_builder_wakeup.set()
            with _QUEUE_DIAGNOSTICS_LOCK:
                _queue_diagnostics["processed"] += 1
                shard = _queue_shard_diagnostics[shard_key]
                shard["processed"] += 1
                shard["pending"] = message_queue.qsize()
                shard["last_processed_at"] = time.time()
        except Exception:
            with _QUEUE_DIAGNOSTICS_LOCK:
                _queue_diagnostics["worker_errors"] += 1
                _queue_shard_diagnostics[shard_key]["worker_errors"] += 1
            _logger.exception("Queued FYERS price message processing failed.")
        finally:
            message_queue.task_done()


def _depth_message_queue_worker(pipeline_generation):
    """Process depth updates independently so depth bursts cannot starve price ticks."""
    while (
        pipeline_generation == _pipeline_worker_generation
        and not _pipeline_stop.is_set()
    ):
        try:
            queued_at, generation, message = _DEPTH_MESSAGE_QUEUE.get(timeout=0.25)
        except queue.Empty:
            if _DEPTH_QUEUE_OVERFLOW_EVENT.is_set():
                with _QUEUE_DIAGNOSTICS_LOCK:
                    _DEPTH_QUEUE_DIAGNOSTICS["overflow_latched"] = True
                _DEPTH_QUEUE_OVERFLOW_EVENT.clear()
            continue
        try:
            age_ms = max(0.0, (time.perf_counter() - queued_at) * 1000.0)
            with _QUEUE_DIAGNOSTICS_LOCK:
                _DEPTH_QUEUE_DIAGNOSTICS["pending"] = _DEPTH_MESSAGE_QUEUE.qsize()
                _DEPTH_QUEUE_DIAGNOSTICS["last_queue_age_ms"] = round(age_ms, 3)
                _DEPTH_QUEUE_DIAGNOSTICS["max_queue_age_ms"] = round(
                    max(float(_DEPTH_QUEUE_DIAGNOSTICS["max_queue_age_ms"]), age_ms), 3
                )
            with _generation_process_lock:
                with _LOCK:
                    current_generation = int(_state.get("feed_generation") or 0)
                if generation == current_generation:
                    handle_message(message)
            with _QUEUE_DIAGNOSTICS_LOCK:
                _DEPTH_QUEUE_DIAGNOSTICS["processed"] += 1
                _DEPTH_QUEUE_DIAGNOSTICS["pending"] = _DEPTH_MESSAGE_QUEUE.qsize()
        except Exception:
            with _QUEUE_DIAGNOSTICS_LOCK:
                _DEPTH_QUEUE_DIAGNOSTICS["worker_errors"] += 1
            _logger.exception("Queued FYERS depth message processing failed.")
        finally:
            _DEPTH_MESSAGE_QUEUE.task_done()
            if _DEPTH_QUEUE_OVERFLOW_EVENT.is_set():
                with _QUEUE_DIAGNOSTICS_LOCK:
                    _DEPTH_QUEUE_DIAGNOSTICS["overflow_latched"] = True
                _DEPTH_QUEUE_OVERFLOW_EVENT.clear()


def _candle_builder_worker(pipeline_generation):
    """Run the sole sequential 1m -> 5m -> 15m candle builder."""
    while (
        pipeline_generation == _pipeline_worker_generation
        and not _pipeline_stop.is_set()
    ):
        _candle_builder_wakeup.wait(timeout=0.25)
        _candle_builder_wakeup.clear()
        if (
            pipeline_generation != _pipeline_worker_generation
            or _pipeline_stop.is_set()
        ):
            return
        with _LOCK:
            _CANDLE_BUILD_STATE["builder_wakeups"] = int(
                _CANDLE_BUILD_STATE.get("builder_wakeups") or 0
            ) + 1
            _CANDLE_BUILD_STATE["last_builder_wakeup_at"] = time.time()
        try:
            _finalize_due_candles()
        except Exception:
            with _LOCK:
                _CANDLE_BUILD_STATE["last_error"] = "CANDLE_BUILDER_WORKER_EXCEPTION"
            _logger.exception("Sequential FYERS candle pass failed.")

def _message_queue_for_symbol(symbol):
    """Return the stable FIFO shard assigned to a symbol."""
    return _MESSAGE_QUEUES[_SYMBOL_QUEUE_INDEX.get(symbol, 0)]


def _initial_1m_history_pass_ready() -> bool:
    """Keep live candle construction independent of the optional REST bootstrap.

    The canonical live pipeline is built from observed socket ticks. A slow,
    rate-limited, or retrying history bootstrap must never hold the sequential
    1m -> 5m -> 15m audit hostage. Validated provider history remains isolated
    in its own cache and is not required to start the live candle passes.
    """
    return True


def _finalize_completed_one_minute_bars(now_epoch: float | None = None) -> int:
    """Close elapsed socket 1m bars without requiring another tick.

    A bar is promoted only when its interval has ended and its original
    socket-coverage validation passed. This never creates a bar or repairs
    an invalid/missing source interval.
    """
    now = time.time() if now_epoch is None else float(now_epoch)
    finalized = 0
    with _LOCK:
        for (symbol, minutes), rows in _candles.items():
            if minutes != 1 or symbol not in _SYMBOLS:
                continue
            for row in rows.values():
                if (
                    row.get("source") == "FYERS_SOCKET_1M"
                    and row.get("complete") is not True
                    and row.get("minute_coverage_valid") is True
                    # Keep the minute mutable through the 15s late-tick
                    # acceptance window, with a 1s finalization margin.
                    and int(row.get("timestamp") or 0) + 76 <= now
                ):
                    row["complete"] = True
                    row["completion_reason"] = "INTERVAL_CLOSED_AND_SOURCE_COVERAGE_VALID"
                    row["completed_at"] = now
                    finalized += 1
    return finalized


def _has_ready_derived_candle_work(symbol: str, now_epoch: float) -> bool:
    """Detect closed, source-complete 5m/15m buckets still needing publication.

    This is a retry trigger, not a relaxation of candle validity. It lets the
    250ms builder clock retry a derived bucket if a prior sequential pass was
    interrupted or its output was not published, without waiting for another
    1m boundary or another market tick.
    """
    with _LOCK:
        minute_rows = [
            dict(row) for row in _candles.get((symbol, 1), {}).values()
            if row.get("source") == "FYERS_SOCKET_1M"
        ]
        five_rows = {
            int(stamp): dict(row)
            for stamp, row in _candles.get((symbol, 5), {}).items()
        }
        fifteen_rows = dict(_candles.get((symbol, 15), {}))

    minute_groups = {}
    for row in minute_rows:
        try:
            stamp = int(row["timestamp"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        bucket = stamp - (stamp % 300)
        minute_groups.setdefault(bucket, {})[stamp] = row

    for bucket, constituents in minute_groups.items():
        expected = list(range(bucket, bucket + 300, 60))
        if (
            bucket + 300 <= now_epoch
            and all(stamp in constituents for stamp in expected)
            and all(
                constituents[stamp].get("complete") is True
                and constituents[stamp].get("minute_coverage_valid") is True
                for stamp in expected
            )
            and not (
                isinstance(five_rows.get(bucket), dict)
                and five_rows[bucket].get("complete") is True
            )
        ):
            return True

    fifteen_groups = {}
    for stamp, row in five_rows.items():
        if stamp % 300:
            continue
        bucket = stamp - (stamp % 900)
        fifteen_groups.setdefault(bucket, {})[stamp] = row

    for bucket, constituents in fifteen_groups.items():
        expected = [bucket, bucket + 300, bucket + 600]
        if (
            bucket + 900 <= now_epoch
            and all(stamp in constituents for stamp in expected)
            and all(constituents[stamp].get("complete") is True for stamp in expected)
            and not (
                isinstance(fifteen_rows.get(bucket), dict)
                and fifteen_rows[bucket].get("complete") is True
            )
        ):
            return True
    return False


def _finalize_due_candles():
    """Run one non-overlapping sequential candle cycle without blocking tick ingestion."""
    # Serialize builder cycles, but do not take the tick-worker ownership lock.
    # Live 1m updates use the short _LOCK-protected mutation path and must keep
    # progressing while this worker snapshots/builds derived 5m and 15m bars.
    with _CANDLE_PASS_LOCK:
        return _finalize_due_candles_locked()


def _finalize_due_candles_locked():
    """Run universe-wide candle passes in strict 1m -> 5m -> 15m order.

    The first audit is deferred until at least one completed 1m bar exists.
    Thereafter every newly completed 1m boundary triggers a full sequential
    universe pass. Missing source bars are never synthesized and never block
    the independent automatic scanner.
    """
    global _ROLLING_CANDLE_UPDATES, _ROLLING_CANDLE_GENERATION
    if _stopping.is_set() or _pipeline_stop.is_set():
        return

    symbols = list(_SYMBOLS)
    now_epoch = time.time()
    # The worker wakes on its short timer. Close elapsed 1m source bars here,
    # even when no later FYERS tick arrives for that symbol/minute.
    _finalize_completed_one_minute_bars(now_epoch)
    with _LOCK:
        initial_pass = not bool(_CANDLE_BUILD_STATE.get("initial_pass_complete"))
        due_by_symbol = {}
        global _DERIVED_CANDLE_RETRY_SCAN_AT
        retry_scan_due = now_epoch - _DERIVED_CANDLE_RETRY_SCAN_AT >= 5.0
        if retry_scan_due:
            _DERIVED_CANDLE_RETRY_SCAN_AT = now_epoch
        for symbol in symbols:
            minute_rows = _candles.get((symbol, 1), {})
            completed_stamps = [
                int(stamp) for stamp, row in minute_rows.items()
                if (
                    int(stamp) + 60 <= now_epoch
                    and row.get("source") == "FYERS_SOCKET_1M"
                    and row.get("complete") is True
                )
            ]
            latest_completed = max(completed_stamps) if completed_stamps else None
            new_minute_boundary = bool(
                latest_completed is not None
                and (
                    initial_pass
                    or latest_completed > _last_finalized_minute_boundary.get(symbol, 0)
                )
            )
            derived_work_ready = bool(
                retry_scan_due
                and not new_minute_boundary
                and _has_ready_derived_candle_work(symbol, now_epoch)
            )
            if new_minute_boundary or derived_work_ready:
                due_by_symbol[symbol] = (
                    latest_completed
                    if latest_completed is not None
                    else _last_finalized_minute_boundary.get(symbol, 0)
                )

        # Do not mark empty passes complete before the socket has produced
        # any completed 1m source data. The scanner remains independent.
        if not due_by_symbol:
            # No build cycle ran. Clear in-flight timing fields so the UI
            # cannot present the previous cycle's phase timings as a new pass.
            if initial_pass and _CANDLE_BUILD_STATE.get("initial_pass_started_at") is None:
                _CANDLE_BUILD_STATE["stage"] = "WAITING_FOR_1M_SOURCE"
            _CANDLE_BUILD_STATE["cycle_timing"] = {
                "started_at": None, "completed_at": None, "duration_ms": None,
            }
            _CANDLE_BUILD_STATE["phase_timings"] = {
                key: {"started_at": None, "completed_at": None, "duration_ms": None}
                for key in ("1m", "5m", "15m", "validation")
            }
            return
        # REST history bootstrap is deliberately non-blocking. The live
        # sequential passes audit only the canonical observed 1m socket rows;
        # provider history remains separate and cannot delay candle progress.

        _CANDLE_BUILD_STATE["timeframe_symbols_checked"] = {
            "1m": 0, "5m": 0, "15m": 0,
        }
        # Any new construction cycle invalidates the prior audit until all
        # three build passes and the following validation phase finish.
        _CANDLE_VALIDATION_STATE.update(status="STALE")
        # 1m failures are raised by live event workers before this audit starts.
        # Preserve those observations across the pass reset; 5m/15m failures
        # are generated synchronously inside their respective builder passes.
        prior_1m_failures = int(_CANDLE_BUILD_STATE["timeframe_failures"].get("1m", 0))
        prior_1m_symbols = list(_CANDLE_BUILD_STATE["last_pass_failed_symbols"].get("1m", []))
        _CANDLE_BUILD_STATE["timeframe_failures"] = {
            "1m": prior_1m_failures, "5m": 0, "15m": 0,
        }
        _CANDLE_BUILD_STATE["last_pass_failed_symbols"] = {
            "1m": prior_1m_symbols, "5m": [], "15m": [],
        }
        if initial_pass and _CANDLE_BUILD_STATE.get("initial_pass_started_at") is None:
            _CANDLE_BUILD_STATE["initial_pass_started_at"] = now_epoch

    # Only symbols with a newly completed 1m source need derived work.
    # Keep the three timeframe passes sequential; do not rebuild untouched symbols.
    build_symbols = [symbol for symbol in symbols if symbol in due_by_symbol]
    pass_prefix = "BUILDING" if initial_pass else "UPDATING"

    cycle_started_perf = time.perf_counter()
    cycle_started_at = time.time()
    with _LOCK:
        _CANDLE_BUILD_STATE["cycles_started"] = int(
            _CANDLE_BUILD_STATE.get("cycles_started") or 0
        ) + 1
        _CANDLE_BUILD_STATE["cycle_timing"] = {
            "started_at": cycle_started_at, "completed_at": None, "duration_ms": None,
        }

    def _start_timing_phase(name):
        started_at = time.time()
        started_perf = time.perf_counter()
        with _LOCK:
            _CANDLE_BUILD_STATE["phase_timings"][name] = {
                "started_at": started_at, "completed_at": None, "duration_ms": None,
            }
        return started_perf

    def _finish_timing_phase(name, started_perf):
        completed_at = time.time()
        duration_ms = round(max(0.0, time.perf_counter() - started_perf) * 1000.0, 3)
        with _LOCK:
            _CANDLE_BUILD_STATE["phase_timings"][name].update(
                completed_at=completed_at, duration_ms=duration_ms,
            )
        return time.perf_counter()

    def _finish_cycle_timing():
        completed_at = time.time()
        with _LOCK:
            _CANDLE_BUILD_STATE["cycle_timing"].update(
                completed_at=completed_at,
                duration_ms=round(max(0.0, time.perf_counter() - cycle_started_perf) * 1000.0, 3),
            )
            _CANDLE_BUILD_STATE["last_cycle_timing"] = dict(
                _CANDLE_BUILD_STATE["cycle_timing"]
            )
            _CANDLE_BUILD_STATE["last_phase_timings"] = {
                key: dict(value)
                for key, value in _CANDLE_BUILD_STATE["phase_timings"].items()
            }

    phase_started_perf = _start_timing_phase("1m")
    # PASS 1: audit every symbol's canonical completed 1m source.
    # 1m OHLC is created only from observed socket ticks in _update_candles_locked.
    for index, symbol in enumerate(symbols, start=1):
        if _pipeline_stop.is_set() or _stopping.is_set():
            return
        with _CANDLE_BUILD_LOCK:
            with _LOCK:
                _CANDLE_BUILD_STATE.update(
                    active_symbol=symbol, stage=f"{pass_prefix}_1M",
                    initial_pass_symbols_checked=index - 1,
                )
                boundary = due_by_symbol.get(symbol)
                if boundary is not None:
                    _last_finalized_minute_boundary[symbol] = max(
                        boundary, _last_finalized_minute_boundary.get(symbol, 0)
                    )
                _CANDLE_BUILD_STATE["timeframe_symbols_checked"]["1m"] = index
                _CANDLE_BUILD_STATE.update(
                    active_symbol=None, last_symbol=symbol,
                    initial_pass_symbols_checked=index,
                )

    previous_phase_end_perf = _finish_timing_phase("1m", phase_started_perf)
    phase_started_perf = _start_timing_phase("5m")
    with _LOCK:
        _CANDLE_BUILD_STATE["between_passes_ms"]["1m_to_5m"] = round(max(0.0, phase_started_perf - previous_phase_end_perf) * 1000.0, 3)

    # PASS 2: after the 1m audit, rebuild only symbols with new completed 1m data.
    for index, symbol in enumerate(build_symbols, start=1):
        if _pipeline_stop.is_set() or _stopping.is_set():
            return
        with _CANDLE_BUILD_LOCK:
            with _LOCK:
                _CANDLE_BUILD_STATE.update(
                    active_symbol=symbol, stage=f"{pass_prefix}_5M"
                )
            try:
                _rebuild_5m_candles_unlocked(symbol)
            except Exception:
                with _LOCK:
                    _CANDLE_BUILD_STATE["timeframe_failures"]["5m"] += 1
                    _CANDLE_BUILD_STATE["last_pass_failed_symbols"]["5m"].append(symbol)
                _logger.exception("5m candle construction failed for %s.", symbol)
            with _LOCK:
                _CANDLE_BUILD_STATE["timeframe_symbols_checked"]["5m"] = index
                _CANDLE_BUILD_STATE.update(active_symbol=None, last_symbol=symbol)

    previous_phase_end_perf = _finish_timing_phase("5m", phase_started_perf)
    phase_started_perf = _start_timing_phase("15m")
    with _LOCK:
        _CANDLE_BUILD_STATE["between_passes_ms"]["5m_to_15m"] = round(max(0.0, phase_started_perf - previous_phase_end_perf) * 1000.0, 3)

    # PASS 3: only after all eligible 5m work, build 15m for those same symbols.
    for index, symbol in enumerate(build_symbols, start=1):
        if _pipeline_stop.is_set() or _stopping.is_set():
            return
        with _CANDLE_BUILD_LOCK:
            with _LOCK:
                _CANDLE_BUILD_STATE.update(
                    active_symbol=symbol, stage=f"{pass_prefix}_15M"
                )
            try:
                _rebuild_15m_candles_unlocked(symbol)
            except Exception:
                with _LOCK:
                    _CANDLE_BUILD_STATE["timeframe_failures"]["15m"] += 1
                    _CANDLE_BUILD_STATE["last_pass_failed_symbols"]["15m"].append(symbol)
                _logger.exception("15m candle construction failed for %s.", symbol)
            with _LOCK:
                _CANDLE_BUILD_STATE["timeframe_symbols_checked"]["15m"] = index
                _CANDLE_BUILD_STATE.update(active_symbol=None, last_symbol=symbol)

    previous_phase_end_perf = _finish_timing_phase("15m", phase_started_perf)
    fifteen_minute_symbols_missing = _symbols_missing_usable_15m_candles(
        symbols, now_epoch=time.time(),
    )
    with _LOCK:
        pass_covered = (
            bool(build_symbols)
            and int(_CANDLE_BUILD_STATE["timeframe_symbols_checked"].get("15m") or 0) == len(build_symbols)
            and int(_CANDLE_BUILD_STATE["timeframe_failures"].get("15m") or 0) == 0
        )
        _CANDLE_BUILD_STATE["initial_15m_symbols_missing"] = list(fifteen_minute_symbols_missing)
        if pass_covered and not fifteen_minute_symbols_missing:
            _CANDLE_BUILD_STATE.update(
                initial_15m_construction_complete=True,
                initial_15m_construction_completed_at=(
                    _CANDLE_BUILD_STATE.get("initial_15m_construction_completed_at")
                    or time.time()
                ),
            )
    phase_started_perf = _start_timing_phase("validation")
    with _LOCK:
        _CANDLE_BUILD_STATE["between_passes_ms"]["15m_to_validation"] = round(max(0.0, phase_started_perf - previous_phase_end_perf) * 1000.0, 3)

    # Validation is deliberately downstream of the complete 15m universe pass.
    # It must never overlap 1m/5m/15m construction or be triggered by snapshots.
    with _LOCK:
        _CANDLE_BUILD_STATE.update(
            active_symbol=None, stage="VALIDATING_1M",
            completed_at=None,
        )
    try:
        validation_complete = _validate_completed_candles(
            symbols, now_epoch=time.time(),
        )
    except Exception:
        _logger.exception("Post-build candle validation did not complete.")
        _finish_timing_phase("validation", phase_started_perf)
        _finish_cycle_timing()
        with _LOCK:
            _CANDLE_BUILD_STATE.update(
                active_symbol=None, stage="VALIDATION_FAILED",
            )
        return
    _finish_timing_phase("validation", phase_started_perf)
    if not validation_complete:
        _finish_cycle_timing()
        with _LOCK:
            _CANDLE_BUILD_STATE.update(
                active_symbol=None, stage="VALIDATION_WAITING_FOR_NEXT_BUILD",
            )
        return

    with _LOCK:
        completed_at = time.time()
        _CANDLE_BUILD_STATE["cycle_timing"].update(
            completed_at=completed_at,
            duration_ms=round(max(0.0, time.perf_counter() - cycle_started_perf) * 1000.0, 3),
        )
        _CANDLE_BUILD_STATE["cycles_completed"] = int(
            _CANDLE_BUILD_STATE.get("cycles_completed") or 0
        ) + 1
        _CANDLE_BUILD_STATE["last_cycle_timing"] = dict(
            _CANDLE_BUILD_STATE["cycle_timing"]
        )
        _CANDLE_BUILD_STATE["last_phase_timings"] = {
            key: dict(value)
            for key, value in _CANDLE_BUILD_STATE["phase_timings"].items()
        }
        _CANDLE_BUILD_STATE.update(
            active_symbol=None,
            stage=(
                "INITIAL_PASS_COMPLETE_WITH_ERRORS"
                if initial_pass and any(_CANDLE_BUILD_STATE["timeframe_failures"].values())
                else "INITIAL_PASS_COMPLETE" if initial_pass else "IDLE"
            ),
            initial_pass_symbols_checked=len(symbols),
            initial_pass_complete=True,
            completed_at=completed_at,
            **({"initial_pass_completed_at": completed_at} if initial_pass else {}),
        )

    # Publish only incremental rows captured directly from the candle builder.
    # No socket-cache scan, full-history copy, or shared socket-lock acquisition
    # is performed for rolling indicators.
    pending_updates = {}
    try:
        from services.rolling_indicators import publish_completed_candle_updates

        with _ROLLING_CANDLE_UPDATES_LOCK:
            pending_updates = {
                symbol: frames for symbol, frames in _ROLLING_CANDLE_UPDATES.items()
                if int(frames.get("feed_generation") or 0) == _ROLLING_FEED_GENERATION
            }
            _ROLLING_CANDLE_UPDATES = {}
            _ROLLING_CANDLE_GENERATION += 1
            indicator_generation = _ROLLING_CANDLE_GENERATION
        for symbol, frames in pending_updates.items():
            publish_completed_candle_updates(
                symbol,
                five_rows=tuple(frames.get("five", {}).values()),
                fifteen_rows=tuple(frames.get("fifteen", {}).values()),
                generation=indicator_generation,
                feed_generation=int(frames.get("feed_generation") or 0),
            )
    except Exception:
        # Restore the detached updates for the next successful validation cycle.
        with _ROLLING_CANDLE_UPDATES_LOCK:
            for symbol, frames in pending_updates.items():
                current = _ROLLING_CANDLE_UPDATES.setdefault(
                    symbol, {"five": {}, "fifteen": {},
                             "feed_generation": frames.get("feed_generation", 0)}
                )
                for frame in ("five", "fifteen"):
                    current[frame].update(frames.get(frame, {}))
        _logger.exception("Incremental rolling-indicator publication failed.")


def _validate_completed_candles(symbols, *, now_epoch):
    """Validate all completed 1m/5m/15m candles after the full 15m build pass.

    Work is performed against a stable copy outside the live-ingestion lock.
    A complete result is published in one assignment only after every symbol
    and timeframe has been processed. Dashboard snapshots never run validation.
    """
    with _LOCK:
        _CANDLE_VALIDATION_STATE.update(
            status="RUNNING", started_at=now_epoch, last_error=None,
            timeframe_symbols_checked={"1m": 0, "5m": 0, "15m": 0},
        )
        with _CANDLE_CONSTRUCTION_DIAGNOSTICS_LOCK:
            _CANDLE_CONSTRUCTION_DIAGNOSTICS.clear()
        candle_copy = {
            (symbol, minutes): [
                dict(row) for row in _candles.get((symbol, minutes), {}).values()
            ]
            for symbol in symbols for minutes in (1, 5, 15)
        }

    results = {}
    checked = {"1m": 0, "5m": 0, "15m": 0}
    try:
        for minutes in (1, 5, 15):
            timeframe = f"{minutes}m"
            with _LOCK:
                _CANDLE_BUILD_STATE.update(
                    active_symbol=None, stage=f"VALIDATING_{minutes}M",
                )
            for symbol in symbols:
                if _pipeline_stop.is_set() or _stopping.is_set():
                    raise InterruptedError("CANDLE_VALIDATION_INTERRUPTED")
                with _LOCK:
                    _CANDLE_BUILD_STATE.update(
                        active_symbol=symbol, stage=f"VALIDATING_{minutes}M",
                    )
                rows = sorted(
                    candle_copy.get((symbol, minutes), []),
                    key=lambda row: int(row.get("timestamp", 0)),
                )
                completed = [
                    row for row in rows
                    if int(row.get("timestamp", 0)) + minutes * 60 <= now_epoch
                    and row.get("complete") is True
                ]
                qualities = [
                    classify_candle(
                        row, minutes, now_epoch=now_epoch,
                        is_index=symbol in _INDEX_SYMBOLS,
                        max_age_seconds={1: 120.0, 5: 360.0, 15: 1200.0}[minutes],
                    )
                    for row in completed
                ]
                latest_quality = qualities[-1] if qualities else classify_candle(
                    None, minutes, now_epoch=now_epoch,
                    is_index=symbol in _INDEX_SYMBOLS,
                    max_age_seconds={1: 120.0, 5: 360.0, 15: 1200.0}[minutes],
                )
                frame_result = {
                    "latest_quality": latest_quality,
                    "quality_counts": {
                        quality: sum(1 for item in qualities if item["price_quality"] == quality)
                        for quality in ("VALID", "INVALID")
                    },
                    "completed_candles": len(completed),
                    "latest_completed_timestamp": (
                        completed[-1].get("timestamp") if completed else None
                    ),
                }
                # Publish source-chain diagnostics per symbol/timeframe as soon
                # as the worker computes them; do not wait for universe validation.
                if minutes in (5, 15):
                    source_minutes = 1 if minutes == 5 else 5
                    source_rows = candle_copy.get((symbol, source_minutes), [])
                    target_rows = {
                        int(row["timestamp"]): row
                        for row in rows
                        if isinstance(row, dict) and row.get("timestamp") is not None
                    }
                    construction_diagnostic = _derived_candle_diagnostic(
                        symbol, minutes, now_epoch=now_epoch,
                        source_rows=source_rows, target_rows=target_rows,
                    )
                    construction_diagnostic["diagnostic_available"] = True
                    if minutes == 15:
                        construction_diagnostic["required_for_scanner"] = (
                            symbol != "NSE:INDIAVIX-INDEX"
                        )
                    frame_result["construction_diagnostic"] = construction_diagnostic
                    with _CANDLE_CONSTRUCTION_DIAGNOSTICS_LOCK:
                        _CANDLE_CONSTRUCTION_DIAGNOSTICS.setdefault(symbol, {})[
                            timeframe
                        ] = dict(construction_diagnostic)
                if minutes == 15:
                    frame_result["history_derived_from_5m"] = _history_derived_15m_quality(
                        symbol, now_epoch=now_epoch,
                    )
                results.setdefault(symbol, {})[timeframe] = frame_result
                checked[timeframe] += 1
                with _LOCK:
                    _CANDLE_VALIDATION_STATE["timeframe_symbols_checked"] = dict(checked)

        with _LOCK:
            # Live event workers continue ingesting ticks during validation.
            # Do not publish a completed audit if the completed 1m source set
            # changed after the stable validation snapshot was captured.
            publish_check_at = time.time()
            for symbol in symbols:
                validated_source = {
                    int(row["timestamp"]): row
                    for row in candle_copy.get((symbol, 1), [])
                    if int(row.get("timestamp", 0)) + 60 <= now_epoch
                }
                current_source = {
                    int(stamp): row
                    for stamp, row in _candles.get((symbol, 1), {}).items()
                    if int(stamp) + 60 <= publish_check_at
                }
                if current_source != validated_source:
                    _CANDLE_VALIDATION_STATE.update(
                        status="STALE",
                        last_error="SOURCE_1M_CHANGED_DURING_VALIDATION",
                    )
                    return False
            _CANDLE_VALIDATION_STATE.update(
                status="COMPLETE",
                generation=int(_CANDLE_VALIDATION_STATE.get("generation") or 0) + 1,
                completed_at=publish_check_at,
                symbols_checked=len(symbols),
                timeframe_symbols_checked=dict(checked),
                results=results,
                last_error=None,
            )
        return True
    except Exception as exc:
        with _LOCK:
            _CANDLE_VALIDATION_STATE.update(
                status="INTERRUPTED" if isinstance(exc, InterruptedError) else "ERROR",
                last_error=str(exc),
            )
        raise


def _pipeline_watchdog_worker(pipeline_generation):
    """Restart failed local pipeline workers without touching the socket."""
    while (
        pipeline_generation == _pipeline_worker_generation
        and not _pipeline_stop.wait(1.0)
    ):
        try:
            _ensure_pipeline_workers(from_watchdog=True)
        except Exception:
            _logger.exception("FYERS local pipeline watchdog could not restore a worker.")


def _ensure_pipeline_workers(*, from_watchdog=False):
    """Start sharded workers; watchdog restarts are forbidden during shutdown."""
    global _message_worker_threads, _candle_builder_thread, _DEPTH_QUEUE_WORKER
    global _pipeline_watchdog_thread, _pipeline_worker_generation
    with _lifecycle_lock:
        if from_watchdog and (_stopping.is_set() or _pipeline_stop.is_set()):
            return
        # A previous shutdown can leave workers briefly alive while they are
        # exiting. Give the next socket generation its own token so those old
        # threads cannot resume when the shared stop event is cleared.
        if _pipeline_stop.is_set():
            _pipeline_worker_generation += 1
        _pipeline_stop.clear()
        generation = _pipeline_worker_generation
        for shard_index, message_queue in enumerate(_MESSAGE_QUEUES):
            worker = _message_worker_threads.get(shard_index)
            if (
                worker is None
                or not worker.is_alive()
                or getattr(worker, "_pipeline_generation", None) != generation
            ):
                worker = threading.Thread(
                    target=_message_queue_worker,
                    args=(message_queue, shard_index, generation),
                    name=f"TradingPartnerFyersEventWorker-{shard_index}",
                    daemon=True,
                )
                worker._pipeline_generation = generation
                _message_worker_threads[shard_index] = worker
                worker.start()
        if (
            _DEPTH_QUEUE_WORKER is None
            or not _DEPTH_QUEUE_WORKER.is_alive()
            or getattr(_DEPTH_QUEUE_WORKER, "_pipeline_generation", None) != generation
        ):
            _DEPTH_QUEUE_WORKER = threading.Thread(
                target=_depth_message_queue_worker,
                args=(generation,),
                name="TradingPartnerFyersDepthEventWorker",
                daemon=True,
            )
            _DEPTH_QUEUE_WORKER._pipeline_generation = generation
            _DEPTH_QUEUE_WORKER.start()
        if (
            _candle_builder_thread is None
            or not _candle_builder_thread.is_alive()
            or getattr(_candle_builder_thread, "_pipeline_generation", None) != generation
        ):
            _candle_builder_wakeup.set()
            _candle_builder_thread = threading.Thread(
                target=_candle_builder_worker,
                args=(generation,),
                name="TradingPartnerFyersSequentialCandleBuilder",
                daemon=True,
            )
            _candle_builder_thread._pipeline_generation = generation
            _candle_builder_thread.start()
        if (
            _pipeline_watchdog_thread is None
            or not _pipeline_watchdog_thread.is_alive()
            or getattr(_pipeline_watchdog_thread, "_pipeline_generation", None) != generation
        ):
            _pipeline_watchdog_thread = threading.Thread(
                target=_pipeline_watchdog_worker,
                args=(generation,),
                name="TradingPartnerFyersPipelineWatchdog",
                daemon=True,
            )
            _pipeline_watchdog_thread._pipeline_generation = generation
            _pipeline_watchdog_thread.start()


def _clear_message_queue():
    for message_queue in (*_MESSAGE_QUEUES, _DEPTH_MESSAGE_QUEUE):
        while True:
            try:
                message_queue.get_nowait()
                message_queue.task_done()
            except queue.Empty:
                break

_state = {
    "status": "STOPPED", "connected": False, "started_at": None,
    "last_message_at": None, "last_error": None, "messages_received": 0,
    "symbols_expected": len(_SYMBOLS), "symbols_seen": 0,
    "data_type": "SymbolUpdate", "live_orders_enabled": False,
    "entry_authorized": False, "reconnect_gap_detected": False,
    "recovery_required": False, "local_resolutions": [1, 5, 15],
    "feed_generation": 0,
}


def _number(value):
    try:
        number = float(value)
        if number > 0 and number < float("inf"):
            return number
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _epoch(value):
    try:
        number = int(float(value))
        if number > 10_000_000_000:
            number //= 1000
        return number if number > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _aggregate_minute_rows(symbol: str, minutes: int, rows, now_epoch: float, *, volume_states=None) -> dict[int, dict]:
    """Build OHLC from exact 1m rows; use bucket-scoped cumulative evidence for 5m volume."""
    interval = minutes * 60
    grouped = {}
    for row in rows:
        try:
            stamp = int(row["timestamp"])
            bucket = stamp - (stamp % interval)
            grouped.setdefault(bucket, {})[stamp] = row
        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    result = {}
    is_index = symbol in _INDEX_SYMBOLS
    for bucket, constituents in grouped.items():
        ordered = [constituents[key] for key in sorted(constituents)]
        if not ordered:
            continue
        expected_stamps = list(range(bucket, bucket + interval, 60))
        actual_stamps = [int(row["timestamp"]) for row in ordered]
        complete = bool(
            len(ordered) == minutes
            and actual_stamps == expected_stamps
            and all(row.get("complete") is True for row in ordered)
            and all(row.get("minute_coverage_valid", True) is True for row in ordered)
            and bucket + interval <= now_epoch
        )
        socket_observed = [
            row for row in ordered
            if row.get("source") == "FYERS_SOCKET_1M"
            and isinstance(row.get("ticks"), int)
            and not isinstance(row.get("ticks"), bool)
            and row.get("ticks", 0) > 0
        ]
        history_seeded = [
            row for row in ordered
            if row.get("source") == "FYERS_HISTORY_BOOTSTRAP_1M"
        ]
        all_socket_observed = len(socket_observed) == minutes
        minute_baseline_valid = bool(
            not is_index
            and all_socket_observed
            and len(ordered) == minutes
            and all(row.get("volume_baseline_valid") is True
                    and row.get("volume_integrity_invalidated") is not True
                    for row in ordered)
        )
        five_minute_volume_state = (
            (volume_states or {}).get(bucket)
            if minutes == 5 and volume_states is not None and not is_index
            else None
        )
        if minutes == 5 and volume_states is not None and not is_index:
            baseline_valid = bool(
                complete
                and all_socket_observed
                and five_minute_volume_state
                and int(five_minute_volume_state.get("bucket_timestamp") or 0) == bucket
                and five_minute_volume_state.get("baseline_valid") is True
                and five_minute_volume_state.get("integrity_invalidated") is not True
            )
            invalidated = bool(
                five_minute_volume_state
                and five_minute_volume_state.get("integrity_invalidated") is True
            )
            aggregate_volume = int(
                (five_minute_volume_state or {}).get("volume") or 0
            )
        else:
            baseline_valid = minute_baseline_valid
            invalidated = any(row.get("volume_integrity_invalidated") is True for row in ordered)
            aggregate_volume = None
        timestamp_sources = sorted({
            str(source)
            for row in ordered
            for source in (
                row.get("timestamp_sources")
                if isinstance(row.get("timestamp_sources"), (list, tuple))
                and row.get("timestamp_sources")
                else [row.get("timestamp_source", "DERIVED_FROM_1M")]
            )
            if source
        })
        aggregate_timestamp_source = (
            timestamp_sources[0] if len(timestamp_sources) == 1
            else "MIXED_1M_TIMESTAMP_SOURCES"
        )
        try:
            prices = [
                float(row[key])
                for row in ordered
                for key in ("open", "high", "low", "close")
            ]
            volumes = [int(row.get("volume") or 0) for row in ordered]
            if not all(math.isfinite(value) and value > 0 for value in prices):
                continue
            if any(value < 0 for value in volumes):
                continue
            op = float(ordered[0]["open"])
            close = float(ordered[-1]["close"])
            high = max(float(row["high"]) for row in ordered)
            low = min(float(row["low"]) for row in ordered)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        result[bucket] = {
            "timestamp": bucket,
            "open": op,
            "high": high,
            "low": low,
            "close": close,
            "volume": aggregate_volume if aggregate_volume is not None else sum(volumes),
            "ticks": sum(int(row.get("ticks") or 0) for row in ordered),
            "update_count": sum(int(row.get("update_count", row.get("ticks")) or 0) for row in ordered),
            "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
            "complete": complete,
            "contiguous_from_previous": True,
            "volume_baseline_valid": baseline_valid,
            "volume_integrity_invalidated": invalidated,
            "volume_baseline_reason": (
                (five_minute_volume_state or {}).get("reason") or "FIVE_MINUTE_VOLUME_EVIDENCE_MISSING"
                if minutes == 5 and volume_states is not None and not is_index
                else "NOT_APPLICABLE_INDEX" if is_index
                else "VALIDATED" if baseline_valid
                else "FIVE_MINUTE_VOLUME_EVIDENCE_MISSING" if minutes == 5 and volume_states is not None
                else "ONE_OR_MORE_1M_CONSTITUENTS_UNVERIFIED"
            ),
            "volume_observation_diagnostic": (
                dict(five_minute_volume_state or {})
                if minutes == 5 and volume_states is not None and not is_index else {}
            ),
            "volume_source": (
                "NOT_APPLICABLE_INDEX_NO_VOLUME" if is_index
                else "FYERS_CUMULATIVE_5M_VOLUME_VERIFIED" if minutes == 5 and volume_states is not None and baseline_valid
                else "FYERS_CUMULATIVE_5M_VOLUME_INVALIDATED" if minutes == 5 and volume_states is not None and invalidated
                else "FYERS_CUMULATIVE_5M_VOLUME_PARTIAL" if minutes == 5 and volume_states is not None
                else "DERIVED_FROM_VALIDATED_1M" if baseline_valid
                else "DERIVED_FROM_1M_BASELINE_UNVERIFIED"
            ),
            "timestamp_source": aggregate_timestamp_source,
            "timestamp_sources": timestamp_sources,
            "source": "LOCAL_1M_AGGREGATION",
            "source_timeframe": "1m",
            "constituent_count": len(ordered),
            "expected_constituent_count": minutes,
            "socket_observed_constituent_count": len(socket_observed),
            "history_constituent_count": len(history_seeded),
            "all_constituents_socket_observed": all_socket_observed,
            "constituent_diagnostics": [
                {
                    "timestamp": int(row.get("timestamp", 0)),
                    "source": row.get("source"),
                    "update_count": int(row.get("update_count", row.get("ticks")) or 0),
                    "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
                    "volume_baseline_valid": row.get("volume_baseline_valid") is True,
                    "volume_baseline_reason": (
                        "NOT_APPLICABLE_INDEX" if symbol in _INDEX_SYMBOLS
                        else str(row.get("volume_baseline_reason") or (
                            "VALIDATED" if row.get("volume_baseline_valid") is True
                            else "INTEGRITY_INVALIDATED" if row.get("volume_integrity_invalidated") is True
                            else row.get("volume_source") or "BASELINE_UNAVAILABLE"
                        ))
                    ),
                    "volume_observation_diagnostic": dict(row.get("volume_observation_diagnostic") or {}),
                    "volume_integrity_invalidated": row.get("volume_integrity_invalidated") is True,
                    "volume_source": row.get("volume_source"),
                    "timestamp_source": row.get("timestamp_source"),
                }
                for row in ordered
            ],
        }
    previous = None
    for stamp in sorted(result):
        row = result[stamp]
        row["contiguous_from_previous"] = (
            previous is None or stamp == previous + interval
        )
        previous = stamp
    return result



def _aggregate_five_minute_rows(symbol: str, rows, now_epoch: float) -> dict[int, dict]:
    """Build 15m candles strictly from three ordered, completed 5m candles."""
    interval = 900
    grouped = {}
    for row in rows.values() if isinstance(rows, dict) else rows:
        try:
            stamp = int(row["timestamp"])
            if stamp % 300:
                continue
            bucket = stamp - (stamp % interval)
            grouped.setdefault(bucket, {})[stamp] = row
        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    result = {}
    is_index = symbol in _INDEX_SYMBOLS
    for bucket, constituents in grouped.items():
        ordered = [constituents[key] for key in sorted(constituents)]
        expected_stamps = [bucket, bucket + 300, bucket + 600]
        actual_stamps = [int(row["timestamp"]) for row in ordered]
        if len(ordered) != 3 or actual_stamps != expected_stamps:
            continue
        try:
            prices = [
                float(row[key]) for row in ordered
                for key in ("open", "high", "low", "close")
            ]
            volumes = [int(row.get("volume") or 0) for row in ordered]
            if not all(math.isfinite(value) and value > 0 for value in prices):
                continue
            if any(value < 0 for value in volumes):
                continue
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        timestamp_sources = sorted({
            str(source)
            for row in ordered
            for source in (
                row.get("timestamp_sources")
                if isinstance(row.get("timestamp_sources"), (list, tuple))
                and row.get("timestamp_sources")
                else [row.get("timestamp_source", "DERIVED_FROM_5M")]
            )
            if source
        })
        socket_count = sum(int(row.get("socket_observed_constituent_count") or 0) for row in ordered)
        history_count = sum(int(row.get("history_constituent_count") or 0) for row in ordered)
        all_socket_observed = all(row.get("all_constituents_socket_observed") is True for row in ordered)
        baseline_valid = bool(
            not is_index and all(row.get("volume_baseline_valid") is True
                                 and row.get("volume_integrity_invalidated") is not True
                                 for row in ordered)
        )
        result[bucket] = {
            "timestamp": bucket,
            "open": float(ordered[0]["open"]),
            "high": max(float(row["high"]) for row in ordered),
            "low": min(float(row["low"]) for row in ordered),
            "close": float(ordered[-1]["close"]),
            "volume": sum(volumes),
            "ticks": sum(int(row.get("ticks") or 0) for row in ordered),
            "update_count": sum(int(row.get("update_count", row.get("ticks")) or 0) for row in ordered),
            "count_semantics": "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES",
            "complete": bool(
                all(row.get("complete") is True for row in ordered)
                and all(row.get("minute_coverage_valid", True) is True for row in ordered)
                and bucket + interval <= now_epoch
            ),
            "contiguous_from_previous": True,
            "volume_baseline_valid": baseline_valid,
            "volume_integrity_invalidated": any(
                row.get("volume_integrity_invalidated") is True for row in ordered
            ),
            "volume_source": (
                "NOT_APPLICABLE_INDEX_NO_VOLUME" if is_index
                else "DERIVED_FROM_VALIDATED_5M" if baseline_valid
                else "DERIVED_FROM_5M_BASELINE_UNVERIFIED"
            ),
            "timestamp_source": timestamp_sources[0] if len(timestamp_sources) == 1
                else "MIXED_5M_TIMESTAMP_SOURCES",
            "timestamp_sources": timestamp_sources,
            "source": "LOCAL_5M_AGGREGATION",
            "source_timeframe": "5m",
            "constituent_count": 3,
            "expected_constituent_count": 3,
            "socket_observed_constituent_count": socket_count,
            "history_constituent_count": history_count,
            "all_constituents_socket_observed": all_socket_observed,
            "constituent_diagnostics": [
                diagnostic
                for row in ordered
                for diagnostic in (row.get("constituent_diagnostics") or [])
            ],
        }
    previous = None
    for stamp in sorted(result):
        row = result[stamp]
        row["contiguous_from_previous"] = previous is None or stamp == previous + interval
        previous = stamp
    return result



def _derived_candle_diagnostic(
    symbol: str, minutes: int, *, now_epoch=None, bucket_timestamp=None,
    source_rows=None, target_rows=None,
) -> dict:
    """Report completed, missing, and still-forming source intervals.

    The current source interval is never reported as missing before it closes.
    Diagnostics are read-only and never synthesize or repair candle rows.
    """
    if minutes not in (5, 15):
        raise ValueError("Derived candle diagnostics support only 5m and 15m.")
    now = time.time() if now_epoch is None else float(now_epoch)
    source_minutes = 1 if minutes == 5 else 5
    source_interval = source_minutes * 60
    target_interval = minutes * 60
    if source_rows is None or target_rows is None:
        with _LOCK:
            raw_source = [
                dict(row) for row in _candles.get((symbol, source_minutes), {}).values()
            ]
            target_rows = {
                int(stamp): dict(row)
                for stamp, row in _candles.get((symbol, minutes), {}).items()
            }
    else:
        # Dashboard diagnostics use detached snapshot rows and never reacquire
        # the live ingestion lock.
        raw_source = [dict(row) for row in source_rows]
        target_rows = {int(stamp): dict(row) for stamp, row in target_rows.items()}

    source_name = f"{source_minutes}m"
    missing_reason = f"MISSING_{source_minutes}M_INTERVALS"
    expected_count = minutes // source_minutes
    if not raw_source:
        return {
            "status": "BLOCKED", "reason": f"NO_{source_minutes}M_SOURCE_CANDLES",
            "source_timeframe": source_name, "expected_source_count": expected_count,
            "observed_source_count": 0, "completed_source_count": 0,
            "forming_source_timestamps": [], "pending_source_timestamps": [],
            "missing_source_timestamps": [], "consecutive_completed_source_count": 0,
            "bucket_timestamp": None,
        }

    grouped = {}
    for row in raw_source:
        try:
            stamp = int(row["timestamp"])
            if stamp % source_interval:
                continue
            bucket = stamp - (stamp % target_interval)
            grouped.setdefault(bucket, {})[stamp] = row
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    if not grouped:
        return {
            "status": "BLOCKED", "reason": f"NO_{source_minutes}M_SOURCE_CANDLES",
            "source_timeframe": source_name, "expected_source_count": expected_count,
            "observed_source_count": 0, "completed_source_count": 0,
            "forming_source_timestamps": [], "pending_source_timestamps": [],
            "missing_source_timestamps": [], "consecutive_completed_source_count": 0,
            "bucket_timestamp": None,
        }

    bucket = max(grouped) if bucket_timestamp is None else int(bucket_timestamp)
    if bucket not in grouped:
        return {
            "status": "BLOCKED", "reason": "NO_SOURCE_CANDLES_FOR_SELECTED_BUCKET",
            "source_timeframe": source_name, "expected_source_count": expected_count,
            "observed_source_count": 0, "completed_source_count": 0,
            "forming_source_timestamps": [], "pending_source_timestamps": [],
            "missing_source_timestamps": [], "consecutive_completed_source_count": 0,
            "bucket_timestamp": bucket,
        }
    expected = list(range(bucket, bucket + target_interval, source_interval))
    present = grouped[bucket]
    # Count source rows actually present independently from whether they
    # have closed and passed source validation. This keeps progress visible
    # while a 15m bucket is still being formed.
    observed = [stamp for stamp in expected if stamp in present]
    completed = [
        stamp for stamp in expected
        if stamp in present
        and stamp + source_interval <= now
        and present[stamp].get("complete") is True
        and present[stamp].get("minute_coverage_valid", True) is True
    ]
    forming = [
        stamp for stamp in expected
        if stamp in present and stamp + source_interval > now
    ]
    pending = [
        stamp for stamp in expected
        if stamp + source_interval > now
    ]
    elapsed_expected = [
        stamp for stamp in expected if stamp + source_interval <= now
    ]
    # Keep a genuinely absent interval separate from a present source row
    # that failed its completion/coverage checks. The latter is observed,
    # but must never be counted as a completed source candle.
    missing = [stamp for stamp in elapsed_expected if stamp not in present]
    unconfirmed = [
        stamp for stamp in elapsed_expected
        if stamp in present and stamp not in completed
    ]
    unconfirmed_diagnostics = [
        {
            "timestamp": stamp,
            "reason": str(
                present[stamp].get("minute_coverage_reason")
                or present[stamp].get("completion_reason")
                or "SOURCE_CANDLE_NOT_CONFIRMED_COMPLETE"
            ),
        }
        for stamp in unconfirmed
    ]

    consecutive = 0
    if completed:
        latest_completed = max(completed)
        cursor = latest_completed
        completed_set = set(completed)
        while cursor in completed_set:
            consecutive += 1
            cursor -= source_interval

    bucket_closed = bucket + target_interval <= now
    built = target_rows.get(bucket)
    if not bucket_closed:
        status, reason = "WAITING", f"WAITING_FOR_{minutes}M_BUCKET_CLOSE"
    elif missing or unconfirmed:
        status = "BLOCKED"
        if missing and unconfirmed:
            reason = f"MISSING_AND_UNCONFIRMED_{source_minutes}M_SOURCES"
        elif missing:
            reason = missing_reason
        else:
            reason = f"UNCONFIRMED_{source_minutes}M_INTERVALS"
    else:
        values_valid = True
        for stamp in completed:
            row = present[stamp]
            try:
                op, high, low, close = [
                    float(row[field]) for field in ("open", "high", "low", "close")
                ]
                volume = int(row.get("volume") or 0)
                if (not all(math.isfinite(value) and value > 0 for value in (op, high, low, close))
                        or volume < 0 or high < max(op, close, low)
                        or low > min(op, close, high)):
                    values_valid = False
                    break
            except (KeyError, TypeError, ValueError, OverflowError):
                values_valid = False
                break
        if not values_valid:
            status, reason = "BLOCKED", f"INVALID_{source_minutes}M_SOURCE_OHLCV"
        elif built is not None and built.get("complete") is True:
            status, reason = "READY", "COMPLETED_LOCAL_CANDLE_BUILT"
        else:
            status, reason = "BLOCKED", "AGGREGATION_NOT_PUBLISHED"

    return {
        "status": status, "reason": reason,
        "source_timeframe": source_name,
        "expected_source_count": expected_count,
        "observed_source_count": len(observed),
        "completed_source_count": len(completed),
        "forming_source_timestamps": forming,
        "pending_source_timestamps": pending,
        "missing_source_timestamps": missing,
        # Observed includes every source row present in this bucket;
        # completed is the independently validated subset.
        "observed_source_timestamps": observed,
        "completed_source_timestamps": completed,
        "unconfirmed_source_timestamps": unconfirmed,
        "unconfirmed_source_diagnostics": unconfirmed_diagnostics,
        "consecutive_completed_source_count": consecutive,
        "bucket_timestamp": bucket,
        "volume_baseline_valid": built.get("volume_baseline_valid") is True if built else False,
        "volume_baseline_reason": built.get("volume_baseline_reason") if built else None,
        "constituent_diagnostics": list(built.get("constituent_diagnostics") or []) if built else [],
        **({"latest_closed_bucket": _derived_candle_diagnostic(
            symbol, minutes, now_epoch=now,
            bucket_timestamp=max((stamp for stamp in grouped if stamp + target_interval <= now), default=None),
            source_rows=raw_source, target_rows=target_rows,
        )} if bucket_timestamp is None and any(stamp + target_interval <= now for stamp in grouped) else {}),
    }


def _store_derived_rows(
    symbol: str, minutes: int, rows: dict[int, dict], *,
    replace_buckets: set[int] | None = None,
) -> None:
    """Replace recomputed buckets and queue detached completed rows for indicators."""
    if not rows and not replace_buckets:
        return
    with _LOCK:
        key = (symbol, minutes)
        previous = _candles.get(key, {})
        _candle_trace["bars_created"] += sum(
            1 for stamp in rows if stamp not in previous
        )
        merged = dict(previous)
        for stamp in replace_buckets or ():
            merged.pop(stamp, None)
        merged.update(rows)
        if len(merged) > 1000:
            keep = sorted(merged)[-1000:]
            merged = {stamp: merged[stamp] for stamp in keep}
        _candles[key] = merged

    # This path uses only the detached rows produced by aggregation above.
    # It never reads the socket candle cache or acquires the socket's _LOCK.
    if minutes not in (5, 15):
        return
    now_epoch = time.time()
    completed_updates = {
        int(stamp): dict(row)
        for stamp, row in rows.items()
        if (
            isinstance(row, dict)
            and row.get("complete") is True
            and int(stamp) + minutes * 60 <= now_epoch
        )
    }
    if not completed_updates:
        return
    frame = "five" if minutes == 5 else "fifteen"
    with _ROLLING_CANDLE_UPDATES_LOCK:
        target = _ROLLING_CANDLE_UPDATES.setdefault(
            symbol, {"five": {}, "fifteen": {},
                     "feed_generation": _ROLLING_FEED_GENERATION}
        )
        if int(target.get("feed_generation") or 0) != _ROLLING_FEED_GENERATION:
            target.update(
                five={}, fifteen={}, feed_generation=_ROLLING_FEED_GENERATION,
            )
        target[frame].update(completed_updates)


def _rebuild_5m_candles_unlocked(symbol: str) -> None:
    """Incrementally build 5m buckets from socket-observed 1m candles only."""
    symbol_lock = _SYMBOL_EVENT_LOCKS.get(symbol)
    if symbol_lock is None:
        return
    with symbol_lock:
        with _LOCK:
            source_rows = [
                dict(row) for row in _candles.get((symbol, 1), {}).values()
                if row.get("source") == "FYERS_SOCKET_1M"
            ]
            source_buckets = {
                int(row["timestamp"]) - (int(row["timestamp"]) % 300)
                for row in source_rows
            }
            volume_states = {
                bucket: dict(_five_minute_volume_buckets[(symbol, bucket)])
                for bucket in source_buckets
                if (symbol, bucket) in _five_minute_volume_buckets
            }
            existing = dict(_candles.get((symbol, 5), {}))
        if not source_rows:
            return
        now = time.time()
        interval = 300
        # Build missing buckets, retry incomplete buckets, and recheck only the
        # two most recent buckets for late socket observations. Older completed
        # buckets are immutable and are not repeatedly aggregated.
        candidate_buckets = {
            int(row["timestamp"]) - (int(row["timestamp"]) % interval)
            for row in source_rows
            if (
                int(row["timestamp"]) - (int(row["timestamp"]) % interval) not in existing
                or existing[int(row["timestamp"]) - (int(row["timestamp"]) % interval)].get("complete") is not True
                or (
                    int(row["timestamp"]) - (int(row["timestamp"]) % interval)
                    + interval >= now - (2 * interval)
                )
            )
        }
        if not candidate_buckets:
            return
        candidate_rows = [
            row for row in source_rows
            if int(row["timestamp"]) - (int(row["timestamp"]) % interval) in candidate_buckets
        ]
        rows = _aggregate_minute_rows(
            symbol, 5, candidate_rows, now, volume_states=volume_states,
        )
        _store_derived_rows(symbol, 5, rows, replace_buckets=candidate_buckets)


def _symbols_missing_usable_15m_candles(symbols, *, now_epoch=None) -> list[str]:
    """Return required instruments without a complete, socket-derived 15m candle.

    INDIAVIX is intentionally excluded: scanner configuration requires it on
    5m only. A usable 15m row must be complete, derived from exactly three
    completed local 5m constituents, and fully socket-observed. Volume-baseline
    validity remains a separate candidate-level gate.
    """
    now = time.time() if now_epoch is None else float(now_epoch)
    required = [symbol for symbol in symbols if symbol != "NSE:INDIAVIX-INDEX"]
    missing = []
    with _LOCK:
        for symbol in required:
            rows = _candles.get((symbol, 15), {}).values()
            usable = any(
                isinstance(row, dict)
                and row.get("complete") is True
                and int(row.get("timestamp") or 0) + 900 <= now
                and row.get("source") == "LOCAL_5M_AGGREGATION"
                and row.get("source_timeframe") == "5m"
                and row.get("constituent_count") == 3
                and row.get("expected_constituent_count") == 3
                and row.get("all_constituents_socket_observed") is True
                for row in rows
            )
            if not usable:
                missing.append(symbol)
    return missing


def _rebuild_15m_candles_unlocked(symbol: str) -> None:
    """Incrementally build 15m buckets from the completed local 5m cache."""
    symbol_lock = _SYMBOL_EVENT_LOCKS.get(symbol)
    if symbol_lock is None:
        return
    with symbol_lock:
        with _LOCK:
            five_minute_rows = {
                stamp: dict(row)
                for stamp, row in _candles.get((symbol, 5), {}).items()
            }
            existing = dict(_candles.get((symbol, 15), {}))
        if not five_minute_rows:
            return
        now = time.time()
        interval = 900
        candidate_buckets = {
            int(row["timestamp"]) - (int(row["timestamp"]) % interval)
            for row in five_minute_rows.values()
            if (
                int(row["timestamp"]) - (int(row["timestamp"]) % interval) not in existing
                or existing[int(row["timestamp"]) - (int(row["timestamp"]) % interval)].get("complete") is not True
                or (
                    int(row["timestamp"]) - (int(row["timestamp"]) % interval)
                    + interval >= now - (2 * interval)
                )
            )
        }
        if not candidate_buckets:
            return
        candidate_five_minute_rows = {
            stamp: row for stamp, row in five_minute_rows.items()
            if stamp - (stamp % interval) in candidate_buckets
        }
        rows = _aggregate_five_minute_rows(symbol, candidate_five_minute_rows, now)
        _store_derived_rows(symbol, 15, rows, replace_buckets=candidate_buckets)


def _rebuild_derived_candles_unlocked(symbol: str) -> None:
    """Build one symbol's derived frames in dependency order: 1m -> 5m -> 15m."""
    _rebuild_5m_candles_unlocked(symbol)
    _rebuild_15m_candles_unlocked(symbol)


def _rebuild_derived_candles(symbol: str) -> None:
    """Build one symbol's derived frames under the single worker's global lock."""
    with _CANDLE_PASS_LOCK:
        with _CANDLE_BUILD_LOCK:
            with _LOCK:
                _CANDLE_BUILD_STATE.update(
                    active_symbol=symbol, stage="BUILDING_5M",
                    started_at=time.time(),
                )
            try:
                _rebuild_derived_candles_unlocked(symbol)
            finally:
                with _LOCK:
                    _CANDLE_BUILD_STATE.update(
                        active_symbol=None, last_symbol=symbol,
                        stage="IDLE", completed_at=time.time(),
                    )


def _update_candles(*args, **kwargs):
    """Apply a live 1m update without waiting for a universe candle pass.

    The shared cache is protected by _LOCK inside the update path. Derived
    aggregation snapshots source rows under that lock and computes after
    releasing it, so socket ticks do not wait for 5m/15m aggregation.
    """
    return _update_candles_locked(*args, **kwargs)

def _socket_volume_observation_state(
    previous_total, previous_stamp, previous_date, volume_total, stamp,
    session_date, last_qty, index_without_volume,
):
    """Calculate per-tick 1m volume attribution without holding the shared cache lock.

    The separate 5m accumulator can safely combine deltas across 1m boundaries.
    Historical reference baselines and RVOL remain scanner-side calculations.
    """
    volume_reset = False
    if previous_date != session_date:
        previous_total = None
        previous_stamp = None
    if previous_total is not None and volume_total < previous_total:
        previous_total = None
        previous_stamp = None
        volume_reset = True
    cumulative_delta = (
        volume_total - previous_total if previous_total is not None else None
    )
    verified_trade_delta = bool(
        not index_without_volume and not volume_reset and last_qty > 0
        and cumulative_delta == last_qty
    )
    duplicate_trade_observation = bool(
        not index_without_volume and not volume_reset
        and previous_total is not None and previous_stamp is not None
        and stamp == previous_stamp and cumulative_delta == 0
        and last_qty > 0
    )
    same_interval_volume_verified = bool(
        not index_without_volume and not volume_reset
        and last_qty > 0 and cumulative_delta is not None
        and cumulative_delta >= last_qty
    )
    return (
        previous_total, previous_stamp, volume_reset, cumulative_delta,
        verified_trade_delta, duplicate_trade_observation,
        same_interval_volume_verified,
    )



def _socket_five_minute_volume_observation_state(
    previous_state, previous_total, previous_stamp, previous_date,
    volume_total, stamp, session_date, last_qty, volume_reset,
    duplicate_trade_observation,
):
    """Track exact 5m volume independently of 1m boundary attribution.

    A cumulative delta spanning a 1m boundary is still attributable to the
    5m candle when both observations are inside that same 5m bucket. The first
    delta entering a new 5m bucket must exactly match last_traded_qty; otherwise
    trades on opposite sides of the 5m boundary cannot be separated safely.
    """
    bucket = int(stamp) - (int(stamp) % 300)
    delta = (
        int(volume_total) - int(previous_total)
        if previous_total is not None and previous_date == session_date
        and not volume_reset else None
    )
    previous_bucket = (
        int(previous_stamp) - (int(previous_stamp) % 300)
        if previous_stamp is not None and previous_date == session_date
        else None
    )
    state = dict(previous_state or {})
    same_bucket_state = state.get("bucket_timestamp") == bucket

    if not same_bucket_state:
        if volume_reset:
            valid, invalidated, reason = False, True, "CUMULATIVE_VOLUME_RESET"
        elif previous_total is None or previous_stamp is None or previous_date != session_date:
            valid, invalidated, reason = False, False, "NO_PRIOR_CUMULATIVE_ANCHOR"
        elif previous_bucket == bucket:
            valid, invalidated, reason = False, False, "FIVE_MINUTE_ANCHOR_WITHIN_BUCKET"
        elif previous_bucket is None or previous_bucket > bucket:
            valid, invalidated, reason = False, False, "FIVE_MINUTE_ANCHOR_NOT_BEFORE_BUCKET"
        elif int(last_qty or 0) <= 0:
            valid, invalidated, reason = False, False, "LAST_TRADE_QTY_UNAVAILABLE_AT_5M_OPEN"
        elif delta is None:
            valid, invalidated, reason = False, False, "NO_PRIOR_CUMULATIVE_ANCHOR"
        elif delta < int(last_qty):
            valid, invalidated, reason = False, True, "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"
        elif delta > int(last_qty):
            valid, invalidated, reason = False, False, "FIVE_MINUTE_CROSS_BUCKET_DELTA_AMBIGUOUS"
        else:
            valid, invalidated, reason = True, False, "VALIDATED_EXACT_5M_OPENING_DELTA"
        return {
            "bucket_timestamp": bucket,
            "volume": max(0, int(delta or 0)),
            "baseline_valid": valid,
            "integrity_invalidated": invalidated,
            "reason": reason,
            "anchor_cumulative_volume": previous_total,
            "opening_cumulative_volume": int(volume_total),
            "opening_delta": delta,
            "opening_last_trade_quantity": int(last_qty or 0),
            "first_trade_timestamp": int(stamp),
            "last_trade_timestamp": int(stamp),
            "last_cumulative_volume": int(volume_total),
            "last_cumulative_delta": delta,
            "last_trade_quantity": int(last_qty or 0),
            "last_observation_duplicate": bool(duplicate_trade_observation),
            "observation_count": 1,
            "duplicate_observation_count": int(bool(duplicate_trade_observation)),
        }

    # Existing bucket: every positive cumulative delta is wholly inside this
    # 5m interval, even if it spans one or more 1m boundaries.
    if volume_reset:
        state["baseline_valid"] = False
        state["integrity_invalidated"] = True
        state["reason"] = "CUMULATIVE_VOLUME_RESET"
    elif duplicate_trade_observation:
        state["duplicate_observation_count"] = int(
            state.get("duplicate_observation_count") or 0
        ) + 1
    elif delta is None:
        state["baseline_valid"] = False
        state["reason"] = state.get("reason") or "NO_PRIOR_CUMULATIVE_ANCHOR"
    elif delta < 0:
        state["baseline_valid"] = False
        state["integrity_invalidated"] = True
        state["reason"] = "CUMULATIVE_VOLUME_RESET"
    elif delta == 0:
        if int(stamp) != int(previous_stamp):
            state["baseline_valid"] = False
            state["integrity_invalidated"] = True
            state["reason"] = "ZERO_CUMULATIVE_DELTA_WITH_ADVANCED_TRADE_TIMESTAMP"
    else:
        if int(last_qty or 0) > 0 and delta < int(last_qty):
            state["baseline_valid"] = False
            state["integrity_invalidated"] = True
            state["reason"] = "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"
        else:
            state["volume"] = int(state.get("volume") or 0) + int(delta)

    state["last_trade_timestamp"] = int(stamp)
    state["last_cumulative_volume"] = int(volume_total)
    state["last_cumulative_delta"] = delta
    state["last_trade_quantity"] = int(last_qty or 0)
    state["last_observation_duplicate"] = bool(duplicate_trade_observation)
    state["observation_count"] = int(state.get("observation_count") or 0) + 1
    return state


def _invalidate_active_five_minute_volume_buckets(reason, *, now_epoch=None):
    """Fail closed for any in-progress 5m volume bucket across a feed gap."""
    now = time.time() if now_epoch is None else float(now_epoch)
    with _LOCK:
        for (_symbol, bucket), state in _five_minute_volume_buckets.items():
            if int(bucket) + 300 > now:
                state["baseline_valid"] = False
                state["integrity_invalidated"] = True
                state["reason"] = str(reason)


def _update_candles_locked(
    symbol: str, price: float, volume_total: int, stamp: int,
    last_qty: int = 0, *, timestamp_source: str = "EXCHANGE_LAST_TRADE_TIME",
):
    """Build or update only the canonical observed 1m source candle."""
    local = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST)
    if local.weekday() >= 5:
        _trace_candle(symbol, "rejected", "NON_TRADING_DAY", stamp=stamp)
        return
    if not (local.hour > 9 or (local.hour == 9 and local.minute >= 15)):
        _trace_candle(symbol, "rejected", "BEFORE_NSE_OPEN", stamp=stamp)
        return
    if local.hour > 15 or (local.hour == 15 and local.minute >= 30):
        _trace_candle(symbol, "rejected", "AFTER_NSE_CLOSE", stamp=stamp)
        return
    session_date = local.date().isoformat()
    index_without_volume = symbol in _INDEX_SYMBOLS
    # Snapshot the cumulative-volume anchor briefly, then do its arithmetic
    # outside the shared lock. The ordered message worker preserves tick order.
    with _LOCK:
        anchor = (
            _last_day_volume.get(symbol),
            _last_volume_timestamp.get(symbol),
            _last_volume_date.get(symbol),
        )
    volume_state = _socket_volume_observation_state(
        *anchor, volume_total, stamp, session_date, last_qty, index_without_volume,
    )
    with _LOCK:
        # A reconnect/recovery quote may have refreshed the anchor between the
        # snapshot and commit. Recompute only in that rare race, against the
        # current anchor, so no volume delta is applied to stale state.
        current_anchor = (
            _last_day_volume.get(symbol),
            _last_volume_timestamp.get(symbol),
            _last_volume_date.get(symbol),
        )
        if current_anchor != anchor:
            volume_state = _socket_volume_observation_state(
                *current_anchor, volume_total, stamp, session_date, last_qty,
                index_without_volume,
            )
        (
            previous_total, previous_stamp, volume_reset, cumulative_delta,
            verified_trade_delta, duplicate_trade_observation,
            same_interval_volume_verified,
        ) = volume_state
        previous_date = current_anchor[2]
        if not index_without_volume:
            counter_integrity = _session_volume_counter_integrity.get(symbol)
            if not counter_integrity or counter_integrity.get("session_date") != session_date:
                counter_integrity = {
                    "session_date": session_date, "valid": True, "reason": None,
                }
            if volume_reset:
                counter_integrity = {
                    "session_date": session_date, "valid": False,
                    "reason": "SESSION_VOLUME_COUNTER_RESET",
                }
            # last_traded_qty describes the latest trade, while the cumulative
            # counter may be sampled on a separate quote update cadence. A
            # smaller inter-observation delta therefore cannot prove that the
            # session counter is corrupt. Keep this comparison at 5m bucket
            # attribution scope; cumulative-session RVOL is invalidated only
            # by an actual counter reset (or stale/mismatched quote checks).
            counter_integrity.update({
                "last_cumulative_volume": int(volume_total),
                "last_observation_timestamp": int(stamp),
                "last_trade_quantity": int(last_qty or 0),
                "last_observation_duplicate": bool(duplicate_trade_observation),
                "last_observed_at": time.time(),
            })
            _session_volume_counter_integrity[symbol] = counter_integrity
            bucket = int(stamp) - (int(stamp) % 300)
            state_key = (symbol, bucket)
            if state_key not in _five_minute_volume_buckets:
                # Prune from a per-symbol index. Scanning the global tuple-key
                # dictionary here made a new 5m bucket O(all symbols' history)
                # while the shared 1m candle lock was held.
                symbol_buckets = _five_minute_volume_bucket_stamps.setdefault(
                    symbol, set(),
                )
                if len(symbol_buckets) >= 1000:
                    oldest_bucket = min(symbol_buckets)
                    _five_minute_volume_buckets.pop((symbol, oldest_bucket), None)
                    symbol_buckets.discard(oldest_bucket)
                symbol_buckets.add(bucket)
            _five_minute_volume_buckets[state_key] = _socket_five_minute_volume_observation_state(
                _five_minute_volume_buckets.get(state_key), previous_total,
                previous_stamp, previous_date, volume_total, stamp, session_date,
                last_qty, volume_reset, duplicate_trade_observation,
            )
            _five_minute_volume_buckets[state_key]["session_cumulative_volume_valid"] = (
                counter_integrity.get("valid") is True
            )
            _five_minute_volume_buckets[state_key]["session_cumulative_volume_reason"] = (
                counter_integrity.get("reason")
            )
        interval = 60
        start = stamp - (stamp % interval)
        key = (symbol, 1)
        current = _candles.setdefault(key, {})
        bar_existed = start in current
        same_interval_observation = bool(
            not index_without_volume and previous_total is not None
            and previous_stamp is not None
            and previous_stamp - (previous_stamp % interval) == start
        )
        if index_without_volume:
            bar_delta = 0
        elif same_interval_observation:
            # The recovery worker can seed the cumulative-volume anchor
            # from a fresh quote before the candle worker processes that same
            # trade. Retain its last-trade quantity as a provisional volume
            # contribution, but a same-minute anchor cannot prove the minute's
            # earlier volume; this bar must remain volume-unvalidated.
            bar_delta = (
                max(0, last_qty)
                if duplicate_trade_observation and not bar_existed
                else max(0, cumulative_delta)
            )
        else:
            bar_delta = max(0, last_qty)
        bar = current.get(start)
        # A completed FYERS history seed is useful for chart warm-up, but it
        # is not a live socket observation and cannot establish the interval's
        # volume baseline. When a genuine socket trade arrives for that same
        # minute, replace the zero-tick history placeholder with a fresh
        # socket-built bar. Otherwise the placeholder permanently prevents
        # the live cumulative-volume checks below from promoting the minute.
        if (
            bar is not None
            and bar.get("source") == "FYERS_HISTORY_BOOTSTRAP_1M"
            and int(bar.get("ticks") or 0) == 0
        ):
            current.pop(start, None)
            bar = None
            bar_existed = False
        if bar is None:
            previous = current[max(current)] if current else None
            contiguous = previous is None or start == previous["timestamp"] + 60
            initial_volume_mismatch = bool(
                not index_without_volume and not volume_reset
                and not duplicate_trade_observation
                and last_qty > 0 and cumulative_delta is not None
                and cumulative_delta < last_qty
            )
            if index_without_volume:
                volume_source = "NOT_APPLICABLE_INDEX_NO_VOLUME"
            elif initial_volume_mismatch:
                volume_source = "FYERS_CUMULATIVE_DELTA_MISMATCH"
            elif verified_trade_delta and not same_interval_observation:
                volume_source = "FYERS_LAST_TRADE_QTY_VERIFIED"
            elif last_qty > 0:
                volume_source = "FYERS_LAST_TRADE_QTY_PARTIAL"
            else:
                volume_source = "PARTIAL_BASELINE"
            initial_volume_anchor_confirmed = bool(
                verified_trade_delta and not same_interval_observation
            )
            bar = {
                "timestamp": start, "open": price, "high": price, "low": price,
                "close": price, "volume": 0, "ticks": 0,
                "complete": False, "contiguous_from_previous": contiguous,
                "volume_baseline_valid": bool(
                    verified_trade_delta and not same_interval_observation
                    and not initial_volume_mismatch
                ),
                # A later delta can validate the minute only when its first
                # contribution is proven against a cumulative-volume
                # observation from before this minute began.
                "volume_anchor_confirmed": (
                    initial_volume_anchor_confirmed and not initial_volume_mismatch
                ),
                "volume_integrity_invalidated": volume_reset or initial_volume_mismatch,
                "volume_baseline_reason": (
                    "NOT_APPLICABLE_INDEX" if index_without_volume
                    else "CUMULATIVE_VOLUME_RESET" if volume_reset
                    else "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY" if initial_volume_mismatch
                    else "NO_PRIOR_CUMULATIVE_ANCHOR" if previous_total is None
                    else "RECOVERY_ANCHOR_WITHIN_CURRENT_MINUTE" if same_interval_observation
                    else "VALIDATED_EXACT_OPENING_DELTA" if verified_trade_delta
                    else "CROSS_MINUTE_DELTA_AMBIGUOUS" if cumulative_delta is not None and last_qty > 0 and cumulative_delta > last_qty
                    else "LAST_TRADE_QTY_UNAVAILABLE"
                ),
                "volume_source": volume_source,
                "timestamp_source": timestamp_source,
                "source": "FYERS_SOCKET_1M",
                "source_timeframe": "1m",
                "constituent_count": 1,
                "expected_constituent_count": 1,
            }
            current[start] = bar
        elif volume_reset:
            bar["volume_integrity_invalidated"] = True
            bar["volume_baseline_valid"] = False
            bar["volume_source"] = "CUMULATIVE_VOLUME_RESET"
            bar["volume_baseline_reason"] = "CUMULATIVE_VOLUME_RESET"
        elif (same_interval_observation and not bar.get("volume_integrity_invalidated")
              and not duplicate_trade_observation):
            # A later same-minute delta is attributable only after the
            # minute's first contribution was anchored by an exact cumulative
            # delta observed before this minute began. An unanchored first tick
            # remains partial even if later deltas are internally consistent.
            volume_anchor_confirmed = (
                bar.get("volume_baseline_valid") is True
                or bar.get("volume_anchor_confirmed") is True
            )
            if same_interval_volume_verified and volume_anchor_confirmed:
                bar["volume_baseline_valid"] = True
                bar["volume_source"] = (
                    "FYERS_LAST_TRADE_QTY_VERIFIED"
                    if cumulative_delta == last_qty
                    else "FYERS_CUMULATIVE_VOLUME_DELTA_VERIFIED"
                )
                bar["volume_baseline_reason"] = "VALIDATED_SAME_MINUTE_CUMULATIVE_DELTA"
            else:
                bar["volume_baseline_valid"] = False
                if last_qty > 0 and cumulative_delta < last_qty:
                    # A quantity mismatch is irreversible for this minute:
                    # later deltas cannot reconstruct the missing/ambiguous
                    # volume attribution.
                    bar["volume_integrity_invalidated"] = True
                    bar["volume_anchor_confirmed"] = False
                    bar["volume_source"] = "FYERS_CUMULATIVE_DELTA_MISMATCH"
                    bar["volume_baseline_reason"] = "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"
                else:
                    bar["volume_source"] = "FYERS_CUMULATIVE_DELTA_PARTIAL"
                    if not bar.get("volume_baseline_reason"):
                        bar["volume_baseline_reason"] = "SAME_MINUTE_DELTA_WITHOUT_OPENING_ANCHOR"
        if bar.get("volume_baseline_valid") is True:
            bar["volume_baseline_reason"] = "VALIDATED"
        bar["volume_observation_diagnostic"] = {
            "previous_cumulative_volume": previous_total,
            "current_cumulative_volume": volume_total,
            "cumulative_delta": cumulative_delta,
            "last_trade_quantity": last_qty,
            "previous_trade_timestamp": previous_stamp,
            "current_trade_timestamp": stamp,
            "minute_bucket_timestamp": start,
            "previous_observation_same_minute": same_interval_observation,
            "exact_last_trade_delta": verified_trade_delta,
            "same_minute_delta_at_least_last_trade_qty": same_interval_volume_verified,
            "duplicate_trade_observation": duplicate_trade_observation,
            "volume_baseline_valid": bar.get("volume_baseline_valid") is True,
            "volume_baseline_reason": bar.get("volume_baseline_reason") or "BASELINE_UNAVAILABLE",
        }
        bar["high"] = max(bar["high"], price)
        bar["low"] = min(bar["low"], price)
        bar["close"] = price
        observed_timestamp_sources = set(
            bar.get("timestamp_sources")
            or ([bar.get("timestamp_source")] if bar.get("timestamp_source") else [])
        )
        observed_timestamp_sources.add(timestamp_source)
        bar["timestamp_sources"] = sorted(observed_timestamp_sources)
        bar["timestamp_source"] = (
            next(iter(observed_timestamp_sources))
            if len(observed_timestamp_sources) == 1
            else "MIXED_1M_TIMESTAMP_SOURCES"
        )
        bar["ticks"] = int(bar.get("ticks") or 0) + 1
        bar["update_count"] = int(bar.get("update_count", bar.get("ticks", 0) - 1) or 0) + 1
        bar["count_semantics"] = "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES"
        connection_at = _socket_diagnostics.get("last_connect_at")
        feed_gap_at = _socket_diagnostics.get("last_feed_gap_at")
        connected_before_minute = bool(
            connection_at is not None and float(connection_at) <= float(start)
        )
        gap_inside_minute = bool(
            feed_gap_at is not None
            and float(start) <= float(feed_gap_at) < float(start + 60)
        )
        bar["minute_coverage_valid"] = bool(
            connected_before_minute and not gap_inside_minute
        )
        bar["minute_coverage_reason"] = (
            "SOCKET_CONNECTED_BEFORE_MINUTE_START"
            if bar["minute_coverage_valid"]
            else "FEED_GAP_DURING_MINUTE"
            if gap_inside_minute
            else "SOCKET_CONNECTED_AFTER_MINUTE_START_OR_UNKNOWN"
        )
        bar["volume"] += bar_delta
        bar["complete"] = bool(
            time.time() >= start + 76 and bar["minute_coverage_valid"]
        )
        if len(current) > 1200:
            for old in sorted(current)[:-1000]:
                current.pop(old, None)
        if not bar_existed:
            _candle_trace["bars_created"] += 1
            trace_row = _candle_trace["symbols"].setdefault(symbol, {})
            trace_row["one_minute_bars_created"] = int(trace_row.get("one_minute_bars_created", 0)) + 1
        if not index_without_volume:
            _last_day_volume[symbol] = volume_total
            _last_volume_date[symbol] = session_date
            _last_volume_timestamp[symbol] = stamp
    # Derived 5m/15m bars are built only by the dedicated sequential
    # candle-builder worker. Never rebuild derived timeframes per tick.
    _trace_candle(symbol, "accepted", stamp=stamp)


def handle_message(message):
    """Apply one queued FYERS event and record lock/processing latency.

    The measurements are diagnostic only. They do not alter tick eligibility,
    ordering, candle state, or the sequential derived-candle builder.
    """
    started = time.perf_counter()
    _SOCKET_CANDLE_OWNERSHIP_LOCK.acquire()
    acquired = time.perf_counter()
    try:
        result = _handle_message_ordered(message)
    finally:
        finished = time.perf_counter()
        _SOCKET_CANDLE_OWNERSHIP_LOCK.release()

        wait_ms = max(0.0, (acquired - started) * 1000.0)
        hold_ms = max(0.0, (finished - acquired) * 1000.0)
        duration_ms = max(0.0, (finished - started) * 1000.0)
        symbol = (
            message.get("symbol")
            if isinstance(message, dict) and isinstance(message.get("symbol"), str)
            else "UNKNOWN"
        )
        with _LOCK:
            processing = _candle_trace.setdefault("processing", {})
            processing["messages"] = int(processing.get("messages") or 0) + 1
            processing["last_duration_ms"] = round(duration_ms, 3)
            processing["max_duration_ms"] = round(
                max(float(processing.get("max_duration_ms") or 0.0), duration_ms), 3
            )
            processing["last_lock_wait_ms"] = round(wait_ms, 3)
            processing["max_lock_wait_ms"] = round(
                max(float(processing.get("max_lock_wait_ms") or 0.0), wait_ms), 3
            )
            processing["last_lock_hold_ms"] = round(hold_ms, 3)
            processing["max_lock_hold_ms"] = round(
                max(float(processing.get("max_lock_hold_ms") or 0.0), hold_ms), 3
            )
            symbol_row = processing.setdefault("symbols", {}).setdefault(
                symbol, {"messages": 0, "last_duration_ms": 0.0, "max_duration_ms": 0.0}
            )
            symbol_row["messages"] = int(symbol_row.get("messages") or 0) + 1
            symbol_row["last_duration_ms"] = round(duration_ms, 3)
            symbol_row["max_duration_ms"] = round(
                max(float(symbol_row.get("max_duration_ms") or 0.0), duration_ms), 3
            )
    return result


def _handle_message_ordered(message):
    """Normalize documented FYERS SymbolUpdate messages without fabricating index trade times."""
    if _stopping.is_set():
        return False
    if not isinstance(message, dict):
        _trace_candle("UNKNOWN", "rejected", "MESSAGE_NOT_OBJECT")
        return False
    message_type = message.get("type")
    symbol = message.get("symbol")
    if not isinstance(symbol, str) or symbol not in _SYMBOLS:
        _trace_candle(symbol, "rejected", "UNKNOWN_OR_INVALID_SYMBOL", message_type=message_type)
        return False
    if message_type == "dp":
        # Depth traffic is tracked as transport telemetry but must not replace
        # the last trade/candle pipeline state shown for this symbol.
        with _LOCK:
            counts = _candle_trace["messages_by_type"]
            counts["dp"] = int(counts.get("dp", 0)) + 1
    else:
        _trace_candle(symbol, "received", message_type=message_type)
    is_index = symbol in _INDEX_SYMBOLS
    if message_type == "dp":
        if is_index or symbol not in WATCHLIST.values():
            return False
        bids, asks = [], []
        for level in range(1, 6):
            bid_price = _number(message.get(f"bid_price{level}"))
            ask_price = _number(message.get(f"ask_price{level}"))
            try:
                bid_size = max(0, int(message.get(f"bid_size{level}") or 0))
                ask_size = max(0, int(message.get(f"ask_size{level}") or 0))
                bid_orders = max(0, int(message.get(f"bid_order{level}") or 0))
                ask_orders = max(0, int(message.get(f"ask_order{level}") or 0))
            except (TypeError, ValueError, OverflowError):
                bid_size = ask_size = bid_orders = ask_orders = 0
            bids.append({"price": bid_price, "size": bid_size, "orders": bid_orders})
            asks.append({"price": ask_price, "size": ask_size, "orders": ask_orders})
        received_at = time.time()
        top_valid = bool(bids[0]["price"] and asks[0]["price"] and bids[0]["size"] > 0
                         and asks[0]["size"] > 0 and bids[0]["price"] <= asks[0]["price"])
        with _LOCK:
            _depth_quotes[symbol] = {
                "symbol": symbol, "bids": bids, "asks": asks,
                "bid": bids[0]["price"], "ask": asks[0]["price"],
                "bid_size": bids[0]["size"], "ask_size": asks[0]["size"],
                "received_at": received_at, "valid": top_valid,
                "source": "FYERS_DEPTH_SOCKET",
            }
            _state["depth_messages_received"] = int(_state.get("depth_messages_received") or 0) + 1
        return True
    # FYERS sends equity updates as sf, but index updates as if. The index
    # payload has no last_traded_time or traded-volume field.
    if (is_index and message_type != "if") or (not is_index and message_type != "sf"):
        _trace_candle(symbol, "rejected", "UNSUPPORTED_UPDATE_TYPE", stamp=None)
        return False
    ltp = _number(message.get("ltp"))
    if ltp is None:
        _trace_candle(symbol, "rejected", "INVALID_OR_MISSING_LTP")
        return False
    received_at = time.time()
    if is_index:
        traded_at = None
        raw_feed_time = message.get("exch_feed_time")
        exchange_feed_time = _epoch(raw_feed_time)
        if raw_feed_time is not None and exchange_feed_time is None:
            _trace_candle(symbol, "rejected", "INVALID_INDEX_EXCHANGE_FEED_TIME")
            return False
        if exchange_feed_time is not None:
            feed_age = received_at - exchange_feed_time
            if feed_age < -_INDEX_FUTURE_TOLERANCE_SECONDS:
                _trace_candle(symbol, "rejected", "FUTURE_INDEX_EXCHANGE_FEED_TIME", stamp=exchange_feed_time)
                return False
            if feed_age > _INDEX_MAX_FEED_AGE_SECONDS:
                _trace_candle(symbol, "rejected", "STALE_INDEX_EXCHANGE_FEED_TIME", stamp=exchange_feed_time)
                return False
            observation_at = exchange_feed_time
            timestamp_source = "EXCHANGE_FEED_TIME"
        else:
            # Keep the live quote for diagnostics, but never use local receipt
            # time as an exchange-time candle timestamp.
            observation_at = int(received_at)
            timestamp_source = "SOCKET_RECEIVE_TIME"
        volume = last_qty = 0
    else:
        traded_at = _epoch(message.get("last_traded_time"))
        if traded_at is None:
            _trace_candle(symbol, "rejected", "MISSING_OR_INVALID_LAST_TRADE_TIME")
            return False
        observation_at = traded_at
        timestamp_source = "EXCHANGE_LAST_TRADE_TIME"
        try:
            volume = max(0, int(message.get("vol_traded_today", 0) or 0))
        except (TypeError, ValueError, OverflowError):
            volume = 0
        try:
            last_qty = max(0, int(message.get("last_traded_qty") or 0))
        except (TypeError, ValueError, OverflowError):
            last_qty = 0
    bid = _number(message.get("bid_price")) if not is_index else None
    ask = _number(message.get("ask_price")) if not is_index else None
    quote = {
        "symbol": symbol, "ltp": ltp, "bid": bid, "ask": ask,
        "volume": volume, "last_trade_timestamp": traded_at,
        "observation_timestamp": observation_at, "timestamp_source": timestamp_source,
        "received_at": received_at, "exchange_feed_time": _epoch(message.get("exch_feed_time")),
        "open": _number(message.get("open_price")), "high": _number(message.get("high_price")),
        "low": _number(message.get("low_price")), "previous_close": _number(message.get("prev_close_price")),
        "change": message.get("ch"), "change_pct": message.get("chp"),
        "source": "FYERS_DATA_SOCKET",
    }
    should_update_candles = bool(
        (is_index and timestamp_source == "EXCHANGE_FEED_TIME")
        or (not is_index and 0 <= received_at - traded_at <= 15)
    )
    with _LOCK:
        previous_trade = _last_trade_timestamp.get(symbol)
        if traded_at is not None and previous_trade is not None and traded_at < previous_trade:
            _trace_candle(symbol, "rejected", "OUT_OF_ORDER_EXCHANGE_TRADE", stamp=traded_at)
            return False
        if is_index:
            previous_observation = _last_observation_timestamp.get(symbol)
            if previous_observation is not None and observation_at < previous_observation:
                _trace_candle(symbol, "rejected", "OUT_OF_ORDER_INDEX_OBSERVATION", stamp=observation_at)
                return False
            _last_observation_timestamp[symbol] = observation_at
        # Only candle-eligible equity trades advance the ordering watermark.
        # A delayed (>15s) quote must not make a later-arriving, still-fresh
        # exchange trade look out of order and suppress its 1m candle update.
        if traded_at is not None and should_update_candles:
            _last_trade_timestamp[symbol] = traded_at
        _quotes[symbol] = quote
        quote["candle_eligible"] = should_update_candles
        quote["candle_skip_reason"] = (
            None if should_update_candles
            else "MISSING_INDEX_EXCHANGE_FEED_TIME" if is_index
            else "STALE_OR_FUTURE_EXCHANGE_TRADE"
        )
        if not should_update_candles and not is_index:
            _trace_candle(symbol, "rejected", "STALE_OR_FUTURE_EXCHANGE_TRADE", stamp=traded_at)
        _quotes[symbol] = quote
        _state["last_message_at"] = datetime.fromtimestamp(received_at, timezone.utc).isoformat()
        _state["messages_received"] += 1
        _state["symbols_seen"] = len(_quotes)
    if should_update_candles:
        try:
            _update_candles(
                symbol, ltp, volume, observation_at, last_qty,
                timestamp_source=timestamp_source,
            )
        except Exception:
            with _LOCK:
                _CANDLE_BUILD_STATE["timeframe_failures"]["1m"] += 1
                failed = _CANDLE_BUILD_STATE["last_pass_failed_symbols"]["1m"]
                if symbol not in failed:
                    failed.append(symbol)
            _logger.exception("1m candle construction failed for %s.", symbol)
            return False
    return True


def quote_snapshot(symbol: str, *, max_age_seconds: float = 15.0):
    with _LOCK:
        if not _state.get("connected"):
            return None
        row = _quotes.get(symbol)
        if not row:
            return None
        result = dict(row)
    age = time.time() - result["received_at"]
    if age < 0 or age > max_age_seconds:
        return None
    return result

def depth_snapshot(symbol: str, *, max_age_seconds: float = 30.0):
    """Return the latest genuine five-level FYERS depth update for display."""
    with _LOCK:
        if not _state.get("connected"):
            return None
        row = _depth_quotes.get(symbol)
        if not row:
            return None
        result = dict(row)
    age = time.time() - result["received_at"]
    if age < 0 or age > max_age_seconds:
        return None
    result["age_seconds"] = round(age, 2)
    result["fresh"] = bool(result.get("valid"))
    return result




def record_history_bootstrap(*args, **kwargs):
    """Serialize provider-history writes and 1m seeding with live candle construction."""
    with _CANDLE_BUILD_LOCK:
        return _record_history_bootstrap_locked(*args, **kwargs)

def _record_history_bootstrap_locked(
    symbol: str, minutes: int, rows, *, replace_existing: bool = False
) -> int:
    """Cache validated, completed same-session FYERS history without REST calls.

    With replace_existing=True, atomically merge a validated provider refresh
    into the existing same-session bootstrap. New rows replace matching
    timestamps, while previously validated rows remain available when a
    bounded refresh omits older opening-prefix candles. Empty or invalid
    responses never erase the last known validated bootstrap.

    Validated provider bars remain exclusively in a provenance-aware history
    cache. They never seed the canonical live 1m candle cache; live 5m and 15m
    construction can therefore consume only the observed WebSocket candle chain.
    Provider history remains available separately for historical strategy context.
    """
    if minutes not in (1, 5, 15) or not isinstance(rows, (list, tuple)) or symbol not in _SYMBOLS:
        return 0
    now = time.time()
    today = datetime.fromtimestamp(now, timezone.utc).astimezone(_IST).date()
    interval = minutes * 60
    accepted = {}
    allowed_dates = {today}
    if minutes == 1:
        observed_dates = sorted({
            local.date()
            for row in rows
            if isinstance(row, dict)
            and str(row.get("timestamp", "")).lstrip("-").isdigit()
            and int(row["timestamp"]) > 0
            for local in [datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(_IST)]
            if local.weekday() < 5 and (local.hour, local.minute) >= (9, 15)
            and (local.hour, local.minute) < (15, 30)
        })
        allowed_dates = set(observed_dates[-2:])
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            stamp = int(row["timestamp"])
            values = [float(row[key]) for key in ("open", "high", "low", "close", "volume")]
            op, high, low, close, volume = values
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        local_stamp = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST) if stamp > 0 else None
        if (stamp <= 0 or stamp % interval or stamp + interval > now
                or local_stamp is None or local_stamp.weekday() >= 5
                or (local_stamp.hour, local_stamp.minute) < (9, 15)
                or (local_stamp.hour, local_stamp.minute) >= (15, 30)
                or local_stamp.date() not in allowed_dates
                or not all(math.isfinite(value) for value in values)
                or min(op, high, low, close) <= 0 or volume < 0
                or high < max(op, close, low) or low > min(op, close, high)):
            continue
        accepted[stamp] = {
            "timestamp": stamp, "open": op, "high": high, "low": low,
            "close": close, "volume": volume, "complete": True,
            # Provider OHLCV volume is useful strategy history, but a single
            # bar does not establish a time-of-day volume baseline.
            "volume_baseline_valid": False,
            "volume_source": "FYERS_HISTORY_VOLUME_NOT_TOD_BASELINE",
            "timestamp_source": "FYERS_HISTORY_CANDLE_TIMESTAMP",
            "source": "FYERS_HISTORY_BOOTSTRAP",
        }
    key = (str(symbol), minutes)
    with _LOCK:
        if replace_existing:
            # Build the replacement off to the side, then publish it in one
            # lock-held assignment. Merge by timestamp so a short provider
            # tail refresh cannot discard a previously validated 09:15 prefix.
            target = dict(_history_candles.get(key, {}))
            if minutes == 1:
                target = {
                    stamp: row for stamp, row in target.items()
                    if datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST).date() in allowed_dates
                }
            if accepted:
                target.update(accepted)
                if len(target) > 1200:
                    for old in sorted(target)[:-1000]:
                        target.pop(old, None)
                _history_candles[key] = target
        else:
            target = _history_candles.setdefault(key, {})
            target.update(accepted)
            if len(target) > 1200:
                for old in sorted(target)[:-1000]:
                    target.pop(old, None)
    # Provider history remains isolated in _history_candles. It must never
    # enter the canonical 1m cache: every live 1m constituent used for 5m
    # construction must have originated from an observed FYERS socket tick.
    return len(accepted)


def history_bootstrap_snapshot(symbol: str, minutes: int = 5):
    if minutes not in (1, 5, 15):
        raise ValueError("Only 1-minute, 5-minute and 15-minute history bootstrap is supported.")
    now = time.time()
    with _LOCK:
        rows = [dict(row) for row in _history_candles.get((symbol, minutes), {}).values()]
    rows.sort(key=lambda row: row["timestamp"])
    rows = [row for row in rows if row["timestamp"] + minutes * 60 <= now]
    latest = rows[-1] if rows else None
    session_dates = sorted({
        datetime.fromtimestamp(row["timestamp"], timezone.utc).astimezone(_IST).date().isoformat()
        for row in rows
    })
    return {
        "completed_candles": len(rows),
        "session_dates": session_dates,
        "sessions_covered": len(session_dates),
        "latest_completed_timestamp": latest["timestamp"] if latest else None,
        "latest_completed_age_seconds": round(now - (latest["timestamp"] + minutes * 60), 1) if latest else None,
        "source": "FYERS_HISTORY_BOOTSTRAP" if latest else None,
    }


def candle_snapshot(symbol: str, minutes: int = 5, *, completed_only: bool = True):
    if minutes not in (1, 5, 15):
        raise ValueError("Only local 1-minute, 5-minute and 15-minute candles are supported.")
    with _LOCK:
        rows = [dict(row) for row in _candles.get((symbol, minutes), {}).values()]
    rows.sort(key=lambda row: row["timestamp"])
    now = time.time()
    if completed_only:
        rows = [
            row for row in rows
            if row["timestamp"] + minutes * 60 <= now
            and row.get("complete") is True
        ]
    max_age = {1: 120.0, 5: 360.0, 15: 1200.0}[minutes]
    for row in rows:
        row["quality"] = classify_candle(
            row, minutes, now_epoch=now, is_index=symbol in _INDEX_SYMBOLS,
            max_age_seconds=max_age,
        )
    return rows


def request_candle_rebuild() -> bool:
    """Wake the existing single candle builder after an explicit history repair.

    This does not create a worker, make a REST request, or run candle logic in
    the caller. The normal 1m -> 5m -> 15m builder remains the sole writer.
    """
    if _pipeline_stop.is_set():
        return False
    _candle_builder_wakeup.set()
    return True


def strategy_candle_bundle(symbol: str, five_minute_history, *, now=None,
                           include_volume_diagnostics: bool = True) -> dict:
    """Take a generation-consistent price snapshot and optionally inspect volume.

    Price/source validity controls whether completed socket candles can reach
    candidate screening. The scanner can defer volume attribution until a
    symbol is selected for its watchlist. This is a read-only snapshot option;
    it does not touch tick ingestion or candle construction.
    Reconnects, missing bars, and snapshot races still fail closed.
    """
    from core.time_utils import IST, epoch_ist_date
    from services.strategy_engine import aggregate_15m

    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    session_date = observed_at.astimezone(IST).date()
    is_index = symbol in _INDEX_SYMBOLS

    with _LOCK:
        state = {
            "connected": bool(_state.get("connected")),
            "recovery_required": bool(_state.get("recovery_required")),
            "reconnect_gap_detected": bool(_state.get("reconnect_gap_detected")),
            "feed_generation": int(_state.get("feed_generation") or 0),
        }
        local_5m = [dict(row) for row in _candles.get((symbol, 5), {}).values()]
        local_15m = [dict(row) for row in _candles.get((symbol, 15), {}).values()]

    def eligible_current(rows, minutes):
        accepted = []
        for row in rows:
            try:
                stamp = int(row["timestamp"])
                if (epoch_ist_date(stamp) != session_date
                        or stamp + minutes * 60 > observed_at.timestamp()
                        or row.get("complete") is not True
                        or row.get("all_constituents_socket_observed") is not True
                        or int(row.get("ticks") or 0) <= 0):
                    continue
                # Volume attribution is deliberately not a candle/feed gate.
                # Candidate-level scanner checks it before RVOL/VWAP scoring.
                accepted.append(row)
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
        return sorted(accepted, key=lambda row: int(row["timestamp"]))

    if not state["connected"] or state["recovery_required"] or state["reconnect_gap_detected"]:
        return {
            "synchronized": False, "status": "BLOCKED",
            "reason": "SOCKET_DISCONNECTED_OR_RECOVERY_REQUIRED",
            "feed_generation": state["feed_generation"],
            "candles_5m": list(five_minute_history or []), "candles_15m": [],
        }

    canonical_5m = eligible_current(local_5m, 5)
    provided_current = {
        int(row["timestamp"]): row
        for row in (five_minute_history or [])
        if epoch_ist_date(row.get("timestamp")) == session_date
    }
    reason = None
    if not canonical_5m:
        reason = "NO_VALIDATED_CANONICAL_CURRENT_SESSION_5M"
    else:
        for row in canonical_5m:
            stamp = int(row["timestamp"])
            supplied = provided_current.get(stamp)
            if supplied is None:
                reason = "SCANNER_5M_SNAPSHOT_MISSING_CANONICAL_FEED_BAR"
                break
            try:
                if any(
                    not math.isclose(float(row[field]), float(supplied[field]),
                                     rel_tol=0.0, abs_tol=1e-9)
                    for field in ("open", "high", "low", "close", "volume")
                ):
                    reason = "SCANNER_5M_SNAPSHOT_DIFFERS_FROM_CANONICAL_FEED"
                    break
            except (KeyError, TypeError, ValueError, OverflowError):
                reason = "SCANNER_5M_SNAPSHOT_INVALID_CANONICAL_BAR"
                break
    if reason:
        return {
            "synchronized": False, "status": "BLOCKED", "reason": reason,
            "feed_generation": state["feed_generation"],
            "canonical_5m_count": len(canonical_5m),
            "scanner_current_5m_count": len(provided_current),
            "candles_5m": list(five_minute_history or []), "candles_15m": [],
        }

    historical_5m = [
        row for row in (five_minute_history or [])
        if epoch_ist_date(row.get("timestamp")) < session_date
    ]
    historical_15m = aggregate_15m(historical_5m) if historical_5m else []
    canonical_15m = eligible_current(local_15m, 15)
    combined_15m = historical_15m + canonical_15m
    combined_15m.sort(key=lambda row: int(row["timestamp"]))
    result = {
        "synchronized": True, "status": "SYNCED", "reason": None,
        "feed_generation": state["feed_generation"],
        "canonical_5m_count": len(canonical_5m),
        "canonical_15m_count": len(canonical_15m),
        "historical_15m_count": len(historical_15m),
        "candles_5m": list(five_minute_history or []),
        "candles_15m": combined_15m,
        "source": "FYERS_REST_HISTORY_PLUS_CANONICAL_WEBSOCKET_CANDLES",
        "observed_at": observed_at.isoformat(),
        "live_orders_enabled": False, "entry_authorized": False,
    }
    if include_volume_diagnostics:
        latest_5m = canonical_5m[-1] if canonical_5m else None
        latest_volume_evidence = (
            dict(latest_5m.get("volume_observation_diagnostic") or {})
            if latest_5m else {}
        )
        cumulative_session_volume = latest_volume_evidence.get("last_cumulative_volume")
        try:
            cumulative_session_volume = int(cumulative_session_volume)
        except (TypeError, ValueError, OverflowError):
            cumulative_session_volume = None
        latest_bucket_matches = bool(
            latest_5m
            and int(latest_volume_evidence.get("bucket_timestamp") or 0)
                == int(latest_5m.get("timestamp") or 0)
        )
        latest_bucket_volume_verified = bool(
            latest_bucket_matches
            and latest_5m.get("volume_baseline_valid") is True
            and latest_5m.get("volume_integrity_invalidated") is not True
        )
        with _LOCK:
            session_counter_integrity = dict(
                _session_volume_counter_integrity.get(symbol) or {}
            )
            latest_quote = dict(_quotes.get(symbol) or {})
        quote_received_at = latest_quote.get("received_at")
        try:
            quote_age_seconds = max(
                0.0, observed_at.timestamp() - float(quote_received_at)
            )
        except (TypeError, ValueError, OverflowError):
            quote_age_seconds = None
        observation_stamp = latest_volume_evidence.get("last_trade_timestamp")
        try:
            observation_stamp = int(observation_stamp)
        except (TypeError, ValueError, OverflowError):
            observation_stamp = None
        bucket_stamp = int(latest_5m.get("timestamp") or 0) if latest_5m else 0
        observation_in_bucket = bool(
            observation_stamp is not None
            and bucket_stamp <= observation_stamp < bucket_stamp + 300
        )
        session_counter_valid = bool(
            session_counter_integrity.get("session_date") == session_date.isoformat()
            and session_counter_integrity.get("valid") is True
        )
        session_volume_valid = bool(
            not is_index
            and latest_bucket_matches
            and observation_in_bucket
            and session_counter_valid
            and cumulative_session_volume is not None
            and cumulative_session_volume > 0
            and quote_age_seconds is not None
            and quote_age_seconds <= 15.0
            and latest_quote.get("volume") is not None
            and int(latest_quote.get("volume") or 0) >= cumulative_session_volume
        )
        result["current_5m_volume_verified"] = bool(
            is_index or latest_bucket_volume_verified
        )
        result["current_5m_volume_timestamp"] = bucket_stamp or None
        result["current_5m_volume_unverified_timestamps"] = (
            [] if is_index or latest_bucket_volume_verified
            else [bucket_stamp] if bucket_stamp else []
        )
        result["current_session_cumulative_volume_valid"] = bool(
            is_index or session_volume_valid
        )
        result["current_session_cumulative_volume_reason"] = (
            "SESSION_VOLUME_VALID" if is_index or session_volume_valid
            else session_counter_integrity.get("reason")
            or ("SESSION_VOLUME_STALE" if quote_age_seconds is None or quote_age_seconds > 15.0
                else "SESSION_VOLUME_OBSERVATION_NOT_IN_LATEST_COMPLETED_5M_BUCKET"
                if not observation_in_bucket
                else "SESSION_VOLUME_UNAVAILABLE")
        )
        result["current_session_cumulative_volume"] = (
            cumulative_session_volume if session_volume_valid else None
        )
        result["current_session_cumulative_volume_timestamp"] = (
            bucket_stamp if session_volume_valid else None
        )
        result["current_session_cumulative_volume_observation_timestamp"] = (
            observation_stamp if session_volume_valid else None
        )
        result["current_session_cumulative_volume_observed_at"] = (
            session_counter_integrity.get("last_observed_at")
            if session_volume_valid else None
        )
        result["current_session_cumulative_volume_quote_age_seconds"] = (
            round(quote_age_seconds, 3) if quote_age_seconds is not None else None
        )
        # Candidate eligibility depends on the latest completed 5m volume.
        # Earlier 1m attribution can be ambiguous at minute boundaries while
        # the 5m cumulative delta remains exact; preserve those details without
        # making earlier 1m flags a false blocker for the current 5m signal.
        diagnostic_rows = [latest_5m] if latest_5m and not is_index else []
        result["current_5m_volume_diagnostics"] = [
            {
                "timestamp": int(row["timestamp"]),
                "volume": row.get("volume"),
                "volume_baseline_valid": row.get("volume_baseline_valid") is True,
                "volume_integrity_invalidated": row.get("volume_integrity_invalidated") is True,
                "volume_source": row.get("volume_source"),
                "volume_baseline_reason": row.get("volume_baseline_reason"),
                "volume_observation": dict(row.get("volume_observation_diagnostic") or {}),
                "session_cumulative_volume_valid": session_volume_valid,
                "session_cumulative_volume_reason": result["current_session_cumulative_volume_reason"],
                "session_cumulative_volume": cumulative_session_volume,
                "session_cumulative_volume_observation_timestamp": observation_stamp,
                "session_cumulative_volume_quote_age_seconds": result["current_session_cumulative_volume_quote_age_seconds"],
                "constituent_count": row.get("constituent_count"),
                "expected_constituent_count": row.get("expected_constituent_count"),
                "constituents": [
                    {
                        "timestamp": item.get("timestamp"),
                        "source": item.get("source"),
                        "ticks": item.get("ticks"),
                        "volume_baseline_valid": item.get("volume_baseline_valid") is True,
                        "volume_baseline_reason": item.get("volume_baseline_reason"),
                        "volume_integrity_invalidated": item.get("volume_integrity_invalidated") is True,
                        "volume_source": item.get("volume_source"),
                        "volume_observation": dict(item.get("volume_observation_diagnostic") or {}),
                    }
                    for item in (row.get("constituent_diagnostics") or [])
                ],
            }
            for row in diagnostic_rows
        ]
    return result


def strategy_15m_snapshot(symbol: str, five_minute_history, *, now=None):
    """Return historical 15m bars plus Data Feed-owned current-session 15m bars.

    Historical 5m bars are aggregated only for prior sessions. Current-session
    15m bars are consumed from the canonical socket candle engine, avoiding a
    second scanner-side reconstruction of bars already built by the Data Feed.
    """
    from core.time_utils import IST, epoch_ist_date
    from services.strategy_engine import aggregate_15m

    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    session_date = observed_at.astimezone(IST).date()
    historical = [
        row for row in (five_minute_history or [])
        if epoch_ist_date(row.get("timestamp")) < session_date
    ]
    historical_15m = aggregate_15m(historical) if historical else []
    socket_state = snapshot()
    socket_history_usable = bool(
        socket_state.get("connected")
        and not socket_state.get("recovery_required")
        and not socket_state.get("reconnect_gap_detected")
    )
    # This path is used directly by the scanner, so it must apply the same
    # reconnect-gap gate as fetch_strategy_history. Provider 5m fallback below
    # remains available because it is independently timestamped history.
    current_15m = (
        candle_snapshot(symbol, 15, completed_only=True)
        if socket_history_usable else []
    )
    is_index = symbol in _INDEX_SYMBOLS
    accepted_current = []
    for row in current_15m:
        try:
            if epoch_ist_date(row["timestamp"]) != session_date:
                continue
            if row.get("complete") is not True:
                continue
            if row.get("volume_integrity_invalidated") is True:
                continue
            if row.get("all_constituents_socket_observed") is not True:
                continue
            if int(row.get("ticks") or 0) <= 0:
                continue
            if not is_index and row.get("volume_baseline_valid") is not True:
                continue
            accepted_current.append(dict(row))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    socket_by_stamp = {int(row["timestamp"]): row for row in accepted_current}
    # Current-session 15m bars are sourced only from the sequential 1m->5m->15m
    # builder. Provider 5m history is not promoted into live 15m bars.
    combined = historical_15m + list(socket_by_stamp.values())
    combined.sort(key=lambda row: int(row["timestamp"]))
    return combined


def _history_derived_15m_quality(symbol: str, *, now_epoch: float) -> dict:
    """Describe complete current-session 15m buckets derived from validated 5m history.

    A bucket is accepted only when its three exact 5m constituents are present,
    completed, aligned to the 5m grid, and belong to today's NSE session.
    This is diagnostic metadata only; it does not create or persist candles.
    """
    today = datetime.fromtimestamp(now_epoch, timezone.utc).astimezone(_IST).date()
    with _LOCK:
        rows = [
            dict(row) for row in _history_candles.get((symbol, 5), {}).values()
        ]
    grouped = {}
    for row in rows:
        try:
            stamp = int(row["timestamp"])
            values = [float(row[key]) for key in ("open", "high", "low", "close", "volume")]
            op, high, low, close, volume = values
            local_stamp = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST)
            if (local_stamp.date() != today or local_stamp.weekday() >= 5
                    or stamp % 300 or stamp + 300 > now_epoch
                    or not all(math.isfinite(value) for value in values)
                    or min(op, high, low, close) <= 0 or volume < 0
                    or high < max(op, close, low) or low > min(op, close, high)):
                continue
            bucket = stamp - (stamp % 900)
            grouped.setdefault(bucket, {})[stamp] = row
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    valid = []
    for bucket, constituents in grouped.items():
        expected = (bucket, bucket + 300, bucket + 600)
        if all(stamp in constituents for stamp in expected) and bucket + 900 <= now_epoch:
            valid.append(bucket)
    valid.sort()
    latest = valid[-1] if valid else None
    return {
        "completed_candles": len(valid),
        "latest_completed_timestamp": latest,
        "latest_completed_age_seconds": round(now_epoch - (latest + 900), 1) if latest is not None else None,
        "source": "FYERS_HISTORY_5M_DERIVED_15M" if latest is not None else None,
        "constituent_count": 3 if latest is not None else 0,
    }


def _oldest_pending_queue_age_ms():
    """Return oldest queued event age without racing queue mutation."""
    oldest = None
    for message_queue in (*_MESSAGE_QUEUES, _DEPTH_MESSAGE_QUEUE):
        with message_queue.mutex:
            if message_queue.queue:
                queued_at = message_queue.queue[0][0]
                oldest = queued_at if oldest is None else min(oldest, queued_at)
    return round(max(0.0, (time.perf_counter() - oldest) * 1000.0), 3) if oldest is not None else 0.0



def connection_snapshot():
    """Return lightweight transport and queue-integrity state."""
    with _LOCK:
        result = {
            "connected": bool(_state.get("connected")),
            "status": _state.get("status"),
            "recovery_required": bool(_state.get("recovery_required")),
            "reconnect_gap_detected": bool(_state.get("reconnect_gap_detected")),
            "local_queue_data_gap": bool(_state.get("local_queue_data_gap")),
            "feed_generation": int(_state.get("feed_generation") or 0),
            "last_error": _state.get("last_error"),
        }
    with _QUEUE_DIAGNOSTICS_LOCK:
        result["depth_queue_data_gap"] = bool(
            _DEPTH_QUEUE_DIAGNOSTICS.get("overflow_latched")
        )
    result["local_queue_data_gap"] = bool(
        result["local_queue_data_gap"] or _QUEUE_OVERFLOW_EVENT.is_set()
    )
    result["depth_queue_data_gap"] = bool(
        result["depth_queue_data_gap"] or _DEPTH_QUEUE_OVERFLOW_EVENT.is_set()
    )
    return result

def snapshot():
    # Copy mutable state quickly; expensive diagnostics and candle classification
    # run after releasing the lock used by live tick ingestion.
    with _LOCK:
        now = time.time()
        state_snapshot = dict(_state)
        quotes = {key: dict(value) for key, value in _quotes.items()}
        depth_quotes = {key: dict(value) for key, value in _depth_quotes.items()}
        candles = {key: {stamp: dict(row) for stamp, row in rows.items()} for key, rows in _candles.items()}
        history_candles = {key: {stamp: dict(row) for stamp, row in rows.items()} for key, rows in _history_candles.items()}
        candle_trace = {
            **_candle_trace,
            "messages_by_type": dict(_candle_trace.get("messages_by_type") or {}),
            "rejections_by_reason": dict(_candle_trace.get("rejections_by_reason") or {}),
            "symbols": {
                symbol: {**row, "messages_by_type": dict(row.get("messages_by_type") or {}),
                         "rejections_by_reason": dict(row.get("rejections_by_reason") or {})}
                for symbol, row in (_candle_trace.get("symbols") or {}).items()
            },
        }
        socket_diagnostics = {
            **_socket_diagnostics,
            "subscription_requests": dict(_socket_diagnostics.get("subscription_requests") or {}),
            "symbol_subscriptions": {key: dict(value) for key, value in
                                     (_socket_diagnostics.get("symbol_subscriptions") or {}).items()},
        }
        candle_build_state = {
            **_CANDLE_BUILD_STATE,
            "timeframe_symbols_checked": dict(_CANDLE_BUILD_STATE.get("timeframe_symbols_checked") or {}),
        }
        candle_validation_state = {
            **_CANDLE_VALIDATION_STATE,
            "timeframe_symbols_checked": dict(_CANDLE_VALIDATION_STATE.get("timeframe_symbols_checked") or {}),
            "results": {
                symbol: {timeframe: dict(values) for timeframe, values in frames.items()}
                for symbol, frames in (_CANDLE_VALIDATION_STATE.get("results") or {}).items()
            },
        }
    with _CANDLE_CONSTRUCTION_DIAGNOSTICS_LOCK:
        construction_diagnostics = {
            symbol: {timeframe: dict(values) for timeframe, values in frames.items()}
            for symbol, frames in _CANDLE_CONSTRUCTION_DIAGNOSTICS.items()
        }
    with _CALLBACK_DIAGNOSTICS_LOCK:
        callback_diagnostics = dict(_CALLBACK_DIAGNOSTICS)
        callback_symbols = {key: dict(value) for key, value in
                            _CALLBACK_DIAGNOSTICS.get("symbol_callbacks", {}).items()}
        callback_minute_observations = {
            symbol: {int(stamp): dict(row) for stamp, row in rows.items()}
            for symbol, rows in _CALLBACK_MINUTE_OBSERVATIONS.items()
        }
        callback_source_minute_observations = {
            symbol: {int(stamp): dict(row) for stamp, row in rows.items()}
            for symbol, rows in _CALLBACK_SOURCE_MINUTE_OBSERVATIONS.items()
        }
    with _QUEUE_DIAGNOSTICS_LOCK:
        queue_diagnostics = dict(_queue_diagnostics)
        queue_shard_diagnostics = {key: dict(value) for key, value in _queue_shard_diagnostics.items()}
        depth_queue_diagnostics = dict(_DEPTH_QUEUE_DIAGNOSTICS)
    from services.exchange_calendar import load_nse_holidays
    nse_calendar = load_nse_holidays()
    symbol_health = {}
    for symbol in _SYMBOLS:
        quote = quotes.get(symbol)
        received_age = (now - quote["received_at"]) if quote else None
        trade_stamp = quote.get("last_trade_timestamp") if quote else None
        trade_age = (now - trade_stamp) if isinstance(trade_stamp, (int, float)) and not isinstance(trade_stamp, bool) else None
        depth = depth_quotes.get(symbol)
        depth_age = (now - depth["received_at"]) if depth else None
        trace = dict(candle_trace["symbols"].get(symbol) or {})
        trace["messages_by_type"] = dict(trace.get("messages_by_type") or {})
        trace["rejections_by_reason"] = dict(trace.get("rejections_by_reason") or {})
        last_event_age = (now - trace["last_event_at"]) if isinstance(trace.get("last_event_at"), (int, float)) else None
        with _CALLBACK_DIAGNOSTICS_LOCK:
            callback = dict(callback_symbols.get(symbol) or {})
        subscription = dict(
            socket_diagnostics.get("symbol_subscriptions", {}).get(f"SymbolUpdate:{symbol}") or {}
        )
        frames = {}
        for minutes in (1, 5, 15):
            bars = sorted(candles.get((symbol, minutes), {}).values(),
                          key=lambda row: row["timestamp"])
            completed = [
                bar for bar in bars
                if bar["timestamp"] + minutes * 60 <= now
                and bar.get("complete") is True
            ]
            latest = completed[-1] if completed else None
            in_progress = [bar for bar in bars if bar["timestamp"] + minutes * 60 > now]
            latest_observed = bars[-1] if bars else None
            history_rows = sorted(
                history_candles.get((symbol, minutes), {}).values(),
                key=lambda row: row["timestamp"],
            )
            history_completed = [
                bar for bar in history_rows
                if bar["timestamp"] + minutes * 60 <= now
            ]
            history_latest = history_completed[-1] if history_completed else None
            construction_diagnostic = {}
            if minutes in (5, 15):
                source_minutes = 1 if minutes == 5 else 5
                construction_diagnostic = dict(
                    construction_diagnostics.get(symbol, {}).get(f"{minutes}m") or {
                        "status": "WAITING",
                        "reason": "SOURCE_CHAIN_DIAGNOSTIC_NOT_YET_PUBLISHED",
                        "source_timeframe": f"{source_minutes}m",
                        "expected_source_count": minutes // source_minutes,
                        "observed_source_count": None,
                        "consecutive_completed_source_count": None,
                        "observed_source_timestamps": [],
                        "missing_source_timestamps": [],
                        "unconfirmed_source_timestamps": [],
                        "forming_source_timestamps": [],
                        "pending_source_timestamps": [],
                        "diagnostic_available": False,
                    }
                )
                if minutes == 15:
                    construction_diagnostic["required_for_scanner"] = (
                        symbol != "NSE:INDIAVIX-INDEX"
                    )
            frames[f"{minutes}m"] = {
                **({"construction_diagnostic": construction_diagnostic} if minutes in (5, 15) else {}),
                **({
                    "history_derived_from_5m": (
                        candle_validation_state.get("results", {}).get(symbol, {}).get("15m", {}).get("history_derived_from_5m", {
                            "completed_candles": 0, "latest_completed_timestamp": None,
                            "latest_completed_age_seconds": None, "source": None,
                            "constituent_count": 0, "status": "WAITING",
                            "reason": "POST_BUILD_VALIDATION_PENDING",
                        })
                        if candle_validation_state.get("status") == "COMPLETE"
                        else {
                            "completed_candles": 0, "latest_completed_timestamp": None,
                            "latest_completed_age_seconds": None, "source": None,
                            "constituent_count": 0, "status": "WAITING",
                            "reason": "POST_BUILD_VALIDATION_PENDING",
                        }
                    )
                } if minutes == 15 else {}),
                "candles": len(bars),
                "completed_candles": len(completed),
                "in_progress_candles": len(in_progress),
                "latest_observed_timestamp": latest_observed["timestamp"] if latest_observed else None,
                "latest_observed_age_seconds": round(now - latest_observed["timestamp"], 1) if latest_observed else None,
                "latest_completed_timestamp": latest["timestamp"] if latest else None,
                "latest_completed_age_seconds": round(now - (latest["timestamp"] + minutes * 60), 1) if latest else None,
                "latest_volume_baseline_valid": bool(latest and latest.get("volume_baseline_valid")),
                "latest_quality": (
                    candle_validation_state.get("results", {}).get(symbol, {}).get(f"{minutes}m", {}).get("latest_quality")
                    if candle_validation_state.get("status") == "COMPLETE"
                    else {
                        "price_quality": "UNKNOWN", "volume_quality": "UNKNOWN",
                        "coverage_status": "UNKNOWN", "freshness": "UNKNOWN",
                        "source_provenance": "UNKNOWN", "price_only_usable": False,
                        "strategy_eligible": False,
                        "reasons": ["POST_BUILD_VALIDATION_PENDING"],
                    }
                ),
                "quality_counts": (
                    candle_validation_state.get("results", {}).get(symbol, {}).get(f"{minutes}m", {}).get("quality_counts", {"VALID": 0, "INVALID": 0})
                    if candle_validation_state.get("status") == "COMPLETE"
                    else {"VALID": 0, "INVALID": 0}
                ),
                "all_constituents_socket_observed": bool(
                    latest and (
                        latest.get("all_constituents_socket_observed") is True
                        if minutes > 1
                        else latest.get("source") == "FYERS_SOCKET_1M"
                        and isinstance(latest.get("ticks"), int)
                        and not isinstance(latest.get("ticks"), bool)
                        and latest.get("ticks", 0) > 0
                    )
                ),
                "socket_observed_constituent_count": (
                    latest.get("socket_observed_constituent_count")
                    if latest and minutes > 1
                    else (1 if latest and latest.get("source") == "FYERS_SOCKET_1M" else 0)
                ),
                "history_constituent_count": (
                    latest.get("history_constituent_count")
                    if latest and minutes > 1
                    else (1 if latest and latest.get("source") == "FYERS_HISTORY_BOOTSTRAP_1M" else 0)
                ),
                "latest_volume_source": latest.get("volume_source") if latest else None,
                "latest_volume_baseline_reason": (
                    "NOT_APPLICABLE_INDEX" if symbol in _INDEX_SYMBOLS
                    else str(latest.get("volume_baseline_reason") or (
                        "VALIDATED" if latest.get("volume_baseline_valid") is True
                        else "INTEGRITY_INVALIDATED" if latest.get("volume_integrity_invalidated") is True
                        else latest.get("volume_source") or "BASELINE_UNAVAILABLE"
                    )) if latest else None
                ),
                "latest_volume_observation_diagnostic": dict(
                    (latest_observed or latest or {}).get("volume_observation_diagnostic") or {}
                ),
                "latest_timestamp_source": latest.get("timestamp_source") if latest else None,
                "latest_completed_constituents": list(latest.get("constituent_diagnostics") or []) if latest else [],
                "latest_observed_constituents": list(latest_observed.get("constituent_diagnostics") or []) if latest_observed else [],
                "history_bootstrap": {
                    "completed_candles": len(history_completed),
                    "latest_completed_timestamp": history_latest["timestamp"] if history_latest else None,
                    "latest_completed_age_seconds": round(now - (history_latest["timestamp"] + minutes * 60), 1) if history_latest else None,
                    "source": "FYERS_HISTORY_BOOTSTRAP" if history_latest else None,
                    "timestamp_source": history_latest.get("timestamp_source") if history_latest else None,
                },
            }
        minute_continuity = _one_minute_session_continuity_diagnostic(
            candles.get((symbol, 1), {}).values(),
            callback_minute_observations.get(symbol, {}),
            socket_diagnostics.get("last_disconnect_at"),
            now,
            generation_started_at=candle_build_state.get("feed_generation_started_at"),
            source_minute_observations=callback_source_minute_observations.get(symbol, {}),
            calendar_available=bool(nse_calendar.get("available")),
            holidays=nse_calendar.get("holidays") or set(),
        )
        processing_trace = (
            (_candle_trace.get("processing") or {}).get("symbols") or {}
        ).get(symbol, {})
        symbol_health[symbol] = {
            "local_1m_session_continuity": minute_continuity,
            "candle_trace": trace,
            "candle_pipeline": {
                "processing_messages": int(processing_trace.get("messages") or 0),
                "processing_last_duration_ms": processing_trace.get("last_duration_ms"),
                "processing_max_duration_ms": processing_trace.get("max_duration_ms"),
                "messages_by_type": dict(trace.get("messages_by_type") or {}),
                "accepted_trade_updates": int(trace.get("accepted_ticks") or 0),
                "rejected_trade_updates": int(trace.get("rejected_ticks") or 0),
                "rejections_by_reason": dict(trace.get("rejections_by_reason") or {}),
                "last_rejection_reason": trace.get("last_rejection_reason"),
                "one_minute_bars_created": int(trace.get("one_minute_bars_created") or 0),
                "last_exchange_timestamp": trace.get("last_exchange_timestamp"),
                "last_event": trace.get("last_event"),
            },
            "last_event_age_seconds": round(last_event_age, 1) if last_event_age is not None else None,
            "depth_seen": bool(depth),
            "depth_age_seconds": round(depth_age, 1) if depth_age is not None else None,
            "depth_fresh": bool(depth_age is not None and 0 <= depth_age <= 30),
            "depth_valid": bool(depth and depth.get("valid")),
            "quote_seen": bool(quote),
            "quote_received_at": quote.get("received_at") if quote else None,
            "exchange_feed_time": quote.get("exchange_feed_time") if quote else None,
            "observation_timestamp": quote.get("observation_timestamp") if quote else None,
            "timestamp_source": quote.get("timestamp_source") if quote else None,
            "last_message_type": trace.get("last_message_type"),
            "subscription_call_status": subscription.get("status", "NOT_REQUESTED"),
            "subscription_call_method": subscription.get("method"),
            "subscription_call_error_type": subscription.get("error_type"),
            "raw_callback_count": int(callback.get("count") or 0),
            "last_raw_callback_at": callback.get("last_callback_at"),
            "last_raw_callback_message_type": callback.get("last_message_type"),
            "quote_age_seconds": round(received_age, 1) if received_age is not None else None,
            "last_trade_age_seconds": round(trade_age, 1) if trade_age is not None else None,
            "quote_fresh": bool(received_age is not None and 0 <= received_age <= 15),
            "last_trade_fresh": bool(trade_age is not None and 0 <= trade_age <= 15),
            "candles": frames,
        }
    return {
        **state_snapshot,
        "snapshot_at": now,
        "symbols_seen": len(quotes),
        "fresh_symbols": sum(1 for item in symbol_health.values() if item["quote_fresh"]),
        "symbol_health": symbol_health,
        "local_1m_candle_symbols": sum(1 for symbol in _SYMBOLS if any(
            bar.get("source") == "FYERS_SOCKET_1M"
            and int(bar.get("ticks") or 0) > 0
            for bar in candles.get((symbol, 1), {}).values())),
        "local_5m_candle_symbols": sum(1 for (symbol, minutes), bars in candles.items() if minutes == 5 and bars),
        "local_15m_candle_symbols": sum(1 for (symbol, minutes), bars in candles.items() if minutes == 15 and bars),
        "local_1m_completed_symbols": sum(1 for symbol in _SYMBOLS if any(
            bar["timestamp"] + 60 <= now
            and bar.get("source") == "FYERS_SOCKET_1M"
            and int(bar.get("ticks") or 0) > 0
            for bar in candles.get((symbol, 1), {}).values())),
        "local_5m_completed_symbols": sum(1 for symbol in _SYMBOLS if any(
            bar.get("complete") is True and bar["timestamp"] + 300 <= now
            for bar in candles.get((symbol, 5), {}).values())),
        "local_15m_completed_symbols": sum(1 for symbol in _SYMBOLS if any(
            bar.get("complete") is True and bar["timestamp"] + 900 <= now
            for bar in candles.get((symbol, 15), {}).values())),
        "candle_build_progress": {
            **dict(candle_build_state),
            "mode": "SEQUENTIAL",
            "worker_count": 1,
            "worker_alive": bool(_candle_builder_thread and _candle_builder_thread.is_alive()),
            "symbols_total": len(_SYMBOLS),
            "validation": {
                "status": candle_validation_state.get("status", "PENDING"),
                "generation": candle_validation_state.get("generation", 0),
                "started_at": candle_validation_state.get("started_at"),
                "completed_at": candle_validation_state.get("completed_at"),
                "symbols_checked": candle_validation_state.get("symbols_checked", 0),
                "timeframe_symbols_checked": dict(candle_validation_state.get("timeframe_symbols_checked") or {}),
                "last_error": candle_validation_state.get("last_error"),
            },
        },
        "candle_validation": {
            "status": candle_validation_state.get("status", "PENDING"),
            "generation": candle_validation_state.get("generation", 0),
            "started_at": candle_validation_state.get("started_at"),
            "completed_at": candle_validation_state.get("completed_at"),
            "symbols_checked": candle_validation_state.get("symbols_checked", 0),
            "timeframe_symbols_checked": dict(candle_validation_state.get("timeframe_symbols_checked") or {}),
            "last_error": candle_validation_state.get("last_error"),
        },
        "message_queue_diagnostics": {
            **dict(queue_diagnostics),
            "pending": sum(message_queue.qsize() for message_queue in _MESSAGE_QUEUES),
            "depth_queue": dict(depth_queue_diagnostics),
            "depth_pending": _DEPTH_MESSAGE_QUEUE.qsize(),
            "oldest_pending_age_ms": _oldest_pending_queue_age_ms(),
            "shards": {
                str(index): {
                    **dict(queue_shard_diagnostics[str(index)]),
                    "pending": message_queue.qsize(),
                }
                for index, message_queue in enumerate(_MESSAGE_QUEUES)
            },
            "health": (
                "BLOCKED" if queue_diagnostics.get("overflow_latched")
                else "DEGRADED" if (
                    sum(message_queue.qsize() for message_queue in _MESSAGE_QUEUES)
                    >= max(1, int(_MESSAGE_QUEUE_MAXSIZE * 0.8))
                    or any(
                        message_queue.qsize() >= max(1, int(_MESSAGE_QUEUE_SHARD_SIZE * 0.8))
                        for message_queue in _MESSAGE_QUEUES
                    )
                    or _oldest_pending_queue_age_ms() >= 1000
                )
                else "HEALTHY"
            ),
            "depth_health": (
                "DEGRADED" if depth_queue_diagnostics.get("overflow_latched")
                or _DEPTH_MESSAGE_QUEUE.qsize() >= 8000
                else "HEALTHY"
            ),
        },
        "socket_diagnostics": {
            **dict(socket_diagnostics),
            "raw_messages_received": callback_diagnostics["raw_messages_received"],
            "callback_errors": callback_diagnostics["callback_errors"],
            "callback_duration_ms_last": callback_diagnostics["callback_duration_ms_last"],
            "callback_duration_ms_max": callback_diagnostics["callback_duration_ms_max"],
            "symbol_callbacks": callback_symbols,
            "subscription_requests": dict(socket_diagnostics.get("subscription_requests") or {}),
            "symbol_subscriptions": {
                key: dict(value) for key, value in
                (socket_diagnostics.get("symbol_subscriptions") or {}).items()
            },
            
            "subscription_call_returned_symbols": sum(
                1 for value in (socket_diagnostics.get("symbol_subscriptions") or {}).values()
                if value.get("status") == "CALL_RETURNED"
            ),
            "subscription_call_failed_symbols": sum(
                1 for value in (socket_diagnostics.get("symbol_subscriptions") or {}).values()
                if value.get("status") == "CALL_FAILED"
            ),
            "symbols_with_raw_callbacks": len(callback_symbols),
        },
        "candle_diagnostics": {
            "messages_by_type": dict(candle_trace["messages_by_type"]),
            "accepted_ticks": candle_trace["accepted_ticks"],
            "rejected_ticks": candle_trace["rejected_ticks"],
            "rejections_by_reason": dict(candle_trace["rejections_by_reason"]),
            "bars_created": candle_trace["bars_created"],
            "last_event_at": candle_trace["last_event_at"],
        },
        "symbols_with_local_candles": sorted({key[0] for key, bars in candles.items() if bars}),
        "rest_fallback_enabled": True,
        "note": "FYERS events and candle aggregation are processed sequentially. Per-symbol feed freshness and candle coverage are diagnostics. Gaps or invalid volume baselines never authorize entries.",
    }


def _recover_history_after_connect():
    """Serialize recovery state changes with the single candle-state owner."""
    with _CANDLE_BUILD_LOCK:
        return _recover_history_after_connect_locked()

def _recover_history_after_connect_locked():
    """Finish socket transport recovery inline without a second worker.

    Recovery updates transport/volume-baseline state only. It never downloads
    history, creates candles, or starts a competing candle-construction path.
    """
    if _recovery_cancel.is_set():
        return
    today = datetime.now(_IST).date()
    now_epoch = time.time()
    with _LOCK:
        if not _state.get("connected") or _recovery_cancel.is_set():
            return
        for (_symbol, bucket), volume_state in _five_minute_volume_buckets.items():
            if int(bucket) + 300 > now_epoch:
                volume_state["baseline_valid"] = False
                volume_state["integrity_invalidated"] = True
                volume_state["reason"] = "FEED_RECOVERY_GAP"
        for symbol, quote in _quotes.items():
            received = quote.get("received_at", 0)
            traded_at = quote.get("last_trade_timestamp")
            traded_day = (datetime.fromtimestamp(traded_at, timezone.utc).astimezone(_IST).date()
                          if traded_at else None)
            if 0 <= now_epoch - received <= 15 and traded_day == today:
                today_key = today.isoformat()
                current_total = int(quote.get("volume") or 0)
                previous_total = _last_day_volume.get(symbol)
                previous_date = _last_volume_date.get(symbol)
                counter_integrity = _session_volume_counter_integrity.get(symbol)
                if not counter_integrity or counter_integrity.get("session_date") != today_key:
                    counter_integrity = {
                        "session_date": today_key, "valid": True, "reason": None,
                    }
                if (
                    previous_date == today_key and previous_total is not None
                    and current_total < int(previous_total)
                ):
                    counter_integrity = {
                        "session_date": today_key, "valid": False,
                        "reason": "CUMULATIVE_VOLUME_RESET_DURING_RECOVERY",
                    }
                _session_volume_counter_integrity[symbol] = counter_integrity
                _last_day_volume[symbol] = current_total
                _last_volume_date[symbol] = today_key
                if traded_at:
                    _last_volume_timestamp[symbol] = int(traded_at)
        # Do not trust an in-progress bar across a reconnect. Subsequent bars
        # become eligible only after a new live volume baseline is observed.
        for (symbol, minutes), rows in _candles.items():
            for stamp, bar in rows.items():
                local_day = datetime.fromtimestamp(stamp, timezone.utc).astimezone(_IST).date()
                if local_day == today and stamp + minutes * 60 > now_epoch:
                    bar["volume_baseline_valid"] = False
        queue_gap_latched = bool(
            _queue_diagnostics.get("overflow_latched")
            or _state.get("local_queue_data_gap")
        )
        if queue_gap_latched:
            _state["local_queue_data_gap"] = True
        gap_latched = bool(_state.get("reconnect_gap_detected"))
        _state.update(
            status="DEGRADED" if gap_latched or queue_gap_latched else "CONNECTED",
            connected=True,
            # A local queue loss is a data-integrity warning, not a transport
            # reconnect. Research remains available; final paper entry checks
            # independently reject this feed generation.
            recovery_required=gap_latched,
            reconnect_gap_detected=gap_latched,
            last_error=(
                "RECONNECT_GAP_REQUIRES_NEW_FEED_GENERATION" if gap_latched
                else "MESSAGE_QUEUE_OVERFLOW_DATA_GAP" if queue_gap_latched
                else None
            ),
            socket_recovery_completed_at=datetime.now(timezone.utc).isoformat(),
        )
    # Start the fresh observation only after recovery has cleared its
    # transport gate; otherwise the check would latch DEGRADED immediately.
    try:
        from routers.api import start_automatic_data_feed_quality_check
        start_automatic_data_feed_quality_check()
    except Exception:
        _logger.exception("Automatic fresh data-feed quality check could not start.")

def _subscribe_feed_symbols(socket, symbols, data_type):
    """Subscribe a feed in bulk, then retry per symbol if the bulk call raises.

    A returned SDK call is recorded as CALL_RETURNED, not as a server
    acknowledgement; the SDK callback does not expose a subscription ack.
    """
    requested = tuple(dict.fromkeys(symbols))
    if not requested:
        return
    try:
        socket.subscribe(symbols=list(requested), data_type=data_type)
    except Exception as bulk_error:
        with _LOCK:
            for symbol in requested:
                _socket_diagnostics.setdefault("symbol_subscriptions", {})[
                    f"{data_type}:{symbol}"
                ] = {
                    "status": "BULK_CALL_FAILED",
                    "method": "BULK",
                    "error_type": type(bulk_error).__name__,
                    "requested_at": time.time(),
                }
        # A single invalid/rejected symbol must not suppress all other
        # subscriptions. Individual calls remain on the socket connect thread.
        for symbol in requested:
            key = f"{data_type}:{symbol}"
            try:
                socket.subscribe(symbols=[symbol], data_type=data_type)
                row = {
                    "status": "CALL_RETURNED",
                    "method": "INDIVIDUAL_FALLBACK",
                    "error_type": None,
                    "requested_at": time.time(),
                }
            except Exception as exc:
                row = {
                    "status": "CALL_FAILED",
                    "method": "INDIVIDUAL_FALLBACK",
                    "error_type": type(exc).__name__,
                    "requested_at": time.time(),
                }
            with _LOCK:
                _socket_diagnostics.setdefault("symbol_subscriptions", {})[key] = row
    else:
        requested_at = time.time()
        with _LOCK:
            rows = _socket_diagnostics.setdefault("symbol_subscriptions", {})
            for symbol in requested:
                rows[f"{data_type}:{symbol}"] = {
                    "status": "CALL_RETURNED",
                    "method": "BULK",
                    "error_type": None,
                    "requested_at": requested_at,
                }
    with _LOCK:
        _socket_diagnostics.setdefault("subscription_requests", {})[data_type] = len(requested)


_POST_CONNECT_SETUP_GUARD = threading.Lock()
_POST_CONNECT_SETUP_PENDING = False


def _post_connect_setup(socket):
    """Reset and resubscribe a new socket generation outside SDK callbacks."""
    try:
        if _stopping.is_set() or socket is None:
            return False
        # Reject stale SDK callbacks before they can reset the active generation.
        with _LOCK:
            if _stopping.is_set() or socket is not _socket:
                return False
        # SDK auto-reconnect may resume messages without invoking on_connect.
        # Discard the previous generation before processing any resumed ticks.
        _begin_reconnect_generation_if_needed()
        with _LOCK:
            if _stopping.is_set() or socket is not _socket:
                return False
            connected_at = time.time()
            disconnected_at = _socket_diagnostics.get("last_disconnect_at")
            if disconnected_at is not None:
                _socket_diagnostics["last_reconnect_duration_seconds"] = round(
                    max(0.0, connected_at - disconnected_at), 3
                )
            _socket_diagnostics["last_connect_at"] = connected_at
            _socket_diagnostics["last_disconnect_at"] = None
            _quotes.clear()
            _depth_quotes.clear()
            _last_day_volume.clear()
            _last_volume_date.clear()
            _last_volume_timestamp.clear()
            _last_trade_timestamp.clear()
            _last_observation_timestamp.clear()
            _socket_diagnostics["subscription_requests"] = {}
            _socket_diagnostics["symbol_subscriptions"] = {}
            _socket_diagnostics["symbol_callbacks"] = {}
            with _CALLBACK_DIAGNOSTICS_LOCK:
                _CALLBACK_DIAGNOSTICS.update(
                    raw_messages_received=0, callback_errors=0,
                    callback_duration_ms_last=None, callback_duration_ms_max=0.0,
                    symbol_callbacks={},
                )
                _CALLBACK_MINUTE_OBSERVATIONS.clear()
                _CALLBACK_SOURCE_MINUTE_OBSERVATIONS.clear()
            _state.update(status="BOOTSTRAPPING", connected=True,
                          recovery_required=True, last_error=None)
        _subscribe_feed_symbols(socket, _SYMBOLS, "SymbolUpdate")
        _subscribe_feed_symbols(socket, tuple(WATCHLIST.values()), "DepthUpdate")
        _recover_history_after_connect()
        return True
    except Exception as exc:
        with _LOCK:
            _state.update(
                status="DEGRADED", connected=True,
                recovery_required=True,
                last_error="POST_CONNECT_SETUP_" + type(exc).__name__,
            )
        _logger.exception("FYERS post-connect setup failed.")
        return False


def _schedule_post_connect_setup(socket):
    """Coalesce SDK connect/message callbacks into one asynchronous recovery."""
    global _POST_CONNECT_SETUP_PENDING
    if socket is None or _stopping.is_set():
        return False
    with _POST_CONNECT_SETUP_GUARD:
        if _POST_CONNECT_SETUP_PENDING:
            return False
        _POST_CONNECT_SETUP_PENDING = True

    def run():
        global _POST_CONNECT_SETUP_PENDING
        try:
            _post_connect_setup(socket)
        finally:
            with _POST_CONNECT_SETUP_GUARD:
                _POST_CONNECT_SETUP_PENDING = False

    try:
        threading.Thread(
            target=run, name="TradingPartnerFyersPostConnectSetup", daemon=True,
        ).start()
        return True
    except Exception:
        with _POST_CONNECT_SETUP_GUARD:
            _POST_CONNECT_SETUP_PENDING = False
        raise


def _on_message(message):
    """Record transport liveness and enqueue SDK events without blocking.

    FYERS may resume delivering messages after an SDK-managed reconnect
    without a reliable on_connect callback. A message callback proves transport
    liveness and schedules the same asynchronous fresh-generation recovery used
    by on_connect. The callback itself remains enqueue-only and never clears
    reconnect/data-integrity latches.
    """
    try:
        if _stopping.is_set() or _pipeline_stop.is_set():
            return

        callback_at = time.time()
        # These scalar assignments are intentionally lock-free: the SDK
        # callback must never wait behind candle construction or validation.
        # _on_close / terminal worker exit can still supersede this state.
        _state["last_transport_callback_at"] = callback_at
        recovering = bool(
            _state.get("recovery_required") or _state.get("reconnect_gap_detected")
        )
        if recovering or _socket_diagnostics.get("last_connect_at") is None:
            # SDKs may omit an initial or resumed on_connect callback.
            # Timestamp the first observed transport callback conservatively;
            # recovery latches remain owned by post-connect setup.
            _socket_diagnostics["last_connect_at"] = callback_at
        _state["connected"] = True
        _state["status"] = "DEGRADED" if recovering else "CONNECTED"
        if recovering:
            # Do not perform reset/subscription work in the SDK callback.
            # The helper coalesces this with a possibly concurrent on_connect.
            _schedule_post_connect_setup(_socket)

        if isinstance(message, dict):
            payload = dict(message)
            symbol = payload.get("symbol")
            is_depth = payload.get("type") == "dp"
            message_queue = _DEPTH_MESSAGE_QUEUE if is_depth else _message_queue_for_symbol(symbol)
        else:
            payload = message
            is_depth = False
            message_queue = _message_queue_for_symbol(None)

        # Integer generation reads are atomic under CPython's GIL. A concurrent
        # generation change is fenced again by the consumer before event apply.
        generation = int(_state.get("feed_generation") or 0)
        message_queue.put_nowait((time.perf_counter(), generation, payload))

        # Best-effort telemetry: callback execution never waits on diagnostics.
        if _QUEUE_DIAGNOSTICS_LOCK.acquire(blocking=False):
            try:
                if is_depth:
                    _DEPTH_QUEUE_DIAGNOSTICS["enqueued"] += 1
                    pending = _DEPTH_MESSAGE_QUEUE.qsize()
                    _DEPTH_QUEUE_DIAGNOSTICS["pending"] = pending
                    _DEPTH_QUEUE_DIAGNOSTICS["max_pending"] = max(
                        int(_DEPTH_QUEUE_DIAGNOSTICS["max_pending"]), pending
                    )
                else:
                    _queue_diagnostics["enqueued"] += 1
                    shard_index = _SYMBOL_QUEUE_INDEX.get(symbol, 0) if isinstance(payload, dict) else 0
                    shard = _queue_shard_diagnostics[str(shard_index)]
                    shard["enqueued"] += 1
                    pending = message_queue.qsize()
                    shard["pending"] = pending
                    shard["max_pending"] = max(int(shard["max_pending"]), pending)
            finally:
                _QUEUE_DIAGNOSTICS_LOCK.release()
        if _CALLBACK_DIAGNOSTICS_LOCK.acquire(blocking=False):
            try:
                _CALLBACK_DIAGNOSTICS["raw_messages_received"] += 1
                if isinstance(payload, dict) and isinstance(symbol, str) and symbol in _SYMBOLS:
                    row = _CALLBACK_DIAGNOSTICS["symbol_callbacks"].setdefault(symbol, {"count": 0})
                    row["count"] = int(row.get("count") or 0) + 1
                    callback_at = time.time()
                    row["last_callback_at"] = callback_at
                    row["last_message_type"] = payload.get("type")
                    # Keep receipt-time attribution separate from the
                    # exchange/source timestamp. Equity uses last_traded_time;
                    # index ("if") updates expose exch_feed_time instead.
                    receipt_minute_start = int(callback_at // 60) * 60
                    observations = _CALLBACK_MINUTE_OBSERVATIONS.setdefault(symbol, {})
                    minute_row = observations.setdefault(receipt_minute_start, {
                        "callback_count": 0, "symbol_update_count": 0,
                        "latest_trade_timestamp": None,
                        "latest_source_timestamp": None,
                        "timestamp_source": None,
                    })
                    minute_row["callback_count"] += 1
                    if payload.get("type") in {"sf", "if"}:
                        minute_row["symbol_update_count"] += 1
                        source_value = (
                            payload.get("last_traded_time")
                            if payload.get("type") == "sf"
                            else payload.get("exch_feed_time")
                        )
                        source_stamp = _epoch(source_value)
                        if source_stamp is not None:
                            previous_source = minute_row.get("latest_source_timestamp")
                            minute_row["latest_source_timestamp"] = (
                                source_stamp if previous_source is None
                                else max(int(previous_source), int(source_stamp))
                            )
                            minute_row["timestamp_source"] = (
                                "EXCHANGE_LAST_TRADE_TIME"
                                if payload.get("type") == "sf"
                                else "EXCHANGE_FEED_TIME"
                            )
                            source_minute_start = int(source_stamp // 60) * 60
                            source_observations = _CALLBACK_SOURCE_MINUTE_OBSERVATIONS.setdefault(symbol, {})
                            source_minute_row = source_observations.setdefault(source_minute_start, {
                                "callback_count": 0, "symbol_update_count": 0,
                                "latest_source_timestamp": None, "timestamp_source": None,
                            })
                            source_minute_row["callback_count"] += 1
                            source_minute_row["symbol_update_count"] += 1
                            source_minute_row["latest_source_timestamp"] = (
                                source_stamp
                                if source_minute_row.get("latest_source_timestamp") is None
                                else max(int(source_minute_row["latest_source_timestamp"]), int(source_stamp))
                            )
                            source_minute_row["timestamp_source"] = minute_row["timestamp_source"]
                            for old_source_minute in sorted(source_observations)[:-180]:
                                source_observations.pop(old_source_minute, None)
                            if payload.get("type") == "sf":
                                minute_row["latest_trade_timestamp"] = (
                                    source_stamp
                                    if minute_row.get("latest_trade_timestamp") is None
                                    else max(
                                        int(minute_row["latest_trade_timestamp"]),
                                        int(source_stamp),
                                    )
                                )
                    for old_minute in sorted(observations)[:-180]:
                        observations.pop(old_minute, None)
            finally:
                _CALLBACK_DIAGNOSTICS_LOCK.release()
    except queue.Full:
        if isinstance(message, dict) and message.get("type") == "dp":
            _DEPTH_QUEUE_OVERFLOW_EVENT.set()
        else:
            _QUEUE_OVERFLOW_EVENT.set()
        # Queue loss affects local data integrity, never socket transport state.
    except Exception:
        if _CALLBACK_DIAGNOSTICS_LOCK.acquire(blocking=False):
            try:
                _CALLBACK_DIAGNOSTICS["callback_errors"] += 1
            finally:
                _CALLBACK_DIAGNOSTICS_LOCK.release()
def _on_error(message):
    """Record an SDK error without inventing a transport disconnect.

    FYERS can report an error while its websocket is still open (for example,
    a subscription/request-level error). Only on_close or termination of the
    connect worker changes transport connectivity and latches a reconnect gap.
    This callback deliberately preserves quotes, feed generation and the
    scanner's existing transport state; fatal failures are handled by the
    subsequent close/worker-exit path.
    """
    if _stopping.is_set():
        return
    error_type = type(message).__name__
    _logger.warning("FYERS Data Socket reported an error (%s).", error_type)
    with _LOCK:
        if _stopping.is_set():
            return
        _socket_diagnostics["last_sdk_error_at"] = time.time()
        _socket_diagnostics["last_sdk_error_type"] = error_type
        _socket_diagnostics["sdk_error_count"] = int(
            _socket_diagnostics.get("sdk_error_count") or 0
        ) + 1
        # Keep last_error diagnostic-only. Do not set connected=False, clear
        # market data, advance the feed generation, or latch a reconnect gap.
        _state["last_error"] = "FYERS_SDK_ERROR_" + error_type


def _on_close(message):
    with _LOCK:
        if _stopping.is_set():
            _state.update(status="STOPPED", connected=False, recovery_required=False)
        else:
            if _state.get("connected") and not _socket_diagnostics.get("last_disconnect_at"):
                _socket_diagnostics["reconnect_count"] += 1
            _socket_diagnostics["last_disconnect_at"] = time.time()
            _socket_diagnostics["last_feed_gap_at"] = _socket_diagnostics["last_disconnect_at"]
            _state["feed_generation"] = int(_state.get("feed_generation") or 0) + 1
            _quotes.clear()
            _depth_quotes.clear()
            _last_day_volume.clear()
            _last_volume_date.clear()
            _last_volume_timestamp.clear()
            _last_trade_timestamp.clear()
            _last_observation_timestamp.clear()
            _state.update(status="DISCONNECTED", connected=False, reconnect_gap_detected=True,
                          recovery_required=True, symbols_seen=0)
    _logger.warning("FYERS Data Socket closed.")


def _reset_active_candle_state_for_startup():
    """Fence event processing and candle construction before clearing a generation."""
    with _generation_process_lock:
        with _SOCKET_CANDLE_OWNERSHIP_LOCK:
            with _CANDLE_BUILD_LOCK:
                return _reset_active_candle_state_locked()


def _reset_active_candle_state_locked():
    global _ROLLING_FEED_GENERATION
    """Start a fresh in-memory candle generation without reading or writing candle files.

    Provider history bootstrap is also cleared so the scanner must request a
    fresh read-only FYERS session prefix for the current run.
    """
    with _LOCK:
        _candles.clear()
        _history_candles.clear()
        _last_finalized_minute_boundary.clear()
        _last_day_volume.clear()
        _last_volume_date.clear()
        _last_volume_timestamp.clear()
        _last_trade_timestamp.clear()
        _last_observation_timestamp.clear()
        _quotes.clear()
        _depth_quotes.clear()
        _candle_trace.update(
            messages_by_type={}, accepted_ticks=0, rejected_ticks=0,
            rejections_by_reason={}, bars_created=0, last_event_at=None,
            symbols={},
        )
        _CANDLE_BUILD_STATE.update(
            active_symbol=None, last_symbol=None, stage="WAITING_FOR_1M_SOURCE",
            started_at=None, completed_at=None,
            initial_pass_complete=False, initial_pass_symbols_checked=0,
            initial_15m_construction_complete=False, initial_15m_construction_completed_at=None,
            initial_15m_symbols_missing=[],
            timeframe_symbols_checked={"1m": 0, "5m": 0, "15m": 0},
            timeframe_failures={"1m": 0, "5m": 0, "15m": 0},
            last_pass_failed_symbols={"1m": [], "5m": [], "15m": []},
            phase_timings={key: {"started_at": None, "completed_at": None, "duration_ms": None} for key in ("1m", "5m", "15m", "validation")},
            between_passes_ms={"1m_to_5m": None, "5m_to_15m": None, "15m_to_validation": None},
            initial_pass_started_at=None, initial_pass_completed_at=None,
            feed_generation_started_at=time.time(),
            builder_wakeups=0, cycles_started=0, cycles_completed=0,
            last_builder_wakeup_at=None,
            cycle_timing={"started_at": None, "completed_at": None, "duration_ms": None},
            last_cycle_timing={"started_at": None, "completed_at": None, "duration_ms": None},
            last_phase_timings={key: {"started_at": None, "completed_at": None, "duration_ms": None} for key in ("1m", "5m", "15m", "validation")},
        )
        # Only a fresh feed generation with a cleared candle cache may clear
        # a previous reconnect gap. SDK auto-reconnect never calls this path.
        _state.update(reconnect_gap_detected=False, recovery_required=True,
                      local_queue_data_gap=False,
                      status="BOOTSTRAPPING", last_error=None,
                      feed_generation=int(_state.get("feed_generation") or 0) + 1)
        _ROLLING_FEED_GENERATION += 1
    # A new feed generation starts with empty queues/caches, so old queue-loss
    # latches can be cleared. The socket transport itself is never restarted
    # merely because a local queue overflow occurred.
    with _QUEUE_DIAGNOSTICS_LOCK:
        _queue_diagnostics.update(overflow_latched=False, overflow_count=0)
        _DEPTH_QUEUE_DIAGNOSTICS.update(overflow_latched=False, overflow_count=0)
        _QUEUE_OVERFLOW_EVENT.clear()
        _DEPTH_QUEUE_OVERFLOW_EVENT.clear()


def _begin_reconnect_generation_if_needed() -> bool:
    """Discard pre-outage live candles before accepting a reconnected feed.

    SDK auto-reconnect reuses the same socket object and does not pass through
    the normal startup reset. Without this reset, reconnect_gap_detected stays
    latched forever and old pre-outage candles remain in the active cache.
    A new generation starts empty; strategy readiness must rebuild from fresh
    socket ticks and the existing validated history-prefix path.
    """
    with _LOCK:
        reconnect_gap = bool(_state.get("reconnect_gap_detected"))
    if not reconnect_gap:
        return False
    # Messages queued before the outage belong to the old feed generation.
    _clear_message_queue()
    _reset_active_candle_state_for_startup()
    return True


def _acquire_socket_process_lock() -> bool:
    """Acquire the checkout-scoped OS lock before creating the FYERS socket."""
    global _SOCKET_PROCESS_LOCK_HANDLE
    if _SOCKET_PROCESS_LOCK_HANDLE is not None:
        return True
    # One machine/user-wide lock: a second checkout or app process is also refused.
    lock_path = os.path.join(tempfile.gettempdir(), "tradingpartner_fyers_socket.lock")
    handle = open(lock_path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (OSError, ImportError):
        handle.close()
        return False
    _SOCKET_PROCESS_LOCK_HANDLE = handle
    return True


def _release_socket_process_lock() -> None:
    """Release process ownership only after the SDK connect worker exits."""
    global _SOCKET_PROCESS_LOCK_HANDLE
    handle = _SOCKET_PROCESS_LOCK_HANDLE
    if handle is None:
        return
    _SOCKET_PROCESS_LOCK_HANDLE = None
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except (OSError, ImportError):
        _logger.warning("FYERS socket process lock release reported an OS error.")
    finally:
        handle.close()


def _start_fyers_data_socket():
    """Start one SDK-managed socket thread after OAuth has supplied a token."""
    global _socket, _thread
    with _LOCK:
        if _thread and _thread.is_alive():
            return snapshot()
    from services.fyers_connection import get_fyers_socket_access_token
    token = get_fyers_socket_access_token()
    if not token:
        with _LOCK:
            _state.update(status="WAITING_FOR_FYERS_AUTH", connected=False)
        return snapshot()
    if not _acquire_socket_process_lock():
        with _LOCK:
            _state.update(
                status="SOCKET_OWNER_LOCKED", connected=False,
                last_error="ANOTHER_PROCESS_OWNS_FYERS_SOCKET",
            )
        _logger.error("FYERS socket start refused: another process owns this checkout socket lock.")
        return snapshot()
    # Every app/socket start begins a new live-candle generation. Disk rows
    # remain untouched, but only newly observed socket ticks can build local bars.
    _reset_active_candle_state_for_startup()
    # Start queue/finalizer workers for every socket generation, including
    # in-process restarts after a previous bounded shutdown.
    _stopping.clear()
    _recovery_cancel.clear()
    _clear_message_queue()
    with _LOCK:
        with _QUEUE_DIAGNOSTICS_LOCK:
            _queue_diagnostics.update(
                enqueued=0, processed=0, overflow_count=0,
                dropped_after_overflow=0, worker_errors=0,
                last_queue_age_ms=None, max_queue_age_ms=0.0,
                overflow_latched=False,
            )
            _DEPTH_QUEUE_DIAGNOSTICS.update(
                enqueued=0, processed=0, overflow_count=0, overflow_latched=False,
                worker_errors=0, pending=0, max_pending=0,
                last_queue_age_ms=None, max_queue_age_ms=0.0,
            )
            _QUEUE_OVERFLOW_EVENT.clear()
            _DEPTH_QUEUE_OVERFLOW_EVENT.clear()
        for shard in _queue_shard_diagnostics.values():
            shard.update(
                enqueued=0, processed=0, worker_errors=0, overflow_count=0,
                pending=0, max_pending=0, last_processed_at=None,
                last_queue_age_ms=None, max_queue_age_ms=0.0,
            )
    _ensure_pipeline_workers()

    try:
        from fyers_apiv3.FyersWebsocket import data_ws

        def on_connect():
            if _stopping.is_set():
                threading.Thread(
                    target=socket.close_connection,
                    name="TradingPartnerFyersLateSocketCloser",
                    daemon=True,
                ).start()
                return
            # Keep the SDK callback short. Reset, subscribe and reconcile in a
            # separate worker so none of those operations hold up socket reads.
            socket.keep_running()
            _schedule_post_connect_setup(socket)

        socket = data_ws.FyersDataSocket(
            access_token=token, log_path="", litemode=False,
            write_to_file=False, reconnect=True, reconnect_retry=10,
            on_connect=on_connect, on_close=_on_close,
            on_error=_on_error, on_message=_on_message,
        )
        def run():
            try:
                try:
                    socket.connect()
                except Exception as exc:
                    if not _stopping.is_set():
                        with _LOCK:
                            _state.update(status="ERROR", connected=False,
                                          recovery_required=True, reconnect_gap_detected=True,
                                          last_error=type(exc).__name__)
                        _logger.error("FYERS Data Socket connection failed (%s).", type(exc).__name__)
                else:
                    # Some SDK/network failure paths can return without delivering
                    # on_close. Never leave a dead connect worker advertised as live.
                    if not _stopping.is_set():
                        with _LOCK:
                            if _socket is socket and _state.get("connected"):
                                _state.update(status="DISCONNECTED", connected=False,
                                              recovery_required=True, reconnect_gap_detected=True,
                                              last_error="FYERS_SOCKET_WORKER_EXITED")
            finally:
                _release_socket_process_lock()
        worker = threading.Thread(target=run, name="TradingPartnerFyersDataSocket", daemon=True)
        _recovery_cancel.clear()
        _stopping.clear()
        with _LOCK:
            _socket = socket
            _thread = worker
            _state.update(status="CONNECTING", connected=False, started_at=datetime.now(timezone.utc).isoformat())
        worker.start()
    except Exception as exc:
        _release_socket_process_lock()
        with _LOCK:
            _state.update(status="ERROR", connected=False, last_error=type(exc).__name__)
        _logger.error("FYERS Data Socket initialization failed (%s).", type(exc).__name__)
    return snapshot()


def _stop_fyers_data_socket():
    """Stop the read-only socket without waiting on SDK, callback, or worker threads.

    FYERS' SDK close_connection() and its connect worker can block indefinitely
    on Windows. Shutdown therefore only signals cancellation, detaches daemon
    threads, and dispatches SDK close on a daemon helper. No thread join or
    unbounded lock acquisition is allowed on the application shutdown path.
    """
    global _socket, _thread
    _stopping.set()
    _recovery_cancel.set()
    _pipeline_stop.set()
    _clear_message_queue()

    # Do not let a callback holding the data lock stall FastAPI shutdown.
    acquired = _LOCK.acquire(timeout=0.05)
    try:
        socket, worker = _socket, _thread
        _socket = None
        _thread = None
        if acquired:
            _quotes.clear()
            # Keep the process-local candle cache across an in-process reconnect.
            _last_day_volume.clear()
            _last_volume_date.clear()
            _last_volume_timestamp.clear()
            _last_trade_timestamp.clear()
            _last_observation_timestamp.clear()
            _state.update(status="STOPPED", connected=False, symbols_seen=0,
                          recovery_required=False)
        else:
            # Best-effort scalar status only; leave shared collections for the
            # callback holding the lock rather than mutating them concurrently.
            _state["status"] = "STOPPED"
            _state["connected"] = False
            _state["recovery_required"] = False
    finally:
        if acquired:
            _LOCK.release()

    if socket is not None:
        def request_socket_close():
            try:
                socket.close_connection()
            except Exception:
                _logger.warning("FYERS Data Socket close request failed.")
        threading.Thread(
            target=request_socket_close,
            name="TradingPartnerFyersSocketCloser",
            daemon=True,
        ).start()

    if worker and worker.is_alive():
        worker.join(timeout=0.25)
    active = [
        thread.name for thread in threading.enumerate()
        if thread.is_alive()
        and thread.name.startswith("TradingPartnerFyers")
    ]
    if worker and worker.is_alive():
        _logger.info("FYERS Data Socket worker remains active after bounded shutdown.")
    return {
        "status": "STOPPING" if active else "STOPPED",
        "worker_detached": bool(worker and worker.is_alive()),
        "pipeline_workers_alive": active,
    }



def start_fyers_data_socket():
    """Atomically start at most one FYERS socket across concurrent callers."""
    with _lifecycle_lock:
        return _start_fyers_data_socket()


def stop_fyers_data_socket():
    """Serialize shutdown against startup without holding the quote-data lock."""
    with _lifecycle_lock:
        return _stop_fyers_data_socket()
