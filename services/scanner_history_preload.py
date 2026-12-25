"""Startup-owned FYERS history preload for scanner cache reads.

All provider history requests are dispatched by this worker, never by the scanner.
Validated history is persisted to SQLite and published read-only to Candle Store.
Current-session historical candles remain marked as history; live socket-built
candles retain source precedence and are the only rows used for live readiness.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
import threading
import time

from core.time_utils import IST

_lock = threading.RLock()
_lifecycle_lock = threading.Lock()
_stop = threading.Event()
_thread = None
_started_once = False
_state = {
    "status": "NOT_STARTED",
    "worker_start_error": None,
    "started_at": None,
    "completed_at": None,
    "duration_seconds": None,
    "instrument_master_status": "WAITING",
    "instrument_master_error": None,
    "index_context_status": "WAITING",
    "index_context_errors": [],
    "expected_equities": 0,
    "completed_equities": 0,
    "ready_equities": 0,
    "failed_equities": 0,
    "cache_entries_pruned": 0,
    "cache_prune_summary": {},
    "symbols": {},
    "errors": [],
    "rest_owner": "STARTUP_HISTORY_PRELOAD_WORKER",
    "rest_concurrency_limit": 1,
    "inter_symbol_yield_seconds": 0.2,
    "active_symbol": None,
    "active_stage": None,
    "last_symbol": None,
    "last_symbol_started_at": None,
    "last_symbol_completed_at": None,
    "last_symbol_duration_seconds": None,
    "scanner_rest_calls": 0,
    "entry_authorized": False,
    "live_orders_enabled": False,
}


def _set(**values):
    with _lock:
        _state.update(values)


def _symbol_update(symbol, **values):
    with _lock:
        row = dict(_state["symbols"].get(symbol) or {"symbol": symbol})
        row.update(values)
        _state["symbols"][symbol] = row


def snapshot():
    with _lock:
        result = dict(_state)
        result["symbols"] = {key: dict(value) for key, value in _state["symbols"].items()}
        result["errors"] = list(_state["errors"])
        result["index_context_errors"] = list(_state["index_context_errors"])
        result["worker_alive"] = bool(_thread and _thread.is_alive())
    return result


def _error_text(exc):
    return f"{type(exc).__name__}: {str(exc)[:240]}"


def _raise_if_stopping():
    """Abort a preload before dispatch when application shutdown is requested."""
    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")


def _request_failure_diagnostics(error):
    """Classify the failed history request without exposing credentials."""
    detail = str(error or "")
    lowered = detail.lower()
    if "fyers_historical_response_failed" in lowered:
        stage = "PROVIDER_RESPONSE"
    elif "fyers_historical_request_failed" in lowered:
        stage = "PROVIDER_CALL"
    elif "authentication is unavailable" in lowered or "token_expired" in lowered:
        stage = "REST_AVAILABILITY_CHECK"
    elif "rate limit" in lowered or "429" in lowered or "-360" in lowered:
        stage = "RATE_LIMIT_WAIT_OR_PROVIDER"
    elif "history_sqlite_persist_failed" in lowered:
        stage = "SQLITE_PERSIST"
    else:
        stage = "REQUEST_OR_VALIDATION"

    def field(name):
        marker = name + "="
        start = lowered.find(marker)
        if start < 0:
            return None
        value = detail[start + len(marker):].strip()
        if name == "message":
            return value[:240].strip(" '")
        return value.split()[0].strip(" ,;")[:80] if value else None

    return {
        "failure_stage": stage,
        "error_type": type(error).__name__ if isinstance(error, BaseException) else "MarketDataUnavailable",
        "provider_status": field("status"),
        "provider_code": field("code"),
        "provider_message": field("message"),
    }


def _expected_sessions(local_date):
    from services.exchange_calendar import load_nse_holidays, previous_nse_session

    calendar = load_nse_holidays()
    holidays = calendar.get("holidays") or set()
    day = previous_nse_session(local_date, holidays)
    sessions = []
    for _ in range(20):
        sessions.append(day.isoformat())
        day = previous_nse_session(day, holidays)
    return list(reversed(sessions))


def _daily_history_is_ready(rows, local_date, expected_previous):
    completed = [row for row in rows if datetime.fromtimestamp(
        int(row["timestamp"]), IST
    ).date() < local_date]
    sessions = sorted({
        datetime.fromtimestamp(int(row["timestamp"]), IST).date().isoformat()
        for row in completed
    })
    return (
        len(sessions) >= 21
        and sessions[-1] == expected_previous
    ), completed, sessions


def _intraday_history_validation(symbol, rows, local_date):
    from services.scanner import validate_trailing_20_sessions

    expected = _expected_sessions(local_date)
    counts = {}
    timestamps = {}
    observed = set()
    for row in rows:
        stamp = int(row["timestamp"])
        day = datetime.fromtimestamp(stamp, IST).date().isoformat()
        if day >= local_date.isoformat():
            continue
        observed.add(day)
        counts[day] = counts.get(day, 0) + 1
        timestamps.setdefault(day, []).append(stamp)
    result = validate_trailing_20_sessions(
        sessions=sorted(observed),
        bars_by_symbol={symbol: counts},
        timestamps_by_symbol={symbol: timestamps},
        expected_sessions=expected,
    )
    return result


def _rolling_session_continuity(rows, minutes: int):
    """Require every regular-session interval; never infer or synthesize missing bars."""
    interval = int(minutes) * 60
    if interval not in (300, 900):
        raise ValueError("Historical continuity supports only 5m and 15m candles.")
    by_day = {}
    invalid = {}
    for row in rows or []:
        try:
            stamp = int(row["timestamp"])
            local = datetime.fromtimestamp(stamp, IST)
            if local.second or local.microsecond or stamp % interval:
                invalid[local.date().isoformat()] = "MISALIGNED_TIMESTAMP"
                continue
            by_day.setdefault(local.date().isoformat(), []).append(stamp)
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            invalid["UNKNOWN_DATE"] = "MALFORMED_TIMESTAMP"
    gap_count = 0
    gap_samples = []
    for day, stamps in sorted(by_day.items()):
        ordered = sorted(stamps)
        if len(ordered) != len(set(ordered)):
            invalid[day] = "DUPLICATE_TIMESTAMP"
            continue
        session_start = datetime.fromisoformat(day).replace(
            hour=9, minute=15, second=0, microsecond=0, tzinfo=IST,
        )
        session_end = datetime.fromisoformat(day).replace(
            hour=15, minute=30, second=0, microsecond=0, tzinfo=IST,
        )
        expected = list(range(
            int(session_start.timestamp()), int(session_end.timestamp()), interval,
        ))
        observed = set(ordered)
        missing_stamps = [stamp for stamp in expected if stamp not in observed]
        if not missing_stamps:
            continue
        gap_count += len(missing_stamps)
        # Group adjacent missing intervals so diagnostics show the actual gap,
        # including missing bars at the session open or close.
        runs = []
        for stamp in missing_stamps:
            if not runs or stamp != runs[-1][-1] + interval:
                runs.append([stamp])
            else:
                runs[-1].append(stamp)
        for run in runs:
            if len(gap_samples) >= 10:
                break
            first, last = run[0], run[-1]
            previous = max((stamp for stamp in ordered if stamp < first), default=None)
            following = min((stamp for stamp in ordered if stamp > last), default=None)
            gap_samples.append({
                "session": day,
                "previous_timestamp": previous,
                "next_timestamp": following,
                "first_missing_timestamp": first,
                "last_missing_timestamp": last,
                "missing_intervals": len(run),
                "gap_position": (
                    "SESSION_OPEN" if previous is None
                    else "SESSION_CLOSE" if following is None
                    else "INTRASESSION"
                ),
            })
    return {
        "valid": not invalid, "session_count": len(by_day),
        "invalid_sessions": invalid, "gap_intervals": gap_count,
        "gap_samples": gap_samples,
        "reason": None if not invalid else "HISTORICAL_TIMESTAMP_VALIDATION_FAILED",
    }


def _confirm_history_store_publication(symbol, minutes, rows, *, timeout_seconds=20.0):
    """Wait for writer acknowledgement and verify every submitted timestamp is readable."""
    from services.candle_store import publication_status, read_candles, health
    expected = {int(row["timestamp"]) for row in (rows or [])}
    if not expected:
        return {"status": "NO_ROWS", "committed_rows": 0, "missing_rows": 0}
    deadline = time.monotonic() + max(0.1, float(timeout_seconds))
    latest_receipt = {}
    while time.monotonic() < deadline:
        latest_receipt = publication_status(symbol, minutes)
        status = str(latest_receipt.get("status") or "").upper()
        if status in {"QUEUE_REJECTED", "STORE_NOT_RUNNING"}:
            return {"status": status, "committed_rows": 0,
                    "missing_rows": len(expected), "receipt": latest_receipt}
        if status == "STORED":
            processed = latest_receipt.get("processed") or {}
            rejected = int(processed.get("rejected_rows") or 0)
            visible = {int(row["timestamp"]) for row in
                       read_candles(symbol, minutes, completed_only=True)}
            missing = expected - visible
            if not missing and rejected == 0:
                return {"status": "COMMITTED", "committed_rows": len(expected),
                        "missing_rows": 0, "receipt": latest_receipt}
            if rejected:
                return {"status": "COMMIT_REJECTED_ROWS",
                        "committed_rows": len(expected) - len(missing),
                        "missing_rows": len(missing), "rejected_rows": rejected,
                        "receipt": latest_receipt}
        store = health()
        if store.get("worker_alive") is not True or store.get("status") not in {"RUNNING", "DEGRADED"}:
            return {"status": "STORE_WRITER_UNAVAILABLE", "committed_rows": 0,
                    "missing_rows": len(expected), "receipt": latest_receipt}
        time.sleep(0.05)
    return {"status": "COMMIT_ACK_TIMEOUT", "committed_rows": 0,
            "missing_rows": len(expected), "receipt": latest_receipt}


def _fetch_full_intraday(symbol: str, days: int, end_date):
    """Fetch the fresh 5m history window in one FYERS request.

    FYERS supports up to 100 calendar days per intraday-history request.
    The configured 23-day preload spans 46 calendar days, so splitting it
    into multiple 8-day requests only multiplies REST usage without adding
    coverage. Keep the requested window intact and persist it once.
    """
    from services.fyers_history import fetch_history, persist_history_cache

    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")

    rows = fetch_history(
        symbol, "5", days, end_date=end_date,
        use_cache=False, budget_wait_seconds=65.0,
        allow_socket_bootstrap=False, cancel_check=_raise_if_stopping,
    )
    try:
        persist_history_cache(symbol, "5", days, end_date, rows)
    except Exception as exc:
        raise RuntimeError(
            "HISTORY_SQLITE_PERSIST_FAILED: "
            f"{type(exc).__name__}: {str(exc)[:180]}"
        ) from exc
    return rows


def _preload_intraday(symbol: str, days: int, end_date, *, local_date=None):
    """Fetch 5m history through today; exclude today's partial session from prior-session readiness."""
    from services.fyers_history import read_history_candles
    from services.strategy_engine import aggregate_15m

    local_date = local_date or (end_date + timedelta(days=1))
    start_date = end_date - timedelta(days=days * 2)
    fetch_error = None
    fetch_started_at = datetime.now(timezone.utc).isoformat()
    fetch_started = time.monotonic()
    provider_rows = 0
    failure_details = {
        "failure_stage": None, "error_type": None,
        "provider_status": None, "provider_code": None,
        "provider_message": None,
    }
    try:
        fetched_rows = _fetch_full_intraday(symbol, days, end_date)
        provider_rows = len(fetched_rows)
    except Exception as exc:
        if _stop.is_set():
            raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN") from exc
        fetch_error = _error_text(exc)
        failure_details = _request_failure_diagnostics(exc)
    fetch_duration = round(time.monotonic() - fetch_started, 3)
    from services.fyers_history import history_diagnostics
    request_diagnostics = history_diagnostics(symbol, "5", days, end_date)
    read_started = time.monotonic()
    read_error = None
    try:
        rows = read_history_candles(symbol, "5", start_date, end_date)
    except Exception as exc:
        rows = []
        read_error = _error_text(exc)
    read_duration = round(time.monotonic() - read_started, 3)

    # Build the indicator seed from real regular-session candles independently
    # of the scanner's stricter 20-session completeness requirement.
    regular_rows = []
    for row in rows:
        local = datetime.fromtimestamp(int(row["timestamp"]), IST)
        clock = local.time().replace(tzinfo=None)
        if (
            local.date() < local_date
            and clock.second == 0 and clock.microsecond == 0
            and clock.minute % 5 == 0
            and (clock.hour, clock.minute) >= (9, 15)
            and (clock.hour, clock.minute) <= (15, 25)
        ):
            regular_rows.append(row)
    # Publish validated provider candles through the store's dedicated history
    # ingestion API. This is the only history write path; downstream workers
    # receive detached read-only store results. Current-session history retains
    # history provenance and can never satisfy socket-live readiness.
    store_rows = []
    now_epoch = time.time()
    for row in rows:
        try:
            stamp = int(row["timestamp"])
            local = datetime.fromtimestamp(stamp, IST)
            clock = local.time().replace(tzinfo=None)
            if (
                stamp % 300 == 0 and stamp + 300 <= now_epoch
                and local.weekday() < 5
                and (clock.hour, clock.minute) >= (9, 15)
                and (clock.hour, clock.minute) <= (15, 25)
            ):
                store_rows.append(dict(row))
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    store_fifteen = aggregate_15m(store_rows) if store_rows else []
    fifteen = [
        row for row in store_fifteen
        if datetime.fromtimestamp(int(row["timestamp"]), IST).date() < local_date
    ]
    from services.candle_store import publish_completed_from_history
    published_5m = publish_completed_from_history(symbol, 5, store_rows)
    published_15m = publish_completed_from_history(symbol, 15, store_fifteen) if store_fifteen else True
    publication_5m = (_confirm_history_store_publication(symbol, 5, store_rows)
                      if published_5m else {"status": "QUEUE_REJECTED",
                                             "committed_rows": 0, "missing_rows": len(store_rows)})
    publication_15m = (_confirm_history_store_publication(symbol, 15, store_fifteen)
                       if published_15m and store_fifteen else {
                           "status": "QUEUE_REJECTED" if not published_15m else "NO_ROWS",
                           "committed_rows": 0, "missing_rows": len(store_fifteen)})
    publication_ready = (
        publication_5m["status"] == "COMMITTED"
        and publication_15m["status"] in {"COMMITTED", "NO_ROWS"}
    )

    five_continuity = _rolling_session_continuity(regular_rows, 5)
    fifteen_continuity = _rolling_session_continuity(fifteen, 15)
    continuity_valid = five_continuity["valid"] and fifteen_continuity["valid"]
    gap_free = (
        continuity_valid
        and five_continuity["gap_intervals"] == 0
        and fifteen_continuity["gap_intervals"] == 0
    )
    continuity_error = None
    if not continuity_valid:
        continuity_error = (
            "HISTORICAL_TIMESTAMP_VALIDATION_FAILED: "
            f"5m_invalid={five_continuity['invalid_sessions']}; "
            f"15m_invalid={fifteen_continuity['invalid_sessions']}"
        )
    elif not gap_free:
        continuity_error = (
            "HISTORICAL_SESSION_GAPS_UNRESOLVED: "
            f"5m_missing={five_continuity['gap_intervals']}; "
            f"15m_missing={fifteen_continuity['gap_intervals']}"
        )

    # ADX14 needs 28 complete 15m candles. A seed also requires a fresh provider
    # fetch, successful SQLite readback, full regular-session continuity, and
    # committed Candle Store rows. Missing intervals are never synthesized.
    rolling_ready = (
        fetch_error is None and read_error is None and gap_free
        and publication_ready and len(regular_rows) >= 84 and len(fifteen) >= 28
    )
    rolling_reasons = []
    if fetch_error:
        rolling_reasons.append("FRESH_PROVIDER_FETCH_FAILED: " + fetch_error)
    if read_error:
        rolling_reasons.append("SQLITE_READBACK_FAILED: " + read_error)
    if continuity_error:
        rolling_reasons.append(continuity_error)
    if not publication_ready:
        rolling_reasons.append(
            "CANDLE_STORE_HISTORY_NOT_COMMITTED: "
            f"5m={publication_5m['status']} 15m={publication_15m['status']}"
        )
    if len(regular_rows) < 84 or len(fifteen) < 28:
        rolling_reasons.append(
            "INSUFFICIENT_ROLLING_SEED_HISTORY: "
            f"valid_5m={len(regular_rows)} required>=84; "
            f"complete_15m={len(fifteen)} required>=28"
        )
    rolling_error = "; ".join(rolling_reasons) if rolling_reasons else None

    scanner_validation_error = None
    try:
        validation = _intraday_history_validation(symbol, rows, local_date)
    except Exception as exc:
        validation = {"valid": False, "sessions": []}
        scanner_validation_error = (
            "INTRADAY_SCANNER_VALIDATION_ERROR: "
            f"{type(exc).__name__}: {str(exc)[:240]}"
        )
    scanner_error = scanner_validation_error
    if fetch_error and scanner_error is None:
        scanner_error = "INTRADAY_HISTORY_FRESH_FETCH_FAILED: " + fetch_error
    if read_error and scanner_error is None:
        scanner_error = "INTRADAY_HISTORY_SQLITE_READBACK_FAILED: " + read_error
    if not validation["valid"] and scanner_error is None:
        detail = {
            "symbol": symbol,
            "observed_sessions": validation.get("observed_session_count"),
            "missing_sessions": validation.get("missing_expected_sessions"),
            "rejected_sessions": validation.get("rejected_session_reasons", {}).get(symbol),
            "timestamp_errors": validation.get("timestamp_errors", {}).get(symbol),
        }
        scanner_error = "INSUFFICIENT_20_SESSION_5M_HISTORY: " + str(detail)[:420]
    if not gap_free and scanner_error is None:
        scanner_error = continuity_error or "HISTORICAL_SESSION_GAPS_UNRESOLVED"
    return {
        "source": "FYERS_FULL_HISTORY_PRELOAD",
        "request_status": "SUCCESS" if fetch_error is None else "FAILED",
        "request_error": fetch_error,
        "request_started_at": fetch_started_at,
        "request_failure_stage": failure_details["failure_stage"],
        "request_error_type": failure_details["error_type"],
        "provider_status": failure_details["provider_status"] or ("ok" if fetch_error is None else None),
        "provider_code": failure_details["provider_code"],
        "provider_message": failure_details["provider_message"],
        "request_source": request_diagnostics.get("source"),
        "provider_rows": request_diagnostics.get("provider_rows", provider_rows),
        "provider_unique_candles": request_diagnostics.get("unique_candles", provider_rows or None),
        "duplicate_rows_collapsed": request_diagnostics.get("duplicate_rows_collapsed"),
        "fetch_duration_seconds": fetch_duration,
        "persistence_status": "COMPLETED" if fetch_error is None else "FAILED",
        "readback_status": "FAILED" if read_error else "COMPLETED",
        "readback_error": read_error,
        "readback_rows": len(rows),
        "readback_duration_seconds": read_duration,
        "valid_regular_5m_rows": len(regular_rows),
        "derived_complete_15m_rows": len(fifteen),
        "candles": len(rows),
        "sessions": validation.get("sessions") or [],
        "scanner_intraday_ready": bool(validation["valid"] and fetch_error is None and read_error is None and gap_free),
        "scanner_intraday_error": scanner_error,
        "rolling_seed_status": "READY" if rolling_ready else "INSUFFICIENT",
        "rolling_seed_error": rolling_error,
        "rolling_seed_5m_count": len(regular_rows),
        "rolling_seed_15m_count": len(fifteen),
        "history_continuity_status": (
            "INVALID" if not continuity_valid
            else "UNRESOLVED_GAPS" if not gap_free
            else "VALID"
        ),
        "history_continuity_error": continuity_error,
        "history_continuity_5m_sessions": five_continuity["session_count"],
        "history_continuity_15m_sessions": fifteen_continuity["session_count"],
        "history_continuity_invalid_5m_sessions": five_continuity["invalid_sessions"],
        "history_continuity_invalid_15m_sessions": fifteen_continuity["invalid_sessions"],
        "history_continuity_5m_gap_intervals": five_continuity["gap_intervals"],
        "history_continuity_15m_gap_intervals": fifteen_continuity["gap_intervals"],
        "history_continuity_5m_gap_samples": five_continuity["gap_samples"],
        "history_continuity_15m_gap_samples": fifteen_continuity["gap_samples"],
        "store_5m_publication_status": publication_5m["status"],
        "store_15m_publication_status": publication_15m["status"],
        "store_5m_committed_rows": publication_5m["committed_rows"],
        "store_15m_committed_rows": publication_15m["committed_rows"],
        "store_commit_status": "COMMITTED" if publication_ready else "NOT_COMMITTED",
    }


def _preload_daily(symbol: str, local_date):
    """Always fetch fresh daily history; do not reuse SQLite or disk cache."""
    from services.fyers_history import (
        fetch_history, persist_history_cache, read_history_candles,
    )

    expected_sessions = _expected_sessions(local_date)
    expected_previous = expected_sessions[-1]
    start_date = local_date - timedelta(days=70)
    fetched = fetch_history(
        symbol, "D", 35, end_date=local_date,
        use_cache=False, budget_wait_seconds=65.0,
        cancel_check=_raise_if_stopping,
    )
    persist_history_cache(symbol, "D", 35, local_date, fetched)
    rows = read_history_candles(symbol, "D", start_date, local_date)
    ready, completed, sessions = _daily_history_is_ready(
        rows, local_date, expected_previous,
    )
    if not ready:
        detail = (
            f"completed_sessions={len(sessions)} latest={sessions[-1] if sessions else None} "
            f"expected_previous_session={expected_previous}"
        )
        raise ValueError("INSUFFICIENT_OR_STALE_DAILY_HISTORY: " + detail)
    return {
        "source": "FYERS_FULL_DAILY_PRELOAD",
        "candles": len(completed), "latest_session": sessions[-1],
    }


def _preload_symbol(symbol: str, *, equity: bool, local_date):
    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
    symbol_started = time.monotonic()
    _set(active_symbol=symbol, active_stage="INTRADAY_HISTORY",
         last_symbol_started_at=datetime.now(timezone.utc).isoformat())
    daily_error = None
    intraday_error = None
    _symbol_update(
        symbol, daily_status="WAITING", intraday_status="RUNNING",
        rolling_seed_status="WAITING", rolling_seed_error=None,
        rolling_seed_5m_count=0, rolling_seed_15m_count=0,
    )

    # Rolling indicators depend on 5m history, not daily scanner history.
    # Complete and publish this result first so daily-history latency/failure
    # cannot delay indicator seeding.
    try:
        intraday_summary = _preload_intraday(
            symbol, 23 if equity else 20, local_date, local_date=local_date,
        )
        intraday_error = intraday_summary.get("scanner_intraday_error")
        _symbol_update(
            symbol,
            intraday_status="READY" if intraday_summary["scanner_intraday_ready"] else "FAILED",
            intraday_candles=intraday_summary["candles"],
            intraday_sessions=len(intraday_summary["sessions"]),
            intraday_source=intraday_summary["source"],
            intraday_error=intraday_error,
            rolling_seed_status=intraday_summary["rolling_seed_status"],
            rolling_seed_error=intraday_summary["rolling_seed_error"],
            rolling_seed_5m_count=intraday_summary["rolling_seed_5m_count"],
            rolling_seed_15m_count=intraday_summary["rolling_seed_15m_count"],
            intraday_request_status=intraday_summary["request_status"],
            intraday_request_error=intraday_summary["request_error"],
            intraday_request_started_at=intraday_summary["request_started_at"],
            intraday_request_failure_stage=intraday_summary["request_failure_stage"],
            intraday_request_error_type=intraday_summary["request_error_type"],
            intraday_provider_status=intraday_summary["provider_status"],
            intraday_provider_code=intraday_summary["provider_code"],
            intraday_provider_message=intraday_summary["provider_message"],
            intraday_request_source=intraday_summary["request_source"],
            intraday_provider_rows=intraday_summary["provider_rows"],
            intraday_provider_unique_candles=intraday_summary["provider_unique_candles"],
            intraday_duplicate_rows_collapsed=intraday_summary["duplicate_rows_collapsed"],
            intraday_fetch_duration_seconds=intraday_summary["fetch_duration_seconds"],
            intraday_persistence_status=intraday_summary["persistence_status"],
            intraday_readback_status=intraday_summary["readback_status"],
            intraday_readback_error=intraday_summary["readback_error"],
            intraday_readback_rows=intraday_summary["readback_rows"],
            intraday_readback_duration_seconds=intraday_summary["readback_duration_seconds"],
            intraday_valid_regular_5m_rows=intraday_summary["valid_regular_5m_rows"],
            intraday_derived_complete_15m_rows=intraday_summary["derived_complete_15m_rows"],
            intraday_history_continuity_status=intraday_summary["history_continuity_status"],
            intraday_history_continuity_error=intraday_summary["history_continuity_error"],
            intraday_history_continuity_5m_sessions=intraday_summary["history_continuity_5m_sessions"],
            intraday_history_continuity_15m_sessions=intraday_summary["history_continuity_15m_sessions"],
            intraday_history_continuity_invalid_5m_sessions=intraday_summary["history_continuity_invalid_5m_sessions"],
            intraday_history_continuity_invalid_15m_sessions=intraday_summary["history_continuity_invalid_15m_sessions"],
            intraday_history_continuity_5m_gap_intervals=intraday_summary["history_continuity_5m_gap_intervals"],
            intraday_history_continuity_15m_gap_intervals=intraday_summary["history_continuity_15m_gap_intervals"],
            intraday_history_continuity_5m_gap_samples=intraday_summary["history_continuity_5m_gap_samples"],
            intraday_history_continuity_15m_gap_samples=intraday_summary["history_continuity_15m_gap_samples"],
            intraday_store_5m_publication_status=intraday_summary["store_5m_publication_status"],
            intraday_store_15m_publication_status=intraday_summary["store_15m_publication_status"],
            intraday_store_5m_committed_rows=intraday_summary["store_5m_committed_rows"],
            intraday_store_15m_committed_rows=intraday_summary["store_15m_committed_rows"],
            intraday_store_commit_status=intraday_summary["store_commit_status"],
        )
    except Exception as exc:
        intraday_error = _error_text(exc)
        _symbol_update(
            symbol, intraday_status="FAILED", intraday_error=intraday_error,
            rolling_seed_status="FAILED", rolling_seed_error=intraday_error,
            intraday_request_status="FAILED", intraday_request_error=intraday_error,
            intraday_persistence_status="UNKNOWN",
            intraday_readback_status="NOT_REACHED",
            intraday_history_continuity_status="NOT_REACHED",
            intraday_store_5m_publication_status="NOT_REACHED",
            intraday_store_15m_publication_status="NOT_REACHED",
            intraday_store_commit_status="NOT_COMMITTED",
        )

    # Notify immediately after the intraday state is committed. This remains
    # best-effort and cannot block the preload or socket/candle pipeline.
    try:
        from services.rolling_indicators import notify_history_preload_complete
        notify_history_preload_complete(symbol)
    except Exception:
        pass

    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
    _set(active_symbol=symbol, active_stage="DAILY_HISTORY")
    try:
        daily_summary = _preload_daily(symbol, local_date)
        _symbol_update(
            symbol, daily_status="READY",
            daily_candles=daily_summary["candles"],
            daily_latest_session=daily_summary["latest_session"],
            daily_source=daily_summary["source"], daily_error=None,
        )
    except Exception as exc:
        if _stop.is_set():
            raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN") from exc
        daily_error = _error_text(exc)
        _symbol_update(symbol, daily_status="FAILED", daily_error=daily_error)

    errors = [f"{symbol} daily: {daily_error}" if daily_error else None,
              f"{symbol} 5m: {intraday_error}" if intraday_error else None]
    errors = [item for item in errors if item]
    if errors:
        with _lock:
            _state["errors"].extend(errors)
    ready = not errors
    _symbol_update(symbol, status="READY" if ready else "PARTIAL",
                   error="; ".join(errors) if errors else None)
    duration = round(time.monotonic() - symbol_started, 3)
    _set(active_symbol=None, active_stage="YIELDING", last_symbol=symbol,
         last_symbol_completed_at=datetime.now(timezone.utc).isoformat(),
         last_symbol_duration_seconds=duration)
    # Give socket, candle, and UI threads a scheduling window before the next
    # history symbol. This pause does not touch any socket or candle lock.
    if _stop.wait(0.2):
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
    return symbol, ready, errors

def _run():
    if _stop.is_set():
        _set(status="STOPPED", completed_at=datetime.now(timezone.utc).isoformat())
        return
    # The startup coordinator has already aligned this worker with the socket.
    # Do not add an opening-session delay here: REST remains on its isolated,
    # rate-limited worker and the live socket/candle path is not gated.
    from services.market_data import WATCHLIST
    from services.scanner import load_instrument_tick_sizes
    started = time.monotonic()
    local_date = datetime.now(IST).date()
    _set(
        status="RUNNING", started_at=datetime.now(timezone.utc).isoformat(),
        completed_at=None, duration_seconds=None,
        expected_equities=len(WATCHLIST), completed_equities=0,
        ready_equities=0, failed_equities=0, symbols={}, errors=[],
        cache_entries_pruned=0, cache_prune_summary={},
        index_context_status="RUNNING", index_context_errors=[],
    )
    # Previous-run market history is cleared before this worker starts.
    _set(cache_entries_pruned=0, cache_prune_summary={"status": "FRESH_PROCESS_CACHE"})

    try:
        master = load_instrument_tick_sizes()
        if master.get("valid") and master.get("tick_sizes"):
            _set(instrument_master_status="READY", instrument_master_error=None,
                 instrument_master=master)
        else:
            detail = str(master.get("detail") or master.get("reason") or "UNKNOWN_INSTRUMENT_MASTER_ERROR")
            _set(instrument_master_status="FAILED", instrument_master_error=detail,
                 instrument_master=master)
            with _lock:
                _state["errors"].append("Instrument master: " + detail)
    except Exception as exc:
        detail = _error_text(exc)
        _set(instrument_master_status="FAILED", instrument_master_error=detail)
        with _lock:
            _state["errors"].append("Instrument master: " + detail)

    # Load shared market context first so the scanner can start as soon as the
    # index context and instrument metadata are ready; equities continue warming.
    index_errors = []
    for symbol in ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"):
        _symbol_update(symbol, daily_status="WAITING", intraday_status="WAITING")
        _, ready, errors = _preload_symbol(symbol, equity=True, local_date=local_date)
        if not ready:
            index_errors.extend(errors)
    _set(
        index_context_status="READY" if not index_errors else "DEGRADED",
        index_context_errors=index_errors,
    )

    if _stop.is_set():
        _set(status="STOPPED", completed_at=datetime.now(timezone.utc).isoformat())
        return

    equities = list(WATCHLIST.values())
    for symbol in equities:
        _symbol_update(symbol, status="WAITING", daily_status="WAITING",
                       intraday_status="WAITING", error=None)
    completed = 0
    ready_count = 0
    # Keep only one history symbol in flight. FYERS REST calls still use the
    # shared rate scheduler; serial symbol work avoids a startup burst and
    # limits concurrent SQLite/CPU pressure while live feed workers run.
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="tp-startup-history") as pool:
        futures = {
            pool.submit(_preload_symbol, symbol, equity=True, local_date=local_date): symbol
            for symbol in equities
        }
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                _, ready, _ = future.result()
            except Exception as exc:
                ready = False
                detail = _error_text(exc)
                _symbol_update(symbol, status="FAILED", error=detail)
                with _lock:
                    _state["errors"].append(f"{symbol}: {detail}")
            completed += 1
            ready_count += int(ready)
            _set(completed_equities=completed, ready_equities=ready_count,
                 failed_equities=completed-ready_count)

    final = snapshot()
    failed = bool(final["errors"])
    _set(
        status="PARTIAL" if failed else "COMPLETE",
        completed_at=datetime.now(timezone.utc).isoformat(),
        duration_seconds=round(time.monotonic() - started, 3),
        failed_equities=final["expected_equities"] - ready_count,
    )


def _run_guarded():
    started = time.monotonic()
    try:
        _run()
    except Exception as exc:
        if _stop.is_set():
            _set(status="STOPPED", completed_at=datetime.now(timezone.utc).isoformat(),
                 duration_seconds=round(time.monotonic() - started, 3))
            return
        detail = "HISTORY_PRELOAD_WORKER_FAILED: " + _error_text(exc)
        current = snapshot()
        errors = list(current.get("errors") or [])
        errors.append(detail)
        current_updates = {
            "status": "FAILED", "completed_at": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": round(time.monotonic() - started, 3), "errors": errors,
        }
        if current.get("instrument_master_status") != "READY":
            current_updates.update(instrument_master_status="FAILED", instrument_master_error=detail)
        if current.get("index_context_status") in {"WAITING", "RUNNING"}:
            current_updates.update(index_context_status="DEGRADED",
                                   index_context_errors=list(current.get("index_context_errors") or []) + [detail])
        _set(**current_updates)


def defer_history_preload_until_auth():
    """Expose that startup history work is waiting for the FYERS OAuth session."""
    with _lifecycle_lock:
        if not _started_once:
            _set(status="WAITING_FOR_AUTH", started_at=None, completed_at=None,
                 duration_seconds=None, instrument_master_status="WAITING",
                 index_context_status="WAITING")
    return snapshot()


def start_history_preload_worker():
    """Start the process-wide preload once, and only after FYERS auth is ready."""
    global _thread, _started_once
    from services.fyers_connection import is_fyers_authenticated

    with _lifecycle_lock:
        if _started_once:
            current_status = str(_state.get("status") or "").upper()
            worker_alive = bool(_thread and _thread.is_alive())
            if worker_alive or current_status not in {"FAILED", "THREAD_LAUNCH_FAILED"}:
                return snapshot()
            # A fully failed worker may be retried on a later authenticated
            # startup request. COMPLETE/PARTIAL runs remain one-shot.
            _started_once = False
        if not is_fyers_authenticated():
            _set(status="WAITING_FOR_AUTH", instrument_master_status="WAITING",
                 index_context_status="WAITING")
            return snapshot()
        _stop.clear()
        _set(status="STARTING", worker_start_error=None,
             started_at=datetime.now(timezone.utc).isoformat(),
             completed_at=None, duration_seconds=None,
             instrument_master_status="WAITING", instrument_master_error=None,
             index_context_status="WAITING", index_context_errors=[], errors=[],
             symbols={}, expected_equities=0, completed_equities=0,
             ready_equities=0, failed_equities=0, cache_entries_pruned=0,
             cache_prune_summary={}, active_symbol=None, active_stage=None,
             last_symbol=None, last_symbol_started_at=None,
             last_symbol_completed_at=None, last_symbol_duration_seconds=None,
             rest_concurrency_limit=1, inter_symbol_yield_seconds=0.2)
        worker = threading.Thread(
            target=_run_guarded, name="TradingPartnerStartupHistoryPreload", daemon=True,
        )
        try:
            worker.start()
        except Exception as exc:
            # A failed Thread.start() must remain retryable in this process.
            _thread = None
            _started_once = False
            _set(status="THREAD_LAUNCH_FAILED",
                 worker_start_error=_error_text(exc),
                 completed_at=datetime.now(timezone.utc).isoformat())
            return snapshot()
        _thread = worker
        _started_once = True
        return snapshot()

def stop_history_preload_worker():
    _stop.set()
    with _lifecycle_lock:
        thread = _thread
    if thread and thread.is_alive():
        # A dispatched FYERS SDK call has a 25-second caller timeout. Give it
        # enough time to return, while cancellation checks abort REST quota waits.
        thread.join(timeout=28.0)
    result = snapshot()
    result["worker_alive"] = bool(thread and thread.is_alive())
    return result
