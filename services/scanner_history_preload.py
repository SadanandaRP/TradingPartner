"""Startup-owned FYERS history preload for scanner cache reads.

All provider history requests are dispatched by this worker, never by the scanner.
Validated historical windows are persisted by services.fyers_history to SQLite.
Current-session candles remain exclusively owned by the WebSocket candle pipeline.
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
_state = {
    "status": "NOT_STARTED",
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
    return result


def _error_text(exc):
    return f"{type(exc).__name__}: {str(exc)[:240]}"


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


def _cache_equity_intraday_windows(symbol, days, end_date, rows):
    from services.fyers_history import persist_history_cache

    remaining_calendar_days = days * 2
    window_end = end_date
    while remaining_calendar_days > 0:
        window_days = min(8, (remaining_calendar_days + 1) // 2)
        window_start = window_end - timedelta(days=window_days * 2)
        window_rows = [
            row for row in rows
            if window_start <= datetime.fromtimestamp(int(row["timestamp"]), IST).date() <= window_end
        ]
        persist_history_cache(symbol, "5", window_days, window_end, window_rows)
        window_end = window_start - timedelta(days=1)
        remaining_calendar_days -= window_days * 2


def _fetch_full_intraday(symbol: str, days: int, end_date):
    from services.fyers_history import fetch_history, persist_history_cache

    if days >= 16 and symbol not in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}:
        remaining_calendar_days = days * 2
        window_end = end_date
        all_rows = []
        while remaining_calendar_days > 0:
            if _stop.is_set():
                raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
            window_days = min(8, (remaining_calendar_days + 1) // 2)
            rows = fetch_history(
                symbol, "5", window_days, end_date=window_end,
                use_cache=False, budget_wait_seconds=65.0,
            )
            persist_history_cache(symbol, "5", window_days, window_end, rows)
            all_rows.extend(rows)
            window_start = window_end - timedelta(days=window_days * 2)
            window_end = window_start - timedelta(days=1)
            remaining_calendar_days -= window_days * 2
        return all_rows

    rows = fetch_history(
        symbol, "5", days, end_date=end_date,
        use_cache=False, budget_wait_seconds=65.0,
    )
    persist_history_cache(symbol, "5", days, end_date, rows)
    return rows


def _preload_intraday(symbol: str, days: int, end_date):
    from services.fyers_history import (
        fetch_history, persist_history_cache, read_history_candles,
    )

    local_date = end_date + timedelta(days=1)
    start_date = end_date - timedelta(days=days * 2)
    cached = read_history_candles(symbol, "5", start_date, end_date)
    validation = _intraday_history_validation(symbol, cached, local_date)
    if validation["valid"]:
        if symbol in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}:
            persist_history_cache(symbol, "5", days, end_date, cached)
        else:
            _cache_equity_intraday_windows(symbol, days, end_date, cached)
        return {
            "source": "SQLITE_REUSED", "candles": len(cached),
            "sessions": validation["sessions"],
        }

    tail_error = None
    # A warm database that is missing only the latest session is repaired with
    # one short tail request. A cold or still-incomplete cache falls back to the
    # full historical windows, never to scanner-time REST.
    if cached:
        try:
            tail = fetch_history(
                symbol, "5", 5, end_date=end_date,
                use_cache=False, budget_wait_seconds=65.0,
            )
            persist_history_cache(symbol, "5", 5, end_date, tail)
            cached = read_history_candles(symbol, "5", start_date, end_date)
            validation = _intraday_history_validation(symbol, cached, local_date)
            if validation["valid"]:
                if symbol in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}:
                    persist_history_cache(symbol, "5", days, end_date, cached)
                else:
                    _cache_equity_intraday_windows(symbol, days, end_date, cached)
                return {
                    "source": "SQLITE_INCREMENTAL_TAIL_REFRESH",
                    "candles": len(cached), "sessions": validation["sessions"],
                }
        except Exception as exc:
            tail_error = _error_text(exc)

    try:
        _fetch_full_intraday(symbol, days, end_date)
    except Exception as exc:
        detail = _error_text(exc)
        if tail_error:
            detail = "INCREMENTAL_TAIL_REFRESH_FAILED: " + tail_error + "; FULL_HISTORY_PRELOAD_FAILED: " + detail
        raise RuntimeError(detail) from exc
    cached = read_history_candles(symbol, "5", start_date, end_date)
    validation = _intraday_history_validation(symbol, cached, local_date)
    if not validation["valid"]:
        detail = {
            "symbol": symbol,
            "observed_sessions": validation.get("observed_session_count"),
            "missing_sessions": validation.get("missing_expected_sessions"),
            "rejected_sessions": validation.get("rejected_session_reasons", {}).get(symbol),
            "timestamp_errors": validation.get("timestamp_errors", {}).get(symbol),
        }
        if tail_error:
            detail["incremental_tail_refresh_error"] = tail_error
        raise ValueError("INSUFFICIENT_20_SESSION_5M_HISTORY: " + str(detail)[:420])
    if symbol in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}:
        persist_history_cache(symbol, "5", days, end_date, cached)
    else:
        _cache_equity_intraday_windows(symbol, days, end_date, cached)
    return {
        "source": "FYERS_FULL_HISTORY_PRELOAD",
        "candles": len(cached), "sessions": validation["sessions"],
    }


def _preload_daily(symbol: str, local_date):
    from services.fyers_history import (
        fetch_history, history_candle_saved_at, persist_history_cache, read_history_candles,
    )

    expected_sessions = _expected_sessions(local_date)
    expected_previous = expected_sessions[-1]
    start_date = local_date - timedelta(days=70)
    cached = read_history_candles(symbol, "D", start_date, local_date)
    ready, completed, sessions = _daily_history_is_ready(
        cached, local_date, expected_previous,
    )
    source = "SQLITE_REUSED" if ready else None
    tail_error = None
    previous_session_saved_at = history_candle_saved_at(
        symbol, "D", date.fromisoformat(expected_previous),
    ) if ready else None
    previous_session_close_epoch = datetime.fromisoformat(
        expected_previous + "T16:00:00+05:30"
    ).timestamp()
    refresh_daily_tail = (
        not ready or previous_session_saved_at is None
        or previous_session_saved_at < previous_session_close_epoch
    )

    # A daily candle fetched during the previous session may have been partial.
    # Reuse it only when the database confirms it was persisted after session close.
    if cached and refresh_daily_tail:
        try:
            tail = fetch_history(
                symbol, "D", 5, end_date=local_date,
                use_cache=False, budget_wait_seconds=65.0,
            )
            persist_history_cache(symbol, "D", 5, local_date, tail)
            cached = read_history_candles(symbol, "D", start_date, local_date)
            ready, completed, sessions = _daily_history_is_ready(
                cached, local_date, expected_previous,
            )
            if ready:
                source = "FYERS_INCREMENTAL_TAIL_REFRESH"
        except Exception as exc:
            tail_error = _error_text(exc)
            ready = False

    if not ready:
        try:
            full = fetch_history(
                symbol, "D", 35, end_date=local_date,
                use_cache=False, budget_wait_seconds=65.0,
            )
            persist_history_cache(symbol, "D", 35, local_date, full)
            cached = read_history_candles(symbol, "D", start_date, local_date)
            ready, completed, sessions = _daily_history_is_ready(
                cached, local_date, expected_previous,
            )
            source = "FYERS_FULL_DAILY_PRELOAD"
        except Exception as exc:
            detail = _error_text(exc)
            if tail_error:
                detail = "DAILY_TAIL_REFRESH_FAILED: " + tail_error + "; FULL_DAILY_PRELOAD_FAILED: " + detail
            raise RuntimeError(detail) from exc

    if not ready:
        detail = (
            f"completed_sessions={len(sessions)} latest={sessions[-1] if sessions else None} "
            f"expected_previous_session={expected_previous}"
        )
        if tail_error:
            detail += " tail_refresh_error=" + tail_error
        raise ValueError("INSUFFICIENT_OR_STALE_DAILY_HISTORY: " + detail)
    persist_history_cache(symbol, "D", 35, local_date, cached)
    return {
        "source": source or "FYERS_FULL_DAILY_PRELOAD",
        "candles": len(completed), "latest_session": sessions[-1],
    }


def _preload_symbol(symbol: str, *, equity: bool, local_date):
    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
    daily_error = None
    intraday_error = None
    _symbol_update(symbol, daily_status="RUNNING", intraday_status="RUNNING")
    try:
        daily_summary = _preload_daily(symbol, local_date)
        _symbol_update(
            symbol, daily_status="READY",
            daily_candles=daily_summary["candles"],
            daily_latest_session=daily_summary["latest_session"],
            daily_source=daily_summary["source"], daily_error=None,
        )
    except Exception as exc:
        daily_error = _error_text(exc)
        _symbol_update(symbol, daily_status="FAILED", daily_error=daily_error)

    try:
        if _stop.is_set():
            raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
        intraday_summary = _preload_intraday(
            symbol, 23 if equity else 20, local_date - timedelta(days=1),
        )
        _symbol_update(
            symbol, intraday_status="READY",
            intraday_candles=intraday_summary["candles"],
            intraday_sessions=len(intraday_summary["sessions"]),
            intraday_source=intraday_summary["source"],
            intraday_error=None,
        )
    except Exception as exc:
        intraday_error = _error_text(exc)
        _symbol_update(symbol, intraday_status="FAILED", intraday_error=intraday_error)

    errors = [f"{symbol} daily: {daily_error}" if daily_error else None,
              f"{symbol} 5m: {intraday_error}" if intraday_error else None]
    errors = [item for item in errors if item]
    if errors:
        with _lock:
            _state["errors"].extend(errors)
    ready = not errors
    _symbol_update(symbol, status="READY" if ready else "PARTIAL",
                   error="; ".join(errors) if errors else None)
    return symbol, ready, errors


def _run():
    if _stop.is_set():
        _set(status="STOPPED", completed_at=datetime.now(timezone.utc).isoformat())
        return
    from services.market_data import WATCHLIST
    from services.scanner import load_instrument_tick_sizes
    from services.fyers_history import prune_history_cache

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
    try:
        pruned = prune_history_cache(
            local_date - timedelta(days=2),
            candles_keep_from_date=local_date - timedelta(days=90),
        )
        _set(cache_entries_pruned=pruned["window_entries"] + pruned["candle_rows"],
             cache_prune_summary=pruned)
    except Exception as exc:
        with _lock:
            _state["errors"].append("HISTORY_CACHE_RETENTION_FAILED: " + _error_text(exc))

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
        _, ready, errors = _preload_symbol(symbol, equity=False, local_date=local_date)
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
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="tp-startup-history") as pool:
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


def start_history_preload_worker():
    global _thread
    with _lifecycle_lock:
        if _thread and _thread.is_alive():
            return snapshot()
        _stop.clear()
        _set(status="RUNNING", started_at=datetime.now(timezone.utc).isoformat(),
             completed_at=None, duration_seconds=None,
             instrument_master_status="WAITING", instrument_master_error=None,
             index_context_status="WAITING", index_context_errors=[], errors=[],
             symbols={}, expected_equities=0, completed_equities=0,
             ready_equities=0, failed_equities=0, cache_entries_pruned=0,
             cache_prune_summary={})
        _thread = threading.Thread(
            target=_run_guarded, name="TradingPartnerStartupHistoryPreload", daemon=True,
        )
        _thread.start()
        return snapshot()


def stop_history_preload_worker():
    _stop.set()
    with _lifecycle_lock:
        thread = _thread
    if thread and thread.is_alive():
        thread.join(timeout=2.0)
    return snapshot()
