"""Startup-owned FYERS history preload for scanner cache reads.

All provider history requests are dispatched by this worker, never by the scanner.
Validated historical windows are persisted by services.fyers_history to SQLite.
Current-session candles remain exclusively owned by the WebSocket candle pipeline.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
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


def _preload_intraday(symbol: str, days: int, end_date):
    from services.fyers_history import fetch_history

    # Match fetch_strategy_history's exact non-overlapping 8 + 8 + 7 day
    # windows for equities, so scanner cache-only reads address identical keys.
    if days >= 16 and symbol not in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}:
        remaining_calendar_days = days * 2
        window_end = end_date
        while remaining_calendar_days > 0:
            if _stop.is_set():
                raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
            window_days = min(8, (remaining_calendar_days + 1) // 2)
            rows = fetch_history(
                symbol, "5", window_days, end_date=window_end,
                use_cache=True, budget_wait_seconds=65.0,
            )
            from services.fyers_history import persist_history_cache
            persist_history_cache(symbol, "5", window_days, window_end, rows)
            window_start = window_end - timedelta(days=window_days * 2)
            window_end = window_start - timedelta(days=1)
            remaining_calendar_days -= window_days * 2
        return
    rows = fetch_history(
        symbol, "5", days, end_date=end_date,
        use_cache=True, budget_wait_seconds=65.0,
    )
    from services.fyers_history import persist_history_cache
    persist_history_cache(symbol, "5", days, end_date, rows)


def _preload_symbol(symbol: str, *, equity: bool, local_date):
    from services.fyers_history import fetch_history

    if _stop.is_set():
        raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
    daily_error = None
    intraday_error = None
    _symbol_update(symbol, daily_status="RUNNING", intraday_status="RUNNING")
    try:
        daily_rows = fetch_history(
            symbol, "D", 35, end_date=local_date,
            budget_wait_seconds=65.0, use_cache=True,
        )
        from services.fyers_history import persist_history_cache
        persist_history_cache(symbol, "D", 35, local_date, daily_rows)
        if len(daily_rows) < 21:
            raise ValueError(
                f"INSUFFICIENT_DAILY_HISTORY: received {len(daily_rows)} candles; at least 21 required"
            )
        _symbol_update(
            symbol, daily_status="READY", daily_candles=len(daily_rows),
            daily_latest_timestamp=daily_rows[-1].get("timestamp"),
            daily_error=None,
        )
    except Exception as exc:
        daily_error = _error_text(exc)
        _symbol_update(symbol, daily_status="FAILED", daily_error=daily_error)

    try:
        if _stop.is_set():
            raise RuntimeError("HISTORY_PRELOAD_STOPPED_DURING_SHUTDOWN")
        _preload_intraday(
            symbol, 23 if equity else 20, local_date - timedelta(days=1),
        )
        _symbol_update(symbol, intraday_status="READY", intraday_error=None)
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
        cache_entries_pruned=0,
        index_context_status="RUNNING", index_context_errors=[],
    )
    try:
        pruned = prune_history_cache(local_date - timedelta(days=2))
        _set(cache_entries_pruned=pruned)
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
             index_context_status="WAITING", index_context_errors=[], errors=[])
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
