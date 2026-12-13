"""Explicit, disabled-by-default FYERS historical candle recovery.

No thread, timer, startup hook, or API route invokes this coordinator.
recover_symbols() runs only on an explicit call and only when the feature flag
is enabled. The separate legacy scanner-triggered 1m repair path is gated by
the same flag and remains inactive by default. Provider rows retain
FYERS_HISTORY provenance; no synthetic candles are created.
"""
from __future__ import annotations

import threading
from datetime import date, datetime
from zoneinfo import ZoneInfo

from core.config import settings
from services.market_data import WATCHLIST, MarketDataUnavailable, canonical_symbol

_IST = ZoneInfo("Asia/Kolkata")
_INDEX_SYMBOLS = ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX")
_ALLOWED_SYMBOLS = set(WATCHLIST.values()) | set(_INDEX_SYMBOLS)
_RUN_LOCK = threading.Lock()


def recovery_status() -> dict:
    """Return configuration only; this function never contacts FYERS."""
    enabled = bool(settings.fyers_candle_recovery_enabled)
    return {
        "enabled": enabled,
        "worker_started": False,
        "automatic_trigger": "DISABLED" if not enabled else "NOT_CONFIGURED",
        "status": "DISABLED" if not enabled else "READY_FOR_EXPLICIT_CALL",
    }


def recover_symbols(
    symbols,
    *,
    resolutions=("1", "5", "15"),
    session_date: date | None = None,
    days: int = 2,
    budget_wait_seconds: float = 1.5,
) -> dict:
    """Explicitly retrieve validated FYERS candles for the requested symbols.

    The caller must supply symbols; this function never silently fans out over
    the full universe. It has no background worker and returns immediately
    without any network activity while the feature flag is disabled.
    """
    if not settings.fyers_candle_recovery_enabled:
        return {
            "status": "DISABLED",
            "requested_symbols": 0,
            "completed_requests": 0,
            "failed_requests": 0,
            "provider_candles": 0,
            "newly_added_candles": 0,
            "results": [],
        }

    if isinstance(symbols, (str, bytes)):
        raise ValueError("symbols must be an explicit iterable of symbol strings")
    requested = list(dict.fromkeys(canonical_symbol(value) for value in symbols))
    if not requested:
        raise ValueError("At least one symbol must be supplied for recovery")
    unknown = sorted(set(requested) - _ALLOWED_SYMBOLS)
    if unknown:
        raise ValueError(f"Recovery contains symbols outside the configured universe: {unknown}")
    selected_resolutions = tuple(dict.fromkeys(str(value) for value in resolutions))
    if not selected_resolutions or any(value not in {"1", "5", "15"} for value in selected_resolutions):
        raise ValueError("resolutions must contain only 1, 5 and/or 15")
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 2:
        raise ValueError("recovery days must be 1 or 2")
    if budget_wait_seconds <= 0:
        raise ValueError("budget_wait_seconds must be positive")

    day = session_date or datetime.now(_IST).date()
    if isinstance(day, datetime) or not isinstance(day, date):
        raise ValueError("session_date must be a date")
    if day > datetime.now(_IST).date():
        raise ValueError("session_date cannot be in the future")
    if not _RUN_LOCK.acquire(blocking=False):
        return {
            "status": "ALREADY_RUNNING",
            "requested_symbols": len(requested),
            "completed_requests": 0,
            "failed_requests": 0,
            "provider_candles": 0,
            "newly_added_candles": 0,
            "results": [],
        }

    results = []
    provider_total = 0
    newly_added_total = 0
    completed = 0
    failed = 0
    try:
        from services.fyers_history import fetch_history
        for symbol in requested:
            for resolution in selected_resolutions:
                try:
                    from services.fyers_data_socket import candle_snapshot, history_bootstrap_snapshot
                    if resolution == "1":
                        before = {
                            int(row["timestamp"])
                            for row in candle_snapshot(symbol, 1, completed_only=False)
                            if row.get("timestamp") is not None
                        }
                    else:
                        before = int(history_bootstrap_snapshot(symbol, int(resolution))["completed_candles"])
                    rows = fetch_history(
                        symbol,
                        resolution,
                        days,
                        end_date=day,
                        use_cache=False,
                        budget_wait_seconds=budget_wait_seconds,
                    )
                    provider_count = len(rows)
                    if resolution == "1":
                        after = {
                            int(row["timestamp"])
                            for row in candle_snapshot(symbol, 1, completed_only=False)
                            if row.get("timestamp") is not None
                        }
                        added = len(after - before)
                    else:
                        after = int(history_bootstrap_snapshot(symbol, int(resolution))["completed_candles"])
                        added = max(0, after - before)
                    provider_total += provider_count
                    newly_added_total += added
                    completed += 1
                    results.append({
                        "symbol": symbol,
                        "resolution": resolution,
                        "status": "SUCCESS" if provider_count else "EMPTY",
                        "provider_candles": provider_count,
                        "newly_added_candles": added,
                        "source": "FYERS_HISTORY",
                    })
                except (MarketDataUnavailable, ValueError) as exc:
                    failed += 1
                    results.append({
                        "symbol": symbol,
                        "resolution": resolution,
                        "status": "FAILED",
                        "candles": 0,
                        "reason": str(exc),
                    })
        if any(row["resolution"] == "1" and row["provider_candles"] > 0 for row in results):
            from services.fyers_data_socket import request_candle_rebuild
            request_candle_rebuild()
    finally:
        _RUN_LOCK.release()

    return {
        "status": "COMPLETED_WITH_ERRORS" if failed else "COMPLETED",
        "requested_symbols": len(requested),
        "completed_requests": completed,
        "failed_requests": failed,
        "provider_candles": provider_total,
        "newly_added_candles": newly_added_total,
        "results": results,
    }
