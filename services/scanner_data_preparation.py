"""Shared per-symbol intraday feed preparation for Data Feed Quality and scanner.

This module only reads completed history/socket-derived candles and validates them.
It never creates candles, reconnects the socket, performs REST fallback, or authorizes entries.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import timedelta
import threading
from typing import Any

from core.time_utils import candle_is_complete, epoch_datetime, epoch_ist_date
from services.scan_validation import validate_candles
from services.fyers_data_socket import strategy_candle_bundle

_MAX_5M_AGE_SECONDS = 360.0
_CACHE_LOCK = threading.RLock()
_PREPARED: dict[tuple[Any, ...], dict[str, Any]] = {}
_CANDLE_VALIDATION_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_VOLUME_BASELINE_CACHE: dict[tuple[Any, ...], dict[str, Any]] = {}
_CURRENT_FEED_GENERATION: str | None = None


def _completed(candles, minutes: int, now):
    result = []
    for candle in candles or []:
        try:
            if candle_is_complete(candle["timestamp"], minutes * 60, now=now):
                result.append(candle)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return result


def _freshness(candles, minutes: int, now, max_age_seconds: float):
    if not candles:
        return False, None
    try:
        end = epoch_datetime(candles[-1]["timestamp"]) + timedelta(minutes=minutes)
        age = (now.astimezone(end.tzinfo) - end).total_seconds()
        return 0 <= age <= max_age_seconds, round(age, 2)
    except (KeyError, TypeError, ValueError, OverflowError):
        return False, None


def prepare_intraday_feed(symbol: str, m5: list[dict], observed_at, *, max_age_seconds=_MAX_5M_AGE_SECONDS, expected_sessions=None, feed_generation=None):
    """Return one reusable immutable-by-copy 5m/15m preparation result per feed generation."""
    global _CURRENT_FEED_GENERATION
    if feed_generation is not None:
        generation_key = str(feed_generation)
        with _CACHE_LOCK:
            if _CURRENT_FEED_GENERATION != generation_key:
                _PREPARED.clear()
                _VOLUME_BASELINE_CACHE.clear()
                _CURRENT_FEED_GENERATION = generation_key
    rows = list(m5 or [])
    latest = str(rows[-1].get("timestamp")) if rows else "NO_5M_CANDLE"
    fingerprint = tuple(
        tuple(str(row.get(field)) for field in ("timestamp", "open", "high", "low", "close", "volume"))
        for row in rows
    )
    # The same candles can produce different readiness results depending on
    # the exchange-session window used for the 20-session volume baseline.
    # Include that window in the cache identity so an unchecked baseline can
    # never be reused as a completed one.
    expected_sessions_key = tuple(str(day) for day in expected_sessions) if expected_sessions else None
    # A corrected candle with an unchanged timestamp must invalidate the cached
    # preparation; include the complete input OHLCV sequence in the cache key.
    with _CACHE_LOCK:
        candidates = [(key, value) for key, value in _PREPARED.items()
                      if len(key) > 4 and key[0] == symbol and key[1] == latest and key[3] == fingerprint
                      and key[4] == expected_sessions_key
                      and (_CURRENT_FEED_GENERATION is None or key[2] == _CURRENT_FEED_GENERATION)]
        if candidates:
            key, cached = candidates[-1]
            if cached.get("checked_at_epoch") is not None:
                age = max(0.0, observed_at.timestamp() - float(cached["checked_at_epoch"]))
                if age <= 5.0:
                    return deepcopy(cached)

    validation_key = (symbol, fingerprint)
    with _CACHE_LOCK:
        validation = deepcopy(_CANDLE_VALIDATION_CACHE.get(validation_key))
    if validation is None:
        validation = validate_candles(rows)
        with _CACHE_LOCK:
            _CANDLE_VALIDATION_CACHE[validation_key] = deepcopy(validation)
            while len(_CANDLE_VALIDATION_CACHE) > 2048:
                _CANDLE_VALIDATION_CACHE.pop(next(iter(_CANDLE_VALIDATION_CACHE)))
    if not validation.get("valid"):
        return {"status": "CANDLE_INVALID", "reason": "FIVE_MINUTE_CANDLE_INTEGRITY_FAILED",
                "validation": validation, "latest_timestamp": rows[-1].get("timestamp") if rows else None}
    fresh, age = _freshness(rows, 5, observed_at, max_age_seconds)
    if not fresh:
        return {"status": "STALE", "reason": "COMPLETED_5M_FEED_STALE",
                "latest_timestamp": rows[-1].get("timestamp") if rows else None,
                "latest_age_seconds": age, "checked_at": observed_at.isoformat()}
    try:
        bundle = strategy_candle_bundle(
            symbol, rows, now=observed_at, include_volume_diagnostics=True
        )
    except Exception as exc:
        return {"status": "ERROR", "reason": "CANONICAL_FEED_SYNC_ERROR:" + type(exc).__name__}
    if not bundle.get("synchronized"):
        return {"status": "FEED_SYNC_FAILED", "reason": str(bundle.get("reason") or "UNKNOWN"),
                "feed_generation": bundle.get("feed_generation"), "feed_sync": bundle}
    m15 = _completed(bundle.get("candles_15m"), 15, observed_at)
    m15_fresh, m15_age = _freshness(m15, 15, observed_at, 1200.0)
    if not m15_fresh:
        return {
            "status": "FIFTEEN_MINUTE_STALE",
            "reason": "COMPLETED_15M_FEED_STALE",
            "feed_generation": bundle.get("feed_generation"),
            "latest_15m_timestamp": m15[-1].get("timestamp") if m15 else None,
            "latest_15m_age_seconds": m15_age,
            "maximum_age_seconds": 1200.0,
            "feed_sync": bundle,
        }
    volume_valid = bundle.get("current_session_cumulative_volume_valid") is True
    baseline_check = None
    baseline_diagnostics = {}
    if volume_valid and expected_sessions:
        baseline_key = (
            symbol,
            str(bundle.get("feed_generation") or feed_generation or ""),
            fingerprint,
            expected_sessions_key,
            str(bundle.get("current_session_cumulative_volume")),
            str(bundle.get("current_session_cumulative_volume_timestamp")),
        )
        with _CACHE_LOCK:
            baseline_check = deepcopy(_VOLUME_BASELINE_CACHE.get(baseline_key))
        if baseline_check is None:
            from services.market_context import time_of_day_relative_volume_diagnostic
            baseline_check = time_of_day_relative_volume_diagnostic(
                rows, lookback=20,
                current_cumulative_volume=bundle.get("current_session_cumulative_volume"),
                current_timestamp=bundle.get("current_session_cumulative_volume_timestamp"),
                expected_sessions=expected_sessions,
            )
            with _CACHE_LOCK:
                _VOLUME_BASELINE_CACHE[baseline_key] = deepcopy(baseline_check)
                while len(_VOLUME_BASELINE_CACHE) > 2048:
                    _VOLUME_BASELINE_CACHE.pop(next(iter(_VOLUME_BASELINE_CACHE)))
        baseline_diagnostics = baseline_check.get("diagnostics") or {}
        baseline = {
            "status": "VALID" if baseline_diagnostics.get("status") == "VALID" else "INVALID",
            "reason": baseline_diagnostics.get("reason"),
            "valid_sessions": int(baseline_diagnostics.get("reference_sessions_valid") or 0),
            "required_sessions": 20,
            "rejected_sessions": baseline_diagnostics.get("reference_sessions_rejected") or [],
        }
    else:
        baseline = {
            "status": "NOT_CHECKED",
            "reason": "EXPECTED_REFERENCE_SESSIONS_NOT_SUPPLIED" if volume_valid else
                      (bundle.get("current_session_cumulative_volume_reason") or "CURRENT_SESSION_VOLUME_UNAVAILABLE"),
            "valid_sessions": 0, "required_sessions": 20,
        }
    local_session_date = epoch_ist_date(observed_at.timestamp())
    current_session_rows = [
        row for row in rows
        if epoch_ist_date(row["timestamp"]) == local_session_date
    ]
    # The complete 5m series has already passed the same OHLCV/timestamp
    # validator. Project that result onto the current-session slice instead
    # of making Scanner run the same validation again.
    current_session_validation = {
        "status": "PASS" if current_session_rows and validation.get("valid") is True else "FAIL",
        "valid": bool(current_session_rows) and validation.get("valid") is True,
        "candles_checked": len(current_session_rows),
        "error_count": 0 if validation.get("valid") is True else int(validation.get("error_count") or 0),
        "errors": [] if current_session_rows and validation.get("valid") is True else (
            list(validation.get("errors") or []) or [{"reason": "NO_CURRENT_SESSION_CANDLES"}]
        ),
    }
    prepared = {
        "status": "READY",
        "symbol": symbol,
        "checked_at": observed_at.isoformat(),
        "checked_at_epoch": observed_at.timestamp(),
        "input_fingerprint": fingerprint,
        "feed_generation": bundle.get("feed_generation"),
        "latest_5m_timestamp": rows[-1].get("timestamp") if rows else None,
        "latest_5m_age_seconds": age,
        "five_minute_validation": validation,
        "current_session_validation": current_session_validation,
        "five_minute_fresh": fresh,
        "fifteen_minute_candles": m15,
        "fifteen_minute_fresh": m15_fresh,
        "fifteen_minute_age_seconds": m15_age,
        "feed_sync": bundle,
        "current_5m_volume_verified": bundle.get("current_5m_volume_verified") is True,
        "volume_unverified_timestamps": list(bundle.get("current_5m_volume_unverified_timestamps") or []),
        "current_session_cumulative_volume_valid": volume_valid,
        "current_session_cumulative_volume_reason": bundle.get("current_session_cumulative_volume_reason"),
        "current_session_cumulative_volume": bundle.get("current_session_cumulative_volume"),
        "current_session_cumulative_volume_timestamp": bundle.get("current_session_cumulative_volume_timestamp"),
        "current_session_cumulative_volume_observation_timestamp": bundle.get("current_session_cumulative_volume_observation_timestamp"),
        "current_session_cumulative_volume_quote_age_seconds": bundle.get("current_session_cumulative_volume_quote_age_seconds"),
        "current_5m_volume_diagnostics": list(bundle.get("current_5m_volume_diagnostics") or []),
        "volume_provenance_status": "VALID" if volume_valid else "INVALID",
        "volume_provenance_reason": None if volume_valid else (
            bundle.get("current_session_cumulative_volume_reason") or "SESSION_VOLUME_UNAVAILABLE"
        ),
        "historical_volume_baseline": baseline,
        "historical_volume_baseline_status": baseline.get("status"),
        # Reuse this exact same-time RVOL result in Scanner. Do not recalculate
        # the 20-session baseline in a second layer.
        "time_of_day_rvol": baseline_check.get("value") if baseline_check else None,
        "time_of_day_rvol_diagnostics": baseline_diagnostics,
    }
    key = (symbol, latest, str(bundle.get("feed_generation") or ""), fingerprint,
           expected_sessions_key)
    with _CACHE_LOCK:
        _PREPARED[key] = deepcopy(prepared)
        # Bound cache growth while retaining a short recent history.
        while len(_PREPARED) > 512:
            _PREPARED.pop(next(iter(_PREPARED)))
    return deepcopy(prepared)


def snapshot_status(rows: dict[str, dict]):
    """Summarize per-symbol preparation without making individual symbols a global gate."""
    total = len(rows)
    ready = [symbol for symbol, row in rows.items()
             if row.get("status") == "READY"
             and row.get("current_session_cumulative_volume_valid") is True
             and row.get("fifteen_minute_fresh") is True
             and row.get("historical_volume_baseline_status") == "VALID"]
    volume_ready = list(ready)
    reasons = {}
    for symbol, row in rows.items():
        if row.get("status") != "READY":
            reason = row.get("reason") or row.get("status") or "PREPARATION_UNAVAILABLE"
        elif row.get("current_session_cumulative_volume_valid") is not True:
            reason = row.get("volume_provenance_reason") or "SESSION_VOLUME_UNAVAILABLE"
        elif row.get("fifteen_minute_fresh") is not True:
            reason = "COMPLETED_15M_FEED_NOT_FRESH"
        elif row.get("historical_volume_baseline_status") != "VALID":
            baseline = row.get("historical_volume_baseline") or {}
            reason = baseline.get("reason") or "HISTORICAL_VOLUME_BASELINE_UNAVAILABLE"
        else:
            continue
        reasons[symbol] = str(reason)
    return {
        "status": "VALID" if ready else "DEGRADED",
        "symbols_expected": total,
        "symbols_prepared": len(ready),
        "symbols_volume_provenance_valid": len(volume_ready),
        "symbols_ready": ready,
        "symbols_with_stage_failures": reasons,
        "per_symbol": rows,
        "policy": "PER_SYMBOL_FAILURE_ISOLATION",
        "global_gate": False,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }
