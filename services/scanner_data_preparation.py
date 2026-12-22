"""Shared per-symbol intraday feed preparation for Data Feed Quality and scanner.

This module only reads completed history/socket-derived candles and validates them.
It never creates candles, reconnects the socket, performs REST fallback, or authorizes entries.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import threading
import time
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
_LATEST_PREPARATION: dict[str, dict[str, Any]] = {}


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


def _prepare_intraday_feed(symbol: str, m5: list[dict], observed_at, *, max_age_seconds=_MAX_5M_AGE_SECONDS, expected_sessions=None, feed_generation=None):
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



def _record_latest_preparation(symbol, result, observed_at):
    """Publish a compact, detached diagnostic result for Data Feed Quality.

    This only records work already performed by the scanner. It does not read
    socket state, candle caches, history, or acquire any socket/candle lock.
    """
    checked_epoch = result.get("checked_at_epoch")
    if checked_epoch is None:
        try:
            checked_epoch = observed_at.timestamp()
        except Exception:
            checked_epoch = None
    stages = deepcopy(result.get("stages") or {})
    validation = result.get("five_minute_validation") or {}
    feed_sync = result.get("feed_sync") or {}
    baseline = result.get("historical_volume_baseline") or {}
    latest_15m = result.get("latest_15m_timestamp") or feed_sync.get("latest_15m_timestamp")
    derived_stages = {
        "five_minute_integrity": (
            {"status": "PASS", "reason": "FIVE_MINUTE_CANDLE_VALIDATION_PASSED"}
            if validation.get("valid") is True else
            {"status": "FAIL", "reason": "FIVE_MINUTE_CANDLE_INTEGRITY_FAILED"}
            if validation.get("valid") is False else
            {"status": "NOT_CHECKED", "reason": "FIVE_MINUTE_VALIDATION_NOT_RECORDED"}
        ),
        "five_minute_freshness": (
            {"status": "PASS", "reason": "COMPLETED_5M_FEED_FRESH"}
            if result.get("five_minute_fresh") is True else
            {"status": "FAIL", "reason": "COMPLETED_5M_FEED_NOT_FRESH"}
            if result.get("five_minute_fresh") is False else
            {"status": "NOT_CHECKED", "reason": "FIVE_MINUTE_FRESHNESS_NOT_RECORDED"}
        ),
        "fifteen_minute_integrity": (
            {"status": "PASS", "reason": "SYNCHRONIZED_COMPLETED_15M_CANDLES"}
            if feed_sync.get("synchronized") is True and bool(result.get("fifteen_minute_candles")) and latest_15m is not None else
            {"status": "FAIL", "reason": str(feed_sync.get("reason") or "FIFTEEN_MINUTE_FEED_NOT_SYNCHRONIZED")}
            if feed_sync.get("synchronized") is False else
            {"status": "NOT_CHECKED", "reason": "FIFTEEN_MINUTE_INTEGRITY_NOT_RECORDED"}
        ),
        "fifteen_minute_freshness": (
            {"status": "PASS", "reason": "COMPLETED_15M_FEED_FRESH"}
            if result.get("fifteen_minute_fresh") is True else
            {"status": "FAIL", "reason": "COMPLETED_15M_FEED_NOT_FRESH"}
            if result.get("fifteen_minute_fresh") is False else
            {"status": "NOT_CHECKED", "reason": "FIFTEEN_MINUTE_FRESHNESS_NOT_RECORDED"}
        ),
        "session_volume_provenance": (
            {"status": "PASS", "reason": "SESSION_VOLUME_PROVENANCE_VALID"}
            if result.get("current_session_cumulative_volume_valid") is True else
            {"status": "FAIL", "reason": str(result.get("volume_provenance_reason") or "SESSION_VOLUME_PROVENANCE_INVALID")}
            if result.get("current_session_cumulative_volume_valid") is False else
            {"status": "NOT_CHECKED", "reason": str(result.get("volume_provenance_reason") or "SESSION_VOLUME_PROVENANCE_NOT_RECORDED")}
        ),
        "historical_volume_baseline": (
            {"status": "PASS", "reason": "20_SESSION_VOLUME_BASELINE_VALID",
             "valid_sessions": baseline.get("valid_sessions", 20), "required_sessions": baseline.get("required_sessions", 20)}
            if result.get("historical_volume_baseline_status") == "VALID" else
            {"status": "FAIL", "reason": str(baseline.get("reason") or "HISTORICAL_VOLUME_BASELINE_INVALID"),
             "valid_sessions": baseline.get("valid_sessions", 0), "required_sessions": baseline.get("required_sessions", 20)}
            if result.get("historical_volume_baseline_status") == "INVALID" else
            {"status": "NOT_CHECKED", "reason": str(baseline.get("reason") or "HISTORICAL_VOLUME_BASELINE_NOT_RECORDED"),
             "valid_sessions": baseline.get("valid_sessions", 0), "required_sessions": baseline.get("required_sessions", 20)}
        ),
    }
    for stage_name, stage_value in derived_stages.items():
        stages.setdefault(stage_name, stage_value)
    row = {
        "symbol": str(symbol),
        "status": str(result.get("status") or "UNKNOWN"),
        "reason": result.get("reason"),
        "checked_at": result.get("checked_at") or observed_at.isoformat(),
        "checked_at_epoch": checked_epoch,
        "latest_5m_timestamp": result.get("latest_5m_timestamp"),
        "latest_15m_timestamp": result.get("latest_15m_timestamp")
            or ((result.get("feed_sync") or {}).get("latest_15m_timestamp")),
        "feed_generation": result.get("feed_generation"),
        "five_minute_fresh": result.get("five_minute_fresh"),
        "fifteen_minute_fresh": result.get("fifteen_minute_fresh"),
        "current_session_cumulative_volume_valid": result.get("current_session_cumulative_volume_valid"),
        "volume_provenance_status": result.get("volume_provenance_status"),
        "volume_provenance_reason": result.get("volume_provenance_reason"),
        "historical_volume_baseline_status": result.get("historical_volume_baseline_status"),
        "historical_volume_baseline": deepcopy(result.get("historical_volume_baseline") or {}),
        "current_5m_volume_verified": result.get("current_5m_volume_verified"),
        "volume_unverified_timestamps": list(result.get("volume_unverified_timestamps") or []),
        "stages": stages,
        "preparation_source": result.get("preparation_source") or "SCANNER_PREPARATION",
        "rolling_sync_status": result.get("rolling_sync_status"),
        "five_minute_gaps": deepcopy(result.get("five_minute_gaps") or {}),
        "fifteen_minute_gaps": deepcopy(result.get("fifteen_minute_gaps") or {}),
    }
    with _CACHE_LOCK:
        _LATEST_PREPARATION[str(symbol)] = row
        while len(_LATEST_PREPARATION) > 1024:
            _LATEST_PREPARATION.pop(next(iter(_LATEST_PREPARATION)))


def prepare_intraday_feed(symbol: str, m5: list[dict], observed_at, *, max_age_seconds=_MAX_5M_AGE_SECONDS, expected_sessions=None, feed_generation=None):
    """Run scanner-owned preparation and publish its result for read-only UI use."""
    try:
        result = _prepare_intraday_feed(
            symbol, m5, observed_at, max_age_seconds=max_age_seconds,
            expected_sessions=expected_sessions, feed_generation=feed_generation,
        )
    except Exception as exc:
        _record_latest_preparation(
            symbol,
            {"status": "ERROR", "reason": type(exc).__name__ + ": " + str(exc)[:180]},
            observed_at,
        )
        raise
    _record_latest_preparation(symbol, result, observed_at)
    return result



# Detached readiness observer: consumes only the rolling-indicator publication.
# It never calls the socket, candle bundle, history, REST, or scanner preparation.
_DETACHED_WORKER_LOCK = threading.Lock()
_DETACHED_WORKER_THREAD = None
_DETACHED_WORKER_STOP = threading.Event()
_DETACHED_WORKER_INTERVAL_SECONDS = 2.0


def _detached_stage(status, reason=None, **details):
    return {"status": status, "reason": reason, **details}


def _evaluate_detached_symbol(symbol, rolling_row, now_epoch):
    """Evaluate timestamp/continuity stages from completed candles already detached by the builder."""
    five_stamp = rolling_row.get("processed_latest_5m_timestamp")
    fifteen_stamp = rolling_row.get("processed_latest_15m_timestamp")
    five_builder = rolling_row.get("builder_latest_5m_timestamp")
    fifteen_builder = rolling_row.get("builder_latest_15m_timestamp")
    five_count = int(rolling_row.get("five_minute_count") or 0)
    fifteen_count = int(rolling_row.get("fifteen_minute_count") or 0)
    feed_generation_match = (
        rolling_row.get("builder_feed_generation") is not None
        and rolling_row.get("processed_feed_generation") is not None
        and str(rolling_row.get("builder_feed_generation")) == str(rolling_row.get("processed_feed_generation"))
    )
    five_generation_match = (
        five_builder is not None and five_stamp is not None
        and int(five_builder) == int(five_stamp) and feed_generation_match
    )
    fifteen_generation_match = (
        fifteen_builder is not None and fifteen_stamp is not None
        and int(fifteen_builder) == int(fifteen_stamp) and feed_generation_match
    )
    five_gaps = rolling_row.get("five_minute_gaps") or {}
    fifteen_gaps = rolling_row.get("fifteen_minute_gaps") or {}
    readiness_reason = str(rolling_row.get("readiness_reason") or "")

    def age_for(stamp, interval):
        if stamp is None:
            return None
        try:
            return round(float(now_epoch) - (float(stamp) + interval), 2)
        except (TypeError, ValueError, OverflowError):
            return None

    five_age = age_for(five_stamp, 300)
    fifteen_age = age_for(fifteen_stamp, 900)
    five_continuity_bad = (
        int(five_gaps.get("missing_intervals") or 0) > 0
        or readiness_reason == "LIVE_GENERATION_5M_CONTINUITY_INCOMPLETE"
    )
    fifteen_continuity_bad = (
        int(fifteen_gaps.get("missing_intervals") or 0) > 0
        or readiness_reason == "LIVE_GENERATION_15M_CONTINUITY_INCOMPLETE"
    )

    if five_count <= 0 or five_stamp is None:
        five_integrity = _detached_stage("WAITING", "NO_COMPLETED_5M_CANDLE")
    elif not five_generation_match:
        five_integrity = _detached_stage("WAITING", "5M_BUILDER_ROLLING_PUBLICATION_NOT_SYNCHRONIZED")
    elif five_continuity_bad:
        five_integrity = _detached_stage("FAIL", "5M_SESSION_CONTINUITY_GAP",
                                         gaps=int(five_gaps.get("missing_intervals") or 0))
    else:
        five_integrity = _detached_stage(
            "PASS", "COMPLETED_BUILDER_VALIDATED_5M_PUBLICATION",
            observed_bars=five_count, integrity_basis="CANONICAL_BUILDER_VALIDATED_DETACHED_ROWS",
        )

    if five_age is None:
        five_freshness = _detached_stage("WAITING", "5M_TIMESTAMP_UNAVAILABLE", age_seconds=None)
    elif five_age < -2:
        five_freshness = _detached_stage("FAIL", "5M_TIMESTAMP_IN_FUTURE", age_seconds=five_age)
    elif five_age > _MAX_5M_AGE_SECONDS:
        five_freshness = _detached_stage("FAIL", "COMPLETED_5M_FEED_STALE", age_seconds=five_age,
                                         maximum_age_seconds=_MAX_5M_AGE_SECONDS)
    else:
        five_freshness = _detached_stage("PASS", age_seconds=five_age,
                                         maximum_age_seconds=_MAX_5M_AGE_SECONDS)

    if fifteen_count <= 0 or fifteen_stamp is None:
        fifteen_integrity = _detached_stage("WAITING", "NO_COMPLETED_15M_CANDLE")
    elif not fifteen_generation_match:
        fifteen_integrity = _detached_stage("WAITING", "15M_BUILDER_ROLLING_PUBLICATION_NOT_SYNCHRONIZED")
    elif fifteen_continuity_bad:
        fifteen_integrity = _detached_stage("FAIL", "15M_SESSION_CONTINUITY_GAP",
                                            gaps=int(fifteen_gaps.get("missing_intervals") or 0))
    else:
        fifteen_integrity = _detached_stage(
            "PASS", "COMPLETED_BUILDER_VALIDATED_15M_PUBLICATION",
            observed_bars=fifteen_count, integrity_basis="CANONICAL_BUILDER_VALIDATED_DETACHED_ROWS",
        )

    if fifteen_age is None:
        fifteen_freshness = _detached_stage("WAITING", "15M_TIMESTAMP_UNAVAILABLE", age_seconds=None)
    elif fifteen_age < -2:
        fifteen_freshness = _detached_stage("FAIL", "15M_TIMESTAMP_IN_FUTURE", age_seconds=fifteen_age)
    elif fifteen_age > 1200.0:
        fifteen_freshness = _detached_stage("FAIL", "COMPLETED_15M_FEED_STALE",
                                            age_seconds=fifteen_age, maximum_age_seconds=1200.0)
    else:
        fifteen_freshness = _detached_stage("PASS", age_seconds=fifteen_age,
                                            maximum_age_seconds=1200.0)

    volume_stage = _detached_stage(
        "NOT_CHECKED", "DETACHED_SESSION_VOLUME_PROVENANCE_NOT_PUBLISHED",
        data_source="UNAVAILABLE_IN_ROLLING_CANDLE_PUBLICATION",
    )
    baseline_stage = _detached_stage(
        "NOT_CHECKED", "CURRENT_SESSION_VOLUME_PROVENANCE_REQUIRED",
        required_sessions=20,
    )
    stages = {
        "five_minute_integrity": five_integrity,
        "five_minute_freshness": five_freshness,
        "fifteen_minute_integrity": fifteen_integrity,
        "fifteen_minute_freshness": fifteen_freshness,
        "session_volume_provenance": volume_stage,
        "historical_volume_baseline": baseline_stage,
    }
    blocking = [
        f"{name}:{stage.get('reason') or stage.get('status')}"
        for name, stage in stages.items()
        if stage.get("status") != "PASS"
    ]
    return {
        "symbol": str(symbol),
        "status": "PARTIAL" if not blocking else "DEGRADED",
        "reason": "; ".join(blocking[:4]) if blocking else None,
        "checked_at_epoch": float(now_epoch),
        "checked_at": datetime.fromtimestamp(float(now_epoch), timezone.utc).isoformat(),
        "latest_5m_timestamp": five_stamp,
        "latest_15m_timestamp": fifteen_stamp,
        "feed_generation": rolling_row.get("processed_feed_generation"),
        "five_minute_fresh": five_freshness.get("status") == "PASS",
        "fifteen_minute_fresh": fifteen_freshness.get("status") == "PASS",
        "current_session_cumulative_volume_valid": None,
        "volume_provenance_status": "NOT_CHECKED",
        "volume_provenance_reason": volume_stage["reason"],
        "historical_volume_baseline_status": "NOT_CHECKED",
        "historical_volume_baseline": {"status": "NOT_CHECKED", "reason": baseline_stage["reason"],
                                       "required_sessions": 20},
        "stages": stages,
        "preparation_source": "DETACHED_ROLLING_CANDLE_PUBLICATION",
        "rolling_sync_status": rolling_row.get("rolling_sync_status"),
        "builder_candle_generation": rolling_row.get("builder_candle_generation"),
        "processed_candle_generation": rolling_row.get("processed_candle_generation"),
        "five_minute_gaps": five_gaps,
        "fifteen_minute_gaps": fifteen_gaps,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _detached_readiness_worker():
    """Poll detached rolling snapshots; never read the socket/candle cache."""
    while not _DETACHED_WORKER_STOP.wait(_DETACHED_WORKER_INTERVAL_SECONDS):
        try:
            from services.rolling_indicators import snapshot as rolling_snapshot
            from services.market_data import WATCHLIST
            expected = set(WATCHLIST.values())
            snapshot = rolling_snapshot()
            symbols = snapshot.get("symbols") or {}
            now_epoch = time.time()
            updates = {}
            for symbol in expected:
                row = symbols.get(symbol)
                if isinstance(row, dict):
                    updates[symbol] = _evaluate_detached_symbol(symbol, row, now_epoch)
            if updates:
                with _CACHE_LOCK:
                    for symbol, detached_row in updates.items():
                        existing = _LATEST_PREPARATION.get(symbol) or {}
                        try:
                            existing_age = now_epoch - float(existing.get("checked_at_epoch"))
                        except (TypeError, ValueError, OverflowError):
                            existing_age = float("inf")
                        same_generation = (
                            existing.get("feed_generation") is not None
                            and detached_row.get("feed_generation") is not None
                            and str(existing.get("feed_generation")) == str(detached_row.get("feed_generation"))
                        )
                        # A fresh scanner result carries session-volume and 20-session
                        # baseline evidence unavailable in the detached rolling snapshot.
                        # Do not let the observer erase that richer evidence.
                        if (
                            existing.get("preparation_source") == "SCANNER_PREPARATION"
                            and same_generation
                            and 0 <= existing_age <= _MAX_5M_AGE_SECONDS
                        ):
                            continue
                        _LATEST_PREPARATION[symbol] = detached_row
                    while len(_LATEST_PREPARATION) > 1024:
                        _LATEST_PREPARATION.pop(next(iter(_LATEST_PREPARATION)))
        except Exception:
            continue


def start_detached_readiness_worker():
    """Start the isolated observer once; safe to call repeatedly from API startup."""
    global _DETACHED_WORKER_THREAD
    with _DETACHED_WORKER_LOCK:
        if _DETACHED_WORKER_THREAD is not None and _DETACHED_WORKER_THREAD.is_alive():
            return {"status": "RUNNING", "source": "DETACHED_ROLLING_CANDLE_PUBLICATION"}
        _DETACHED_WORKER_STOP.clear()
        _DETACHED_WORKER_THREAD = threading.Thread(
            target=_detached_readiness_worker,
            name="detached-data-feed-readiness",
            daemon=True,
        )
        _DETACHED_WORKER_THREAD.start()
        return {"status": "STARTED", "source": "DETACHED_ROLLING_CANDLE_PUBLICATION"}



def _required_stage_statuses(row):
    """Resolve all six required stages without treating missing evidence as a pass."""
    stages = row.get("stages") or {}

    def explicit(name, fallback):
        stage = stages.get(name)
        if isinstance(stage, dict) and stage.get("status") in {"PASS", "FAIL", "WAITING", "NOT_CHECKED"}:
            return str(stage["status"])
        return fallback

    validation = row.get("five_minute_validation") or {}
    feed_sync = row.get("feed_sync") or {}
    m15_rows = row.get("fifteen_minute_candles") or []
    baseline_status = row.get("historical_volume_baseline_status")
    return {
        "five_minute_integrity": explicit(
            "five_minute_integrity",
            "PASS" if validation.get("valid") is True else
            ("FAIL" if validation.get("valid") is False else "NOT_CHECKED"),
        ),
        "five_minute_freshness": explicit(
            "five_minute_freshness",
            "PASS" if row.get("five_minute_fresh") is True else
            ("FAIL" if row.get("five_minute_fresh") is False else "NOT_CHECKED"),
        ),
        "fifteen_minute_integrity": explicit(
            "fifteen_minute_integrity",
            "PASS" if feed_sync.get("synchronized") is True and bool(m15_rows) else
            ("FAIL" if feed_sync.get("synchronized") is False else "NOT_CHECKED"),
        ),
        "fifteen_minute_freshness": explicit(
            "fifteen_minute_freshness",
            "PASS" if row.get("fifteen_minute_fresh") is True else
            ("FAIL" if row.get("fifteen_minute_fresh") is False else "NOT_CHECKED"),
        ),
        "session_volume_provenance": explicit(
            "session_volume_provenance",
            "PASS" if row.get("current_session_cumulative_volume_valid") is True else
            ("FAIL" if row.get("current_session_cumulative_volume_valid") is False else "NOT_CHECKED"),
        ),
        "historical_volume_baseline": explicit(
            "historical_volume_baseline",
            "PASS" if baseline_status == "VALID" else
            ("FAIL" if baseline_status == "INVALID" else "NOT_CHECKED"),
        ),
    }


def _required_stage_failures(row):
    stages = row.get("stages") or {}
    statuses = _required_stage_statuses(row)
    failures = []
    for name, status in statuses.items():
        if status != "PASS":
            detail = stages.get(name) if isinstance(stages, dict) else None
            reason = detail.get("reason") if isinstance(detail, dict) else None
            failures.append(f"{name}:{reason or status}")
    return failures


def readiness_snapshot(expected_symbols, *, now_epoch=None, max_age_seconds=360.0):
    """Return cached scanner preparation only; never perform market-data work."""
    import time

    now = time.time() if now_epoch is None else float(now_epoch)
    with _CACHE_LOCK:
        cached = {key: deepcopy(value) for key, value in _LATEST_PREPARATION.items()}
    rows = {}
    ready = []
    failures = {}
    for symbol in expected_symbols or ():
        key = str(symbol)
        row = cached.get(key)
        if row is None:
            rows[key] = {
                "symbol": key, "status": "NOT_EVALUATED",
                "reason": "WAITING_FOR_DETACHED_COMPLETED_CANDLE_PUBLICATION",
                "checked_at": None, "age_seconds": None,
                "preparation_source": "DETACHED_ROLLING_CANDLE_PUBLICATION",
                "stages": {},
            }
            failures[key] = "WAITING_FOR_DETACHED_COMPLETED_CANDLE_PUBLICATION"
            continue
        age = None
        try:
            age = max(0.0, now - float(row["checked_at_epoch"]))
        except (KeyError, TypeError, ValueError, OverflowError):
            pass
        item = {**row, "age_seconds": round(age, 2) if age is not None else None}
        if age is None or age > float(max_age_seconds):
            item["status"] = "STALE"
            item["reason"] = "PREPARATION_SNAPSHOT_STALE"
        stage_failures = _required_stage_failures(item)
        is_fresh = age is not None and age <= float(max_age_seconds)
        is_ready = (
            item.get("status") == "READY"
            and not stage_failures
            and is_fresh
        )
        if is_ready:
            ready.append(key)
        else:
            if not is_fresh:
                reason = "PREPARATION_SNAPSHOT_STALE"
            elif stage_failures:
                reason = "; ".join(stage_failures[:6])
            else:
                reason = item.get("reason") or item.get("status") or "PREPARATION_UNAVAILABLE"
            item["readiness_blockers"] = list(stage_failures)
            item["reason"] = str(reason)
            failures[key] = str(reason)
        item["required_stage_statuses"] = _required_stage_statuses(item)
        rows[key] = item
    return {
        "status": "VALID" if ready else ("NOT_EVALUATED" if not cached else "DEGRADED"),
        "symbols_expected": len(list(expected_symbols or ())),
        "symbols_prepared": len(ready),
        "symbols_volume_provenance_valid": sum(
            1 for row in rows.values()
            if row.get("current_session_cumulative_volume_valid") is True
            and row.get("age_seconds") is not None
            and row.get("age_seconds") <= float(max_age_seconds)
        ),
        "symbols_ready": ready,
        "symbols_with_stage_failures": failures,
        "per_symbol": rows,
        "snapshot_source": "LATEST_SCANNER_PREPARATION_CACHE",
        "snapshot_max_age_seconds": float(max_age_seconds),
        "policy": "PER_SYMBOL_FAILURE_ISOLATION",
        "global_gate": False,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def snapshot_status(rows: dict[str, dict]):
    """Summarize per-symbol preparation without making individual symbols a global gate."""
    total = len(rows)
    ready = [symbol for symbol, row in rows.items()
             if row.get("status") == "READY"
             and not _required_stage_failures(row)]
    volume_ready = list(ready)
    reasons = {}
    for symbol, row in rows.items():
        stage_failures = _required_stage_failures(row)
        if row.get("status") != "READY":
            reason = row.get("reason") or row.get("status") or "PREPARATION_UNAVAILABLE"
        elif stage_failures:
            reason = "; ".join(stage_failures[:6])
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
