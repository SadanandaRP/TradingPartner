"""Shared per-symbol intraday feed preparation for Data Feed Quality and scanner.

This module reads only completed Candle Store rows (regardless of their upstream
provenance) and validates them. It has no socket-module dependency and never
creates candles, reconnects the socket, performs REST fallback, or authorizes entries.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import math
import threading
import time
from typing import Any

from core.time_utils import IST, candle_is_complete, epoch_datetime, epoch_ist_date
from services.scan_validation import validate_candles
from services.candle_store_scanner_bundle import strategy_candle_bundle

_MAX_5M_AGE_SECONDS = 360.0
_MAX_FUTURE_CLOCK_SKEW_SECONDS = 5.0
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

def _observed_series_continuity(
    candles, minutes: int, *, require_session_open: bool = False,
) -> dict:
    """Report missing buckets in the integrated current-session candle series."""
    interval = int(minutes) * 60
    ordered = []
    for row in candles or []:
        try:
            stamp = int(row["timestamp"])
            if stamp % interval:
                return {
                    "valid": False, "status": "INVALID_ALIGNMENT",
                    "missing_intervals": 0, "gap_samples": [],
                    "reason": "CANDLE_TIMESTAMP_MISALIGNED",
                }
            ordered.append(stamp)
        except (KeyError, TypeError, ValueError, OverflowError):
            return {
                "valid": False, "status": "INVALID_TIMESTAMP",
                "missing_intervals": 0, "gap_samples": [],
                "reason": "CANDLE_TIMESTAMP_INVALID",
            }
    ordered.sort()
    if len(ordered) != len(set(ordered)):
        return {
            "valid": False, "status": "DUPLICATE_TIMESTAMP",
            "missing_intervals": 0, "gap_samples": [],
            "reason": "CANDLE_TIMESTAMP_DUPLICATE",
        }
    gaps = []
    missing_count = 0
    missing_stamps = set()
    if require_session_open and ordered:
        session_start = datetime.fromtimestamp(ordered[0], IST).replace(
            hour=9, minute=15, second=0, microsecond=0,
        )
        missing_stamps.update(
            stamp for stamp in range(
                int(session_start.timestamp()), ordered[-1] + interval, interval,
            )
            if stamp not in set(ordered)
        )
    for left, right in zip(ordered, ordered[1:]):
        missing = max(0, (right - left) // interval - 1)
        if missing:
            missing_stamps.update(range(left + interval, right, interval))
    missing_count = len(missing_stamps)
    if missing_stamps:
        ordered_missing = sorted(missing_stamps)
        runs = []
        for stamp in ordered_missing:
            if not runs or stamp != runs[-1][-1] + interval:
                runs.append([stamp])
            else:
                runs[-1].append(stamp)
        for run in runs[:10]:
            first, last = run[0], run[-1]
            previous = max((stamp for stamp in ordered if stamp < first), default=None)
            following = min((stamp for stamp in ordered if stamp > last), default=None)
            gaps.append({
                "previous_timestamp": previous,
                "next_timestamp": following,
                "first_missing_timestamp": first,
                "last_missing_timestamp": last,
                "missing_intervals": len(run),
                "gap_position": (
                    "SESSION_OPEN" if previous is None
                    else "INTRASESSION" if following is not None
                    else "SESSION_CLOSE"
                ),
            })
    return {
        "valid": missing_count == 0,
        "status": "VALID" if missing_count == 0 else "UNRESOLVED_GAPS",
        "first_timestamp": ordered[0] if ordered else None,
        "latest_timestamp": ordered[-1] if ordered else None,
        "candles_checked": len(ordered),
        "missing_intervals": missing_count,
        "gap_samples": gaps,
        "reason": None if missing_count == 0 else "CURRENT_SESSION_CANDLE_GAPS_UNRESOLVED",
    }


def _prepare_intraday_feed(symbol: str, m5: list[dict], observed_at, *, max_age_seconds=_MAX_5M_AGE_SECONDS, expected_sessions=None, feed_generation=None):
    """Return one reusable immutable-by-copy 5m/15m preparation result per feed generation."""
    global _CURRENT_FEED_GENERATION
    # Ignore caller-supplied candle arrays. Scanner integrity, freshness and
    # preparation must all inspect the same canonical read-only Candle Store.
    from services.candle_store import read_bundle
    store_bundle = read_bundle(symbol, now_epoch=observed_at.timestamp(), timeframes=(5, 15))
    # When the caller does not supply a generation, use the canonical store's
    # generation. Otherwise identical snapshots can never hit the cache because
    # the cache key contains the store generation while the active generation
    # remains None.
    effective_generation = (
        feed_generation if feed_generation is not None
        else store_bundle.get("active_feed_generation")
    )
    generation_key = None
    try:
        store_generation = int(store_bundle.get("active_feed_generation") or 0)
        effective_generation = int(feed_generation if feed_generation is not None else store_generation)
    except (TypeError, ValueError, OverflowError):
        store_generation = 0
        effective_generation = 0
    if store_generation > 0 and effective_generation == store_generation:
        generation_key = str(effective_generation)
        with _CACHE_LOCK:
            if _CURRENT_FEED_GENERATION != generation_key:
                _PREPARED.clear()
                _VOLUME_BASELINE_CACHE.clear()
                _CURRENT_FEED_GENERATION = generation_key
    store_failure = (
        "CANDLE_STORE_PUBLICATION_OVERFLOW"
        if store_bundle.get("overflow_latched") is True
        else "CANDLE_STORE_WRITER_ERROR"
        if store_bundle.get("store_last_error")
        else "CANDLE_STORE_BACKLOG_EXCESSIVE"
        if int(store_bundle.get("store_queue_depth") or 0) > 1024
        else "CANDLE_STORE_NOT_RUNNING"
        if store_bundle.get("store_status") != "RUNNING"
        or store_bundle.get("store_worker_alive") is not True
        else None
    )
    if store_failure:
        return {
            "status": "FEED_SYNC_FAILED", "reason": store_failure,
            "feed_generation": feed_generation,
            "feed_sync": {"synchronized": False, "reason": store_failure},
        }
    if store_generation <= 0 or effective_generation != store_generation:
        return {
            "status": "FEED_SYNC_FAILED",
            "reason": "CANDLE_STORE_ACTIVE_FEED_GENERATION_UNAVAILABLE_OR_MISMATCHED",
            "feed_generation": None,
            "feed_sync": {"synchronized": False, "reason": "CANDLE_STORE_ACTIVE_FEED_GENERATION_UNAVAILABLE_OR_MISMATCHED"},
        }
    rows = list(store_bundle.get("5m") or [])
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
            try:
                checked_at_epoch = float(cached.get("checked_at_epoch"))
                raw_age = observed_at.timestamp() - checked_at_epoch
                cache_timestamp_valid = (
                    math.isfinite(checked_at_epoch)
                    and math.isfinite(raw_age)
                    and raw_age >= -_MAX_FUTURE_CLOCK_SKEW_SECONDS
                )
            except (TypeError, ValueError, OverflowError):
                cache_timestamp_valid = False
                raw_age = None
            if cache_timestamp_valid:
                age = max(0.0, raw_age)
                if age <= 5.0:
                    cached_result = deepcopy(cached)
                    cached_result["five_minute_candles"] = rows
                    return cached_result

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
    try:
        bundle = strategy_candle_bundle(
            symbol, None, now=observed_at, include_volume_diagnostics=True,
            store_bundle=store_bundle
        )
    except Exception as exc:
        return {"status": "ERROR", "reason": "CANONICAL_FEED_SYNC_ERROR:" + type(exc).__name__}
    if not bundle.get("synchronized"):
        return {"status": "FEED_SYNC_FAILED", "reason": str(bundle.get("reason") or "UNKNOWN"),
                "feed_generation": bundle.get("feed_generation"), "feed_sync": bundle}
    try:
        bundle_generation = int(bundle.get("feed_generation") or 0)
    except (TypeError, ValueError, OverflowError):
        bundle_generation = 0
    if bundle_generation != store_generation:
        return {"status": "FEED_SYNC_FAILED",
                "reason": "CANDLE_STORE_AND_SOCKET_FEED_GENERATIONS_DIFFER",
                "feed_generation": bundle_generation, "feed_sync": bundle}
    local_session_date = epoch_ist_date(observed_at.timestamp())
    m15 = _completed(bundle.get("candles_15m"), 15, observed_at)
    live_5m_rows = [
        row for row in (bundle.get("candles_5m") or [])
        if epoch_ist_date(row.get("timestamp")) == local_session_date
        and row.get("source") == "LOCAL_1M_AGGREGATION"
        and row.get("all_constituents_socket_observed") is True
    ]
    live_15m_rows = [
        row for row in m15
        if epoch_ist_date(row.get("timestamp")) == local_session_date
        and row.get("source") == "LOCAL_5M_AGGREGATION"
        and row.get("all_constituents_socket_observed") is True
    ]
    fresh, age = _freshness(live_5m_rows, 5, observed_at, max_age_seconds)
    if not fresh:
        return {
            "status": "STALE",
            "reason": "CANONICAL_CURRENT_SESSION_5M_STALE_OR_UNAVAILABLE",
            "latest_timestamp": live_5m_rows[-1].get("timestamp") if live_5m_rows else None,
            "latest_age_seconds": age,
            "checked_at": observed_at.isoformat(),
            "feed_sync": bundle,
        }
    if not live_15m_rows:
        return {
            "status": "FIFTEEN_MINUTE_CONSTRUCTION_WAITING",
            "reason": "NO_CANONICAL_CURRENT_SESSION_15M_CANDLE",
            "feed_generation": bundle.get("feed_generation"),
            "latest_15m_timestamp": None,
            "feed_sync": bundle,
        }
    m15_fresh, m15_age = _freshness(live_15m_rows, 15, observed_at, 1200.0)
    if not m15_fresh:
        return {
            "status": "FIFTEEN_MINUTE_STALE",
            "reason": "CANONICAL_CURRENT_SESSION_15M_STALE",
            "feed_generation": bundle.get("feed_generation"),
            "latest_15m_timestamp": live_15m_rows[-1].get("timestamp"),
            "latest_15m_age_seconds": m15_age,
            "maximum_age_seconds": 1200.0,
            "feed_sync": bundle,
        }
    # Validate the merged current-session series so the boundary between
    # provider-history warm-up and socket-built candles cannot hide a gap.
    current_session_5m_rows = [
        row for row in (bundle.get("candles_5m") or [])
        if epoch_ist_date(row.get("timestamp")) == local_session_date
    ]
    current_session_15m_rows = [
        row for row in m15
        if epoch_ist_date(row.get("timestamp")) == local_session_date
    ]
    five_continuity = _observed_series_continuity(
        current_session_5m_rows, 5, require_session_open=True,
    )
    fifteen_continuity = _observed_series_continuity(
        current_session_15m_rows, 15, require_session_open=True,
    )
    if not five_continuity["valid"] or not fifteen_continuity["valid"]:
        return {
            "status": "CANDLE_GAP_UNRESOLVED",
            "reason": (
                "CURRENT_SESSION_CANDLE_GAPS_UNRESOLVED: "
                f"5m_missing={five_continuity.get('missing_intervals', 0)}; "
                f"15m_missing={fifteen_continuity.get('missing_intervals', 0)}"
            ),
            "feed_generation": bundle.get("feed_generation"),
            "five_minute_continuity": five_continuity,
            "fifteen_minute_continuity": fifteen_continuity,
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
        "five_minute_candles": rows,
        "feed_generation": bundle.get("feed_generation"),
        "latest_5m_timestamp": rows[-1].get("timestamp") if rows else None,
        "latest_5m_age_seconds": age,
        "five_minute_validation": validation,
        "current_session_validation": current_session_validation,
        "five_minute_fresh": fresh,
        "fifteen_minute_candles": m15,
        "fifteen_minute_fresh": m15_fresh,
        "fifteen_minute_age_seconds": m15_age,
        "five_minute_continuity": five_continuity,
        "fifteen_minute_continuity": fifteen_continuity,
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
    key = (symbol, latest, generation_key, fingerprint,
           expected_sessions_key)
    with _CACHE_LOCK:
        cached_prepared = deepcopy(prepared)
        cached_prepared.pop("five_minute_candles", None)
        _PREPARED[key] = cached_prepared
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
        "five_minute_continuity": deepcopy(result.get("five_minute_continuity") or {}),
        "fifteen_minute_continuity": deepcopy(result.get("fifteen_minute_continuity") or {}),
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



def _required_stage_statuses(row):
    """Resolve all eight required stages without treating missing evidence as a pass."""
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
        "historical_session_continuity": explicit(
            "historical_session_continuity",
            "PASS" if row.get("history_continuity_status") == "VALID"
            and row.get("rolling_seed_status") == "READY" else
            ("FAIL" if row.get("history_continuity_status") in {"INVALID", "UNRESOLVED_GAPS"}
             or row.get("rolling_seed_status") in {"INSUFFICIENT", "FAILED"} else "WAITING"),
        ),
        "rolling_indicator_history_seed": explicit(
            "rolling_indicator_history_seed",
            "PASS" if row.get("rolling_history_seed_status") == "READY"
            and row.get("rolling_sync_status") == "SYNCED"
            and row.get("rolling_indicator_status") == "READY" else
            ("FAIL" if row.get("rolling_history_seed_status") in {"INSUFFICIENT", "FAILED"}
             or row.get("rolling_indicator_status") in {"ERROR", "STORE_DEGRADED"} else "WAITING"),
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


def readiness_snapshot(expected_symbols, *, now_epoch=None, max_age_seconds=360.0, active_feed_generation=None):
    """Return cached scanner preparation only; never perform market-data work.
    A cached READY row is valid only for the currently active feed generation.
    """
    import time

    now = time.time() if now_epoch is None else float(now_epoch)
    with _CACHE_LOCK:
        cached = {key: deepcopy(value) for key, value in _LATEST_PREPARATION.items()}
    # Reconcile upstream snapshots at read time so readiness updates when
    # preload or rolling-indicator work completes after scanner preparation.
    try:
        from services.scanner_history_preload import snapshot as history_snapshot
        history_symbols = history_snapshot().get("symbols") or {}
    except Exception:
        history_symbols = {}
    try:
        from services.rolling_indicators import snapshot as rolling_snapshot
        rolling_symbols = rolling_snapshot().get("symbols") or {}
    except Exception:
        rolling_symbols = {}
    rows = {}
    ready = []
    failures = {}
    for symbol in expected_symbols or ():
        key = str(symbol)
        row = cached.get(key)
        if row is None:
            rows[key] = {
                "symbol": key, "status": "NOT_EVALUATED",
                "reason": "WAITING_FOR_CANDLE_STORE_COVERAGE",
                "checked_at": None, "age_seconds": None,
                "preparation_source": "READ_ONLY_CANDLE_STORE",
                "stages": {},
            }
            failures[key] = "WAITING_FOR_CANDLE_STORE_COVERAGE"
            continue
        age = None
        future_timestamp = False
        invalid_timestamp = False
        try:
            checked_at_epoch = float(row["checked_at_epoch"])
            if not math.isfinite(checked_at_epoch):
                invalid_timestamp = True
            else:
                raw_age = now - checked_at_epoch
                future_timestamp = raw_age < -_MAX_FUTURE_CLOCK_SKEW_SECONDS
                age = 0.0 if raw_age < 0 and not future_timestamp else raw_age
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid_timestamp = True
        item = {**row, "age_seconds": round(age, 2) if age is not None else None}
        history_row = history_symbols.get(key) or {}
        rolling_row = rolling_symbols.get(key) or {}
        history_seed_status = str(history_row.get("rolling_seed_status") or "WAITING").upper()
        history_continuity_status = str(history_row.get("intraday_history_continuity_status") or "NOT_CHECKED").upper()
        if history_seed_status == "READY" and history_continuity_status == "VALID":
            history_stage = {"status": "PASS", "reason": "HISTORICAL_SESSION_CONTINUITY_AND_ROLLING_SEED_VALID"}
        elif history_seed_status in {"FAILED", "INSUFFICIENT"} or history_continuity_status in {"INVALID", "UNRESOLVED_GAPS"}:
            history_stage = {
                "status": "FAIL",
                "reason": str(history_row.get("rolling_seed_error")
                              or history_row.get("intraday_history_continuity_error")
                              or "HISTORICAL_SESSION_CONTINUITY_OR_ROLLING_SEED_FAILED"),
                "rolling_seed_status": history_seed_status,
                "history_continuity_status": history_continuity_status,
            }
        else:
            history_stage = {
                "status": "WAITING",
                "reason": str(history_row.get("rolling_seed_error")
                              or "WAITING_FOR_HISTORICAL_SESSION_VALIDATION"),
                "rolling_seed_status": history_seed_status,
                "history_continuity_status": history_continuity_status,
            }
        rolling_history_seed_status = str(rolling_row.get("history_seed_status") or "WAITING").upper()
        rolling_indicator_status = str(rolling_row.get("status") or "WAITING").upper()
        rolling_sync_status = str(rolling_row.get("rolling_sync_status") or "NOT_PROCESSED").upper()
        if (
            rolling_history_seed_status == "READY"
            and rolling_indicator_status == "READY"
            and rolling_sync_status == "SYNCED"
        ):
            rolling_stage = {"status": "PASS", "reason": "ROLLING_INDICATORS_READY_AND_SYNCHRONIZED"}
        elif rolling_history_seed_status in {"FAILED", "INSUFFICIENT"} or rolling_indicator_status in {"ERROR", "STORE_DEGRADED"}:
            rolling_stage = {
                "status": "FAIL",
                "reason": str(rolling_row.get("history_seed_error")
                              or rolling_row.get("readiness_reason")
                              or rolling_row.get("last_error")
                              or "ROLLING_INDICATOR_HISTORY_SEED_FAILED"),
                "history_seed_status": rolling_history_seed_status,
                "rolling_indicator_status": rolling_indicator_status,
                "rolling_sync_status": rolling_sync_status,
            }
        else:
            rolling_stage = {
                "status": "WAITING",
                "reason": str(rolling_row.get("readiness_reason")
                              or "WAITING_FOR_SYNCHRONIZED_ROLLING_INDICATORS"),
                "history_seed_status": rolling_history_seed_status,
                "rolling_indicator_status": rolling_indicator_status,
                "rolling_sync_status": rolling_sync_status,
            }
        item["history_continuity_status"] = history_continuity_status
        item["rolling_seed_status"] = history_seed_status
        item["rolling_history_seed_status"] = rolling_history_seed_status
        item["rolling_indicator_status"] = rolling_indicator_status
        item["rolling_sync_status"] = rolling_sync_status
        item.setdefault("stages", {})
        item["stages"]["historical_session_continuity"] = history_stage
        item["stages"]["rolling_indicator_history_seed"] = rolling_stage
        try:
            row_generation = int(row.get("feed_generation") or 0)
            current_generation = int(active_feed_generation or 0)
        except (TypeError, ValueError, OverflowError):
            row_generation = 0
            current_generation = 0
        generation_unavailable = active_feed_generation is not None and current_generation <= 0
        generation_mismatch = current_generation > 0 and row_generation != current_generation
        if generation_unavailable:
            item["status"] = "STALE"
            item["reason"] = "ACTIVE_FEED_GENERATION_UNAVAILABLE"
        elif generation_mismatch:
            item["status"] = "STALE"
            item["reason"] = "PREPARATION_FEED_GENERATION_MISMATCH"
        elif invalid_timestamp:
            item["status"] = "STALE"
            item["reason"] = "PREPARATION_TIMESTAMP_INVALID"
        elif future_timestamp:
            item["status"] = "STALE"
            item["reason"] = "PREPARATION_TIMESTAMP_IN_FUTURE"
        elif age is None or age > float(max_age_seconds):
            item["status"] = "STALE"
            item["reason"] = "PREPARATION_SNAPSHOT_STALE"
        stage_failures = _required_stage_failures(item)
        is_fresh = (
            age is not None
            and age <= float(max_age_seconds)
            and not invalid_timestamp
            and not future_timestamp
            and not generation_mismatch
            and not generation_unavailable
        )
        is_ready = (
            item.get("status") == "READY"
            and not stage_failures
            and is_fresh
        )
        if is_ready:
            ready.append(key)
        else:
            if item.get("status") == "READY" and stage_failures:
                item["status"] = "NOT_READY"
            if generation_unavailable:
                reason = "ACTIVE_FEED_GENERATION_UNAVAILABLE"
            elif generation_mismatch:
                reason = "PREPARATION_FEED_GENERATION_MISMATCH"
            elif invalid_timestamp:
                reason = "PREPARATION_TIMESTAMP_INVALID"
            elif future_timestamp:
                reason = "PREPARATION_TIMESTAMP_IN_FUTURE"
            elif not is_fresh:
                reason = "PREPARATION_SNAPSHOT_STALE"
            elif item.get("status") != "READY" and item.get("reason"):
                reason = str(item.get("reason"))
                if stage_failures:
                    reason += "; " + "; ".join(stage_failures[:4])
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
            and row.get("status") == "READY"
            and row.get("age_seconds") is not None
            and math.isfinite(float(row.get("age_seconds")))
            and 0.0 <= float(row.get("age_seconds")) <= float(max_age_seconds)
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
    # This is a per-symbol outcome summary, not an aggregate entry gate.
    # A READY preparation result is produced only after its own required
    # checks pass; failures for other symbols must not downgrade it.
    ready = [symbol for symbol, row in rows.items()
             if row.get("status") == "READY"]
    volume_ready = [
        symbol for symbol in ready
        if rows[symbol].get("current_session_cumulative_volume_valid") is True
    ]
    reasons = {}
    for symbol, row in rows.items():
        if row.get("status") == "READY":
            continue
        reason = row.get("reason") or row.get("status") or "PREPARATION_UNAVAILABLE"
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
