"""Independent candle quality classification for the market-data pipeline.

This module reports price, volume, coverage, freshness and provenance separately.
It is observational: it never creates candles or grants trade entry.
"""
from __future__ import annotations

import math


def _finite_number(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def confirmed_recovery_candidates(provider_timestamps, local_timestamps, attempted_timestamps=()):
    """Return only provider-confirmed intervals absent locally and not already attempted."""
    def normalized(values):
        result = set()
        for value in values:
            if isinstance(value, bool):
                raise ValueError("candle timestamps must be whole epoch seconds")
            number = float(value)
            if not math.isfinite(number) or not number.is_integer():
                raise ValueError("candle timestamps must be whole epoch seconds")
            result.add(int(number))
        return result

    provider = normalized(provider_timestamps)
    local = normalized(local_timestamps)
    attempted = normalized(attempted_timestamps)
    return sorted(provider - local - attempted)


def classify_interval_gap(*, no_trade_confirmed=False, known_feed_loss=False):
    """An absent candle alone proves neither no-trade nor feed loss."""
    if no_trade_confirmed is True:
        return "NO_TRADE_CONFIRMED"
    if known_feed_loss is True:
        return "MISSING_UNRESOLVED"
    return "UNOBSERVED_UNCONFIRMED"


def classify_candle(row, timeframe_minutes, *, now_epoch, is_index=False,
                    max_age_seconds=None):
    """Classify a candle without coupling price validity to volume confidence."""
    if (
        not isinstance(row, dict)
        or isinstance(timeframe_minutes, bool)
        or not isinstance(timeframe_minutes, int)
        or timeframe_minutes not in (1, 5, 15)
    ):
        return {
            "price_quality": "UNKNOWN", "volume_quality": "UNKNOWN",
            "coverage_status": "UNKNOWN", "freshness": "UNKNOWN",
            "source_provenance": "UNKNOWN", "price_only_usable": False,
            "strategy_eligible": False, "reasons": ["CANDLE_OR_TIMEFRAME_UNAVAILABLE"],
        }

    reasons = []
    interval = int(timeframe_minutes) * 60
    try:
        raw_stamp = row["timestamp"]
        if isinstance(raw_stamp, bool):
            raise ValueError("boolean candle timestamp")
        numeric_stamp = float(raw_stamp)
        if not math.isfinite(numeric_stamp) or not numeric_stamp.is_integer():
            raise ValueError("candle timestamp must be whole epoch seconds")
        stamp = int(numeric_stamp)
        aligned = stamp % interval == 0
    except (KeyError, TypeError, ValueError, OverflowError):
        stamp, aligned = None, False
    if not aligned:
        reasons.append("TIMESTAMP_MISSING_OR_MISALIGNED")

    prices = [_finite_number(row.get(key)) for key in ("open", "high", "low", "close")]
    if any(value is None or value <= 0 for value in prices):
        price_quality = "INVALID"
        reasons.append("OHLC_MISSING_OR_NON_POSITIVE")
    else:
        op, high, low, close = prices
        if high < max(op, close, low) or low > min(op, close, high):
            price_quality = "INVALID"
            reasons.append("OHLC_RELATIONSHIP_INVALID")
        else:
            price_quality = "VALID"

    try:
        expected = int(row.get("expected_constituent_count") or timeframe_minutes)
        count = int(row.get("constituent_count") or (1 if timeframe_minutes == 1 else 0))
    except (TypeError, ValueError, OverflowError):
        expected, count = timeframe_minutes, 0
    diagnostics = row.get("constituent_diagnostics")
    exact_constituents = count == expected
    if isinstance(diagnostics, (list, tuple)) and timeframe_minutes > 1:
        try:
            actual = sorted(int(item["timestamp"]) for item in diagnostics if isinstance(item, dict))
            if len(actual) == expected and stamp is not None:
                exact = list(range(stamp, stamp + interval, 60))
                exact_constituents = exact_constituents and actual == exact
        except (KeyError, TypeError, ValueError, OverflowError):
            exact_constituents = False
    clock_complete = stamp is not None and aligned and stamp + interval <= float(now_epoch)
    provider_history = (
        row.get("store_ingest_source") == "FYERS_HISTORY_BOOTSTRAP"
        or str(row.get("source") or "").startswith("FYERS_HISTORY")
    )
    if timeframe_minutes == 1:
        coverage_complete = clock_complete and count >= 1
    elif provider_history:
        # A validated provider OHLCV bar is a complete historical candle in
        # its own right; it must not pretend to contain socket constituents.
        coverage_complete = clock_complete and row.get("complete") is True
    else:
        coverage_complete = clock_complete and row.get("complete") is True and exact_constituents
    coverage_status = "COMPLETE" if coverage_complete else ("PARTIAL" if count > 0 else "UNKNOWN")
    if not coverage_complete:
        reasons.append("CONSTITUENT_COVERAGE_INCOMPLETE")

    source = str(row.get("source") or "")
    try:
        ticks = int(row.get("ticks") or 0)
        socket_count = row.get("socket_observed_constituent_count")
        history_count = int(row.get("history_constituent_count") or 0)
    except (TypeError, ValueError, OverflowError):
        ticks, socket_count, history_count = 0, 0, 0
    if timeframe_minutes == 1:
        socket_observed = source == "FYERS_SOCKET_1M" and ticks > 0
        socket_partial = socket_observed
        history_count = 1 if source == "FYERS_HISTORY_BOOTSTRAP_1M" else 0
    else:
        socket_observed = (
            row.get("all_constituents_socket_observed") is True
            or (isinstance(socket_count, int) and socket_count == expected)
        )
        socket_partial = isinstance(socket_count, int) and socket_count > 0
    if row.get("no_trade_confirmed") is True:
        provenance = "NO_TRADE_CONFIRMED"
    elif socket_observed:
        provenance = "OBSERVED"
    elif socket_partial and history_count > 0:
        provenance = "MIXED_OR_UNVERIFIED"
    elif socket_partial:
        provenance = "MIXED_OR_UNVERIFIED"
    elif history_count > 0 or source.startswith("FYERS_HISTORY"):
        provenance = "HISTORICAL_RECOVERED"
    elif source == "LOCAL_1M_AGGREGATION":
        provenance = "MIXED_OR_UNVERIFIED"
    else:
        provenance = "UNKNOWN"

    volume = _finite_number(row.get("volume"))
    invalidated = row.get("volume_integrity_invalidated") is True
    if is_index or row.get("volume_source") == "NOT_APPLICABLE_INDEX_NO_VOLUME":
        volume_quality = "NOT_APPLICABLE"
    elif volume is None or volume < 0:
        volume_quality = "UNKNOWN"
        reasons.append("VOLUME_VALUE_INVALID")
    elif invalidated:
        volume_quality = "UNKNOWN"
        reasons.append("VOLUME_INTEGRITY_INVALIDATED")
    elif row.get("volume_baseline_valid") is True:
        volume_quality = "VERIFIED"
    elif volume is not None and volume > 0:
        volume_quality = "PARTIAL"
        reasons.append("VOLUME_BASELINE_UNVERIFIED")
    else:
        volume_quality = "UNKNOWN"
        reasons.append("VOLUME_BASELINE_UNKNOWN")

    if not clock_complete:
        freshness, age = "FORMING", None
    else:
        age = float(now_epoch) - (stamp + interval)
        allowed_age = float(max_age_seconds if max_age_seconds is not None else interval * 2)
        if age < 0:
            freshness = "FUTURE"
        elif age > allowed_age:
            freshness = "STALE"
            reasons.append("CANDLE_STALE")
        else:
            freshness = "FRESH"

    price_only_usable = (
        price_quality == "VALID" and aligned and coverage_status == "COMPLETE"
        and freshness == "FRESH" and provenance in ("OBSERVED", "HISTORICAL_RECOVERED")
    )
    strategy_eligible = (
        price_only_usable and provenance == "OBSERVED"
        and volume_quality in ("VERIFIED", "NOT_APPLICABLE") and not invalidated
    )
    return {
        "price_quality": price_quality, "volume_quality": volume_quality,
        "coverage_status": coverage_status, "freshness": freshness,
        "freshness_age_seconds": round(age, 3) if age is not None else None,
        "source_provenance": provenance, "price_only_usable": price_only_usable,
        "strategy_eligible": strategy_eligible,
        "reasons": list(dict.fromkeys(reasons)),
    }
