"""Point-in-time historical market regime reconstruction.

This module is historical-only. It reuses the live regime's pure calculation
function but never reads or writes live quote stores, database state, locks,
scanner state, or the persisted live regime guard.
"""
from collections import deque
from copy import deepcopy
from decimal import Decimal
from datetime import datetime
import hashlib
import inspect
from pathlib import Path

from core.time_utils import IST, normalize_epoch_seconds, epoch_ist_date
from services.exchange_calendar import ensure_nse_calendar_years, nse_session_schedule, previous_nse_session
from services.historical_candle_continuity import is_next_historical_bar
from services.historical_indicator_state import HistoricalIndicatorState
from services.market_context import market_regime
from services.strategy_engine import aggregate_15m, ema, vwap
from services.historical_replay_policy import (
    MINIMUM_BREADTH_OBSERVATIONS, HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT,
    HISTORICAL_MINIMUM_DI_DOMINANCE_PCT, FIFTEEN_MINUTE_INTERVAL_SECONDS,
    FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS, REGIME_CONFIRMATION_BARS,
    HISTORICAL_INDEX_MINIMUM_ADX_5M, HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS,
    HISTORICAL_INDEX_ATR_SMA_LOOKBACK, HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE,
    HISTORICAL_INDEX_MINIMUM_ER10, HISTORICAL_INDEX_MAX_VWAP_CROSSES,
    HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES,
)

_ALLOWED_ENTRY_REGIMES = {
    "STRONG_BULLISH", "WEAK_BULLISH", "STRONG_BEARISH", "WEAK_BEARISH",
}


def _historical_regime_source_fingerprint():
    """Invalidate cached timelines when any calculation dependency changes."""
    source_objects = (
        market_regime, HistoricalIndicatorState, aggregate_15m,
        is_next_historical_bar, nse_session_schedule,
        normalize_epoch_seconds, epoch_ist_date,
    )
    source_paths = {Path(__file__).resolve()}
    for source_object in source_objects:
        try:
            source_path = inspect.getsourcefile(source_object)
            if source_path:
                source_paths.add(Path(source_path).resolve())
        except (TypeError, OSError):
            continue
    digest = hashlib.sha256()
    try:
        for source_path in sorted(source_paths, key=lambda item: str(item)):
            digest.update(str(source_path.name).encode("utf-8"))
            digest.update(source_path.read_bytes())
    except OSError:
        # The explicit algorithm version remains a safe manual invalidation
        # mechanism if source files are unavailable in a packaged runtime.
        return "SOURCE_FINGERPRINT_UNAVAILABLE"
    return digest.hexdigest()


def _assert_unique_timestamps(rows, label):
    """Reject ambiguous duplicate bars before timestamp-keyed replay lookups."""
    seen = set()
    duplicates = set()
    for row in rows or []:
        timestamp = normalize_epoch_seconds(row["timestamp"])
        if timestamp in seen:
            duplicates.add(timestamp)
        seen.add(timestamp)
    if duplicates:
        sample = sorted(duplicates)[:10]
        raise ValueError(
            f"DUPLICATE_HISTORICAL_{label}_TIMESTAMPS: "
            f"{len(duplicates)} duplicated timestamps; sample={sample}"
        )



def _valid_historical_ohlcv_row(row):
    """Validate one historical OHLCV row without allocating a validator report."""
    try:
        values = {
            key: Decimal(str(row[key]))
            for key in ("open", "high", "low", "close", "volume")
        }
        if not all(value.is_finite() for value in values.values()):
            return False
        open_price = values["open"]
        high = values["high"]
        low = values["low"]
        close = values["close"]
        volume = values["volume"]
        if min(open_price, high, low, close) <= 0 or volume < 0:
            return False
        if high < max(open_price, low, close) or low > min(open_price, high, close):
            return False
        return True
    except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
        return False


def _efficiency_ratio(rows, period=10):
    """Kaufman-style directional efficiency ratio from completed OHLC closes."""
    if len(rows) < period + 1:
        return None
    closes = [Decimal(str(row["close"])) for row in rows[-(period + 1):]]
    path = sum((abs(right - left) for left, right in zip(closes, closes[1:])), Decimal(0))
    return abs(closes[-1] - closes[0]) / path if path > 0 else Decimal(0)


def _index_stage2_evidence(index_5m_prefix, index_15m_prefix, index_5m_state):
    """Reconstruct the adaptive NIFTY 5m/15m filter from completed bars only."""
    evidence = {
        "status": "UNAVAILABLE",
        "failures": [],
        "index_close_5m": None,
        "index_vwap_5m": None,
        "index_adx14_5m": None,
        "index_atr14_5m": None,
        "index_atr14_sma50_5m": None,
        "index_atr14_required_floor_5m": None,
        "index_er10_5m": None,
        "index_vwap_crosses_since_0945": None,
        "index_ema20_15m": None,
        "index_ema50_15m": None,
    }
    failures = evidence["failures"]
    if not index_5m_prefix:
        failures.append("NIFTY_5M_STAGE2_HISTORY_UNAVAILABLE")
        return evidence
    close = Decimal(str(index_5m_prefix[-1]["close"]))
    session_vwap = index_5m_state.vwap
    evidence["index_close_5m"] = str(close)
    evidence["index_vwap_5m"] = str(session_vwap) if session_vwap is not None else None
    if session_vwap is None:
        failures.append("NIFTY_5M_VWAP_UNAVAILABLE")
    elif close == session_vwap:
        failures.append("NIFTY_CLOSE_AT_VWAP")
    elif close < session_vwap:
        evidence["vwap_direction"] = "BELOW"
    else:
        evidence["vwap_direction"] = "ABOVE"

    adx_value = index_5m_state.adx_5m.value
    evidence["index_adx14_5m"] = str(adx_value) if adx_value is not None else None
    if adx_value is None:
        failures.append("NIFTY_5M_ADX14_UNAVAILABLE")
    elif adx_value < HISTORICAL_INDEX_MINIMUM_ADX_5M:
        failures.append("NIFTY_5M_ADX14_BELOW_20")

    atr_value = index_5m_state.atr
    atr_samples = list(index_5m_state.atr_sample)
    atr_average = (
        sum(atr_samples[-HISTORICAL_INDEX_ATR_SMA_LOOKBACK:], Decimal(0))
        / Decimal(HISTORICAL_INDEX_ATR_SMA_LOOKBACK)
        if len(atr_samples) >= HISTORICAL_INDEX_ATR_SMA_LOOKBACK else None
    )
    atr_floor = (
        max(HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS,
            HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE * atr_average)
        if atr_average is not None else None
    )
    evidence["index_atr14_5m"] = str(atr_value) if atr_value is not None else None
    evidence["index_atr14_sma50_5m"] = str(atr_average) if atr_average is not None else None
    evidence["index_atr14_required_floor_5m"] = str(atr_floor) if atr_floor is not None else None
    if atr_value is None:
        failures.append("NIFTY_5M_ATR14_UNAVAILABLE")
    elif atr_floor is None:
        failures.append("NIFTY_5M_ATR14_SMA50_UNAVAILABLE")
    elif atr_value < atr_floor:
        failures.append("NIFTY_5M_ATR14_BELOW_ADAPTIVE_FLOOR")

    er = _efficiency_ratio(index_5m_prefix, 10)
    evidence["index_er10_5m"] = str(er) if er is not None else None
    if er is None:
        failures.append("NIFTY_5M_ER10_UNAVAILABLE")
    elif er < HISTORICAL_INDEX_MINIMUM_ER10:
        failures.append("NIFTY_5M_ER10_BELOW_0_35")

    session_date = epoch_ist_date(index_5m_prefix[-1]["timestamp"])
    session_rows = [row for row in index_5m_prefix
                    if epoch_ist_date(row["timestamp"]) == session_date]
    session_vwaps = vwap(session_rows)
    crosses = 0
    prior_sign = None
    for row, row_vwap in zip(session_rows, session_vwaps):
        local = datetime.fromtimestamp(
            normalize_epoch_seconds(row["timestamp"]), IST
        ).time().replace(tzinfo=None)
        minute = local.hour * 60 + local.minute
        if minute < HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES or row_vwap is None:
            continue
        delta = Decimal(str(row["close"])) - row_vwap
        sign = 1 if delta > 0 else (-1 if delta < 0 else 0)
        if sign and prior_sign and sign != prior_sign:
            crosses += 1
        if sign:
            prior_sign = sign
    evidence["index_vwap_crosses_since_0945"] = crosses
    if crosses > HISTORICAL_INDEX_MAX_VWAP_CROSSES:
        failures.append("NIFTY_VWAP_CROSSES_SINCE_0945_ABOVE_3")

    closes_15m = [Decimal(str(row["close"])) for row in index_15m_prefix]
    ema20_values = ema(closes_15m, 20)
    ema50_values = ema(closes_15m, 50)
    ema20_value = ema20_values[-1] if ema20_values else None
    ema50_value = ema50_values[-1] if ema50_values else None
    evidence["index_ema20_15m"] = str(ema20_value) if ema20_value is not None else None
    evidence["index_ema50_15m"] = str(ema50_value) if ema50_value is not None else None
    if ema20_value is None or ema50_value is None:
        failures.append("NIFTY_15M_EMA20_EMA50_UNAVAILABLE")
    elif ema20_value == ema50_value:
        failures.append("NIFTY_15M_EMA20_EQUALS_EMA50")
    evidence["status"] = "PASS" if not failures else "BLOCKED"
    return evidence

def _apply_historical_regime_quality_gates(
    raw, *, index_evidence, index_adx_history, session_breadth_pct,
    breadth_coverage_pct, breadth_expected_symbols, breadth_minimum_observations,
    index_stage2_evidence,
):
    """Apply replay-only market quality checks without changing the shared live classifier."""
    result = dict(raw or {})
    base_regime = str(result.get("regime") or "UNKNOWN").upper()
    result["base_classifier_regime"] = base_regime
    ema_previous = index_evidence.get("ema20_previous")
    ema_current = index_evidence.get("ema20")
    adx_values = list(index_adx_history or [])[-3:]
    result["index_ema20_previous_15m"] = str(ema_previous) if ema_previous is not None else None
    result["index_ema20_current_15m"] = str(ema_current) if ema_current is not None else None
    result["index_adx14_last_three_15m"] = [str(value) for value in adx_values]
    result["index_adx14_consecutive_decline"] = (
        len(adx_values) == 3 and adx_values[0] > adx_values[1] > adx_values[2]
    )
    result["session_breadth_pct"] = (
        str(session_breadth_pct) if session_breadth_pct is not None else None
    )
    result["breadth_coverage_pct"] = str(breadth_coverage_pct)
    result["breadth_expected_symbols"] = int(breadth_expected_symbols)
    result["breadth_minimum_observations"] = int(breadth_minimum_observations)

    bullish = base_regime in {"STRONG_BULLISH", "WEAK_BULLISH"}
    bearish = base_regime in {"STRONG_BEARISH", "WEAK_BEARISH"}
    failures = []
    stage2 = dict(index_stage2_evidence or {})
    result["adaptive_index_regime_filter"] = stage2
    if bullish or bearish:
        failures.extend(list(stage2.get("failures") or []))
        direction = "BULLISH" if bullish else "BEARISH"
        vwap_direction = stage2.get("vwap_direction")
        if vwap_direction is None:
            if "NIFTY_5M_VWAP_UNAVAILABLE" not in failures:
                failures.append("NIFTY_5M_VWAP_DIRECTION_UNAVAILABLE")
        elif (bullish and vwap_direction != "ABOVE") or (bearish and vwap_direction != "BELOW"):
            failures.append("NIFTY_5M_VWAP_DIRECTION_MISMATCH")
        ema20_15m = stage2.get("index_ema20_15m")
        ema50_15m = stage2.get("index_ema50_15m")
        try:
            ema20_15m = Decimal(str(ema20_15m))
            ema50_15m = Decimal(str(ema50_15m))
        except (TypeError, ValueError, ArithmeticError):
            ema20_15m = ema50_15m = None
        if ema20_15m is not None and ema50_15m is not None:
            if (bullish and ema20_15m <= ema50_15m) or (bearish and ema20_15m >= ema50_15m):
                failures.append("NIFTY_15M_EMA20_EMA50_DIRECTION_MISMATCH")
        try:
            price = Decimal(str(result["last_completed_close"]))
            ema_value = Decimal(str(result["index_ema20_15m"]))
            previous_ema = Decimal(str(ema_previous))
            current_ema = Decimal(str(ema_current))
            plus_di = Decimal(str(result["plus_di14"]))
            minus_di = Decimal(str(result["minus_di14"]))
            total_di = plus_di + minus_di
            di_dominance = (
                abs(plus_di - minus_di) / total_di * Decimal(100)
                if total_di > 0 else None
            )
        except (KeyError, TypeError, ValueError, ArithmeticError):
            price = ema_value = previous_ema = current_ema = None
            plus_di = minus_di = total_di = di_dominance = None

        result["index_price_vs_ema20_15m"] = (
            "ABOVE" if price is not None and ema_value is not None and price > ema_value
            else "BELOW_OR_AT" if price is not None and ema_value is not None else "UNAVAILABLE"
        )
        result["directional_di_dominance_pct"] = (
            str(di_dominance) if di_dominance is not None else None
        )
        if price is None or ema_value is None:
            failures.append("NIFTY_EMA20_PRICE_POSITION_UNAVAILABLE")
        elif bullish and price <= ema_value:
            failures.append("NIFTY_NOT_ABOVE_15M_EMA20")
        elif bearish and price >= ema_value:
            failures.append("NIFTY_NOT_BELOW_15M_EMA20")

        if previous_ema is None or current_ema is None:
            failures.append("NIFTY_EMA20_SLOPE_EVIDENCE_UNAVAILABLE")
        elif bullish and current_ema <= previous_ema:
            failures.append("NIFTY_15M_EMA20_NOT_STRICTLY_RISING")
        elif bearish and current_ema >= previous_ema:
            failures.append("NIFTY_15M_EMA20_NOT_STRICTLY_FALLING")

        if di_dominance is None:
            failures.append("NIFTY_DI_DOMINANCE_UNAVAILABLE")
        elif di_dominance < HISTORICAL_MINIMUM_DI_DOMINANCE_PCT:
            failures.append("NIFTY_DI_DIRECTIONAL_SEPARATION_BELOW_MINIMUM")
        elif bullish and plus_di <= minus_di:
            failures.append("NIFTY_PLUS_DI_NOT_ABOVE_MINUS_DI")
        elif bearish and minus_di <= plus_di:
            failures.append("NIFTY_MINUS_DI_NOT_ABOVE_PLUS_DI")

        if len(adx_values) < 3:
            failures.append("INDEX_ADX_TREND_HISTORY_UNAVAILABLE")
        elif adx_values[0] > adx_values[1] > adx_values[2]:
            failures.append("INDEX_ADX_CONSECUTIVE_DECLINE")

        if session_breadth_pct is None:
            failures.append("SESSION_OPEN_BREADTH_UNAVAILABLE")
        elif base_regime == "STRONG_BULLISH" and session_breadth_pct < Decimal("53"):
            failures.append("SESSION_OPEN_BREADTH_BELOW_STRONG_BULLISH_THRESHOLD")
        elif base_regime == "WEAK_BULLISH" and session_breadth_pct < Decimal("50"):
            failures.append("SESSION_OPEN_BREADTH_BELOW_WEAK_BULLISH_THRESHOLD")
        elif base_regime == "STRONG_BEARISH" and session_breadth_pct > Decimal("47"):
            failures.append("SESSION_OPEN_BREADTH_ABOVE_STRONG_BEARISH_THRESHOLD")
        elif base_regime == "WEAK_BEARISH" and session_breadth_pct >= Decimal("50"):
            failures.append("SESSION_OPEN_BREADTH_ABOVE_WEAK_BEARISH_THRESHOLD")

    result["market_regime_quality_failures"] = failures
    result["market_regime_quality_gate"] = "BLOCKED" if failures else (
        "PASS" if bullish or bearish else "NOT_APPLICABLE"
    )
    if failures:
        existing = list(result.get("classification_reasons") or [])
        existing.extend(reason for reason in failures if reason not in existing)
        result["regime"] = "SIDEWAYS"
        result["entries_allowed"] = False
        result["reason"] = "HISTORICAL_MARKET_REGIME_QUALITY_GATE"
        result["classification_reasons"] = existing
        result["block_reasons"] = list(existing)
    return result


def build_historical_regime_timeline(
    candles_by_symbol, daily_by_symbol, index_5m, vix_5m, *,
    holidays=None, special_sessions=None, calendar_years=None,
    progress_callback=None,
):
    """Build regime and two-distinct-15m-bar confirmation at each 5m close.

    Breadth is reconstructed from each symbol's completed 5m close versus its
    last completed prior-session daily close. The denominator includes every
    symbol with both observations, including unchanged symbols. This is a
    documented OHLC proxy for live quote breadth, not a historical quote feed.
    """
    input_calendar_years = set()

    def emit_progress(phase, processed, total):
        if progress_callback and (processed == 1 or processed == total or processed % 500 == 0):
            progress_callback({
                "progress_phase": phase,
                "progress_processed": processed,
                "progress_total": total,
            })

    # The normal replay caller has already scanned these inputs to establish
    # verified calendar coverage. Avoid a second full pass over all 50-symbol
    # collections. Keep the scan for standalone calls that must discover years.
    if holidays is None and special_sessions is None and calendar_years is None:
        input_collections = [
            *(candles_by_symbol or {}).values(),
            *(daily_by_symbol or {}).values(),
            index_5m or [], vix_5m or [],
        ]
        input_total = sum(len(rows or []) for rows in input_collections)
        input_processed = 0
        for rows in input_collections:
            for row in rows or []:
                input_processed += 1
                try:
                    input_calendar_years.add(epoch_ist_date(row["timestamp"]).year)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    pass
                emit_progress("TIMELINE_INPUT_SCAN", input_processed, input_total)
        if progress_callback and input_total == 0:
            emit_progress("TIMELINE_INPUT_SCAN", 0, 0)

    validation_total = (
        len(index_5m or []) + len(vix_5m or [])
        + sum(len(rows or []) for rows in (candles_by_symbol or {}).values())
        + sum(len(rows or []) for rows in (daily_by_symbol or {}).values())
    )
    validation_processed = 0

    def advance_validation():
        nonlocal validation_processed
        validation_processed += 1
        emit_progress("TIMELINE_INPUT_VALIDATION", validation_processed, validation_total)

    if holidays is None and special_sessions is None and calendar_years is None:
        calendar = ensure_nse_calendar_years(input_calendar_years)
        if not calendar.get("available"):
            raise RuntimeError(
                str(calendar.get("reason") or "VERIFIED_NSE_HOLIDAY_CALENDAR_UNAVAILABLE")
            )
        holidays = calendar.get("holidays") or set()
        special_sessions = calendar.get("special_sessions") or {}
        calendar_years = calendar.get("calendar_years") or []
    elif calendar_years is None or holidays is None or special_sessions is None:
        raise ValueError(
            "EXPLICIT_HISTORICAL_CALENDAR_REQUIRES_HOLIDAYS_SPECIAL_SESSIONS_AND_VERIFIED_YEARS"
        )

    verified_years = {
        int(year) for year in (calendar_years or [])
        if not isinstance(year, bool)
    }
    if not verified_years:
        raise ValueError("HISTORICAL_CALENDAR_HAS_NO_VERIFIED_YEAR_COVERAGE")

    # Reuse the shared historical regime timeline only when every source row,
    # verified calendar input and regime-policy value matches the stored key.
    from services.historical_regime_cache import (
        build_regime_cache_key, load_regime_timeline, save_regime_timeline,
    )
    regime_policy_signature = {
        "minimum_breadth_observations": MINIMUM_BREADTH_OBSERVATIONS,
        "minimum_breadth_coverage_pct": str(HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT),
        "minimum_di_dominance_pct": str(HISTORICAL_MINIMUM_DI_DOMINANCE_PCT),
        "fifteen_minute_interval_seconds": FIFTEEN_MINUTE_INTERVAL_SECONDS,
        "fifteen_minute_completion_offset_seconds": FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS,
        "regime_confirmation_bars": REGIME_CONFIRMATION_BARS,
        "index_minimum_adx_5m": str(HISTORICAL_INDEX_MINIMUM_ADX_5M),
        "index_minimum_atr_5m_points": str(HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS),
        "index_atr_sma_lookback": HISTORICAL_INDEX_ATR_SMA_LOOKBACK,
        "index_atr_adaptive_multiple": str(HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE),
        "index_minimum_er10": str(HISTORICAL_INDEX_MINIMUM_ER10),
        "index_max_vwap_crosses": HISTORICAL_INDEX_MAX_VWAP_CROSSES,
        "index_vwap_cross_start_minutes": HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES,
        "source_fingerprint": _historical_regime_source_fingerprint(),
    }
    try:
        regime_cache_key = build_regime_cache_key(
            candles_by_symbol, daily_by_symbol, index_5m, vix_5m,
            holidays=holidays, special_sessions=special_sessions,
            calendar_years=verified_years,
            policy_signature=regime_policy_signature,
        )
    except Exception:
        # Fingerprinting is an optimization; malformed inputs must still reach
        # the normal historical validation path rather than failing the replay.
        regime_cache_key = None
    cached_regime = (
        load_regime_timeline(regime_cache_key) if regime_cache_key else None
    )
    if cached_regime is not None:
        cached_diagnostics = cached_regime["diagnostics"]
        cached_diagnostics["cache"] = {
            "status": "HIT",
            "key_prefix": regime_cache_key[:12],
            "timeline_rows": len(cached_regime["timeline"]),
            "algorithm_version": "historical-market-regime-timeline-v1",
        }
        emit_progress("TIMELINE_CACHE_HIT", 1, 1)
        return cached_regime["timeline"], cached_diagnostics

    observed_calendar_years = set()

    # Invalid intraday observations cannot contribute to indicators or breadth.
    # Check duplicate timestamps before dropping bad OHLC rows so ambiguous
    # observations never silently become authoritative.
    schedules = {}

    def validated_rows(rows, label, *, isolate_duplicate_timestamps=False):
        timestamped = []
        rejected = 0
        for row in rows or []:
            advance_validation()
            try:
                stamp = normalize_epoch_seconds(row["timestamp"])
            except (KeyError, TypeError, ValueError, ArithmeticError):
                rejected += 1
                continue
            timestamped.append(row)
            observed_calendar_years.add(datetime.fromtimestamp(stamp, IST).year)
        if isolate_duplicate_timestamps:
            # A constituent's duplicate timestamp is ambiguous only for that
            # constituent. Reject every row at the duplicated timestamp, but
            # retain its other valid bars so the remaining universe can still
            # satisfy the shared breadth-coverage requirement.
            timestamp_counts = {}
            for row in timestamped:
                stamp = normalize_epoch_seconds(row["timestamp"])
                timestamp_counts[stamp] = timestamp_counts.get(stamp, 0) + 1
            duplicate_timestamps = {
                stamp for stamp, count in timestamp_counts.items() if count > 1
            }
            if duplicate_timestamps:
                duplicate_rows = sum(
                    1 for row in timestamped
                    if normalize_epoch_seconds(row["timestamp"]) in duplicate_timestamps
                )
                rejected += duplicate_rows
                timestamped = [
                    row for row in timestamped
                    if normalize_epoch_seconds(row["timestamp"]) not in duplicate_timestamps
                ]
        else:
            # Shared index/VIX inputs remain fail-closed: duplicate timestamps
            # make the market-wide regime timeline ambiguous.
            _assert_unique_timestamps(timestamped, label)
        valid = []
        for row in timestamped:
            stamp = normalize_epoch_seconds(row["timestamp"])
            local = datetime.fromtimestamp(stamp, IST)
            day = local.date()
            if day not in schedules:
                schedules[day] = nse_session_schedule(day, holidays, special_sessions)
            schedule = schedules[day]
            if (stamp % 300 or schedule is None
                    or not _valid_historical_ohlcv_row(row)):
                rejected += 1
                continue
            if not schedule["open_time"] <= local.time() < schedule["close_time"]:
                rejected += 1
                continue
            valid.append(row)
        return valid, rejected

    index_rows, index_rejected = validated_rows(index_5m, "NIFTY_5M")
    index_rows.sort(key=lambda row: normalize_epoch_seconds(row["timestamp"]))
    vix_rows, vix_rejected = validated_rows(vix_5m, "VIX_5M")
    vix_by_timestamp = {
        normalize_epoch_seconds(row["timestamp"]): row for row in vix_rows
    }
    symbol_rows_by_timestamp = {}
    breadth_rows_by_timestamp = {}
    session_open_by_symbol_date = {}
    breadth_rejected = {}
    for symbol, rows in (candles_by_symbol or {}).items():
        valid, rejected = validated_rows(
            rows, f"{symbol}_5M", isolate_duplicate_timestamps=True
        )
        indexed_rows = {
            normalize_epoch_seconds(row["timestamp"]): row for row in valid
        }
        symbol_rows_by_timestamp[symbol] = indexed_rows
        symbol_session_opens = {}
        for stamp, row in indexed_rows.items():
            breadth_rows_by_timestamp.setdefault(stamp, []).append((symbol, row))
            day = epoch_ist_date(stamp)
            schedule = schedules.get(day)
            local_time = datetime.fromtimestamp(stamp, IST).time().replace(tzinfo=None)
            # A later first-observed candle is not a substitute for the actual
            # scheduled session-opening bar. Missing 09:15 data removes this
            # constituent from both breadth samples and can fail the coverage gate.
            if schedule is None or local_time != schedule["open_time"]:
                continue
            symbol_session_opens[day] = Decimal(str(row["open"]))
        session_open_by_symbol_date[symbol] = dict(symbol_session_opens)
        if rejected:
            breadth_rejected[symbol] = rejected
    # Validate each daily observation before it can contribute to breadth.
    # Duplicate session dates are ambiguous even when both rows look valid.
    daily_closes = {}
    daily_rejections = {"invalid_rows": 0, "duplicate_sessions": 0, "non_session_rows": 0}
    for symbol, rows in (daily_by_symbol or {}).items():
        by_day, seen_days = {}, set()
        for row in rows or []:
            advance_validation()
            try:
                day = epoch_ist_date(row["timestamp"])
            except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                daily_rejections["invalid_rows"] += 1
                continue
            if day in seen_days:
                by_day.pop(day, None)
                daily_rejections["duplicate_sessions"] += 1
                continue
            seen_days.add(day)
            observed_calendar_years.add(day.year)
            if day not in schedules:
                schedules[day] = nse_session_schedule(day, holidays, special_sessions)
            if schedules[day] is None:
                daily_rejections["non_session_rows"] += 1
                continue
            if not _valid_historical_ohlcv_row(row):
                daily_rejections["invalid_rows"] += 1
                continue
            by_day[day] = row
        daily_closes[symbol] = by_day

    missing_observed_years = sorted(observed_calendar_years - verified_years)
    if missing_observed_years:
        raise ValueError(
            "HISTORICAL_CALENDAR_DOES_NOT_COVER_INPUT_DATA_YEARS: "
            f"missing={missing_observed_years}; verified={sorted(verified_years)}"
        )

    prior_close_cache = {}

    def prior_close(symbol, session_date):
        cache_key = (symbol, session_date)
        if cache_key in prior_close_cache:
            return prior_close_cache[cache_key]
        prior_day = previous_nse_session(session_date, holidays, special_sessions)
        row = daily_closes.get(symbol, {}).get(prior_day)
        try:
            value = Decimal(str(row["close"])) if row else None
            result = value if value is not None and value.is_finite() and value > 0 else None
        except (TypeError, ValueError, ArithmeticError, KeyError):
            result = None
        prior_close_cache[cache_key] = result
        return result

    try:
        index_15m_all = aggregate_15m(index_rows) if index_rows else []
    except (TypeError, ValueError, ArithmeticError, KeyError):
        index_15m_all = []
    index_15m_cursor = 0
    index_15m_prefix = []
    index_5m_prefix = []
    timeline = {}
    diagnostics = {
        "status": "LOADED_PENDING_COVERAGE_VALIDATION" if index_rows and vix_by_timestamp else "MISSING_MARKET_HISTORY",
        "index_5m_rows": len(index_rows),
        "vix_5m_rows": len(vix_by_timestamp),
        "timestamps_evaluated": 0,
        "entry_allowed_timestamps": 0,
        "regime_counts": {},
        "blocked_reasons": {},
        "breadth_observations_min": None,
        "breadth_observations_max": 0,
        "breadth_below_minimum_timestamps": 0,
        "breadth_expected_symbols": len(symbol_rows_by_timestamp),
        "breadth_minimum_coverage_pct": str(HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT),
        "breadth_minimum_di_dominance_pct": str(HISTORICAL_MINIMUM_DI_DOMINANCE_PCT),
        "breadth_coverage_min_pct": None,
        "breadth_coverage_below_minimum_timestamps": 0,
        "market_regime_quality_gate_rejections": {},
        "adaptive_index_regime_filter_rejections": {},
        "daily_breadth_input_rejections": daily_rejections,
        "intraday_input_rejections": {"index": index_rejected, "vix": vix_rejected,
                                      "symbols": breadth_rejected},
        "breadth_basis": "COMPLETED_5M_CLOSE_VS_PRIOR_COMPLETED_DAILY_CLOSE",
        "vix_basis": "COMPLETED_5M_CLOSE_NOT_LIVE_LTP",
        "index_15m_basis": "AGGREGATED_FROM_COMPLETED_5M_WITH_SHARED_AGGREGATOR",
        "regime_calculation_source": "services.market_context.market_regime_READ_ONLY",
        "quote_data_available": False,
        "hysteresis_required_distinct_15m_bars": REGIME_CONFIRMATION_BARS,
        "regime_quality_policy": {
            "minimum_breadth_observations": MINIMUM_BREADTH_OBSERVATIONS,
            "minimum_breadth_coverage_pct": str(HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT),
            "minimum_di_dominance_pct": str(HISTORICAL_MINIMUM_DI_DOMINANCE_PCT),
            "session_open_breadth_alignment_required": True,
            "nifty_price_vs_ema20_required": True,
            "strict_ema20_slope_required": True,
            "index_adx_consecutive_decline_rejected": True,
            "adaptive_stage2_nifty_filter": True,
        },
        "unsupported_special_session_timestamps": 0,
    }
    candidate_regime = None
    confirmations = 0
    last_confirmation_bar = None
    active_session = None
    previous_index_timestamp = None
    index_5m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
    index_15m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
    index_adx_history = deque(maxlen=3)
    session_gap_invalidated = False
    session_gap_reason = None
    session_state_snapshot = None

    def reset_index_indicator_history():
        nonlocal index_5m_state, index_15m_state
        nonlocal index_5m_prefix, index_15m_prefix, index_adx_history
        index_5m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
        index_15m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
        index_5m_prefix = []
        index_15m_prefix = []
        index_adx_history = deque(maxlen=3)

    def snapshot_session_indicator_history():
        return {
            "index_5m_state": deepcopy(index_5m_state),
            "index_15m_state": deepcopy(index_15m_state),
            "index_5m_prefix": list(index_5m_prefix),
            "index_15m_prefix": list(index_15m_prefix),
            "index_adx_history": list(index_adx_history),
        }

    def restore_session_indicator_history(snapshot):
        nonlocal index_5m_state, index_15m_state
        nonlocal index_5m_prefix, index_15m_prefix, index_adx_history
        if snapshot is None:
            reset_index_indicator_history()
            return
        index_5m_state = deepcopy(snapshot["index_5m_state"])
        index_15m_state = deepcopy(snapshot["index_15m_state"])
        index_5m_prefix = list(snapshot["index_5m_prefix"])
        index_15m_prefix = list(snapshot["index_15m_prefix"])
        index_adx_history = deque(snapshot["index_adx_history"], maxlen=3)

    def skip_aggregated_session_rows(session_date):
        nonlocal index_15m_cursor
        while index_15m_cursor < len(index_15m_all):
            stamp = normalize_epoch_seconds(index_15m_all[index_15m_cursor]["timestamp"])
            if epoch_ist_date(stamp) > session_date:
                break
            index_15m_cursor += 1

    timeline_total = len(index_rows)
    timeline_processed = 0
    for index_bar in index_rows:
        timeline_processed += 1
        emit_progress("TIMELINE_REGIME_BUILD", timeline_processed, timeline_total)
        timestamp = normalize_epoch_seconds(index_bar["timestamp"])
        session_date = epoch_ist_date(timestamp)
        new_session = session_date != active_session
        if new_session:
            # Discard a session's indicator contribution for future sessions if
            # its scheduled final 5m candle is absent. Earlier timeline rows
            # remain point-in-time results; no later data rewrites them.
            if active_session is not None and not session_gap_invalidated:
                prior_schedule = schedules.get(active_session)
                if prior_schedule and prior_schedule.get("kind") == "REGULAR":
                    expected_last = int(datetime.combine(
                        active_session, prior_schedule["close_time"], IST
                    ).timestamp()) - 300
                    if previous_index_timestamp != expected_last:
                        restore_session_indicator_history(session_state_snapshot)
                        skip_aggregated_session_rows(active_session)

            # One wholly missing NSE session is isolated like an affected
            # session: retain the last valid indicator history and resume at
            # the next observed valid opening. A longer missing-session gap
            # is treated as a wider history discontinuity and re-warms state.
            if active_session is not None:
                immediately_prior_session = previous_nse_session(
                    session_date, holidays, special_sessions
                )
                if immediately_prior_session != active_session:
                    prior_to_missing_session = (
                        previous_nse_session(
                            immediately_prior_session, holidays, special_sessions
                        ) if immediately_prior_session is not None else None
                    )
                    if prior_to_missing_session != active_session:
                        reset_index_indicator_history()
                    while index_15m_cursor < len(index_15m_all):
                        stamp = normalize_epoch_seconds(
                            index_15m_all[index_15m_cursor]["timestamp"]
                        )
                        if epoch_ist_date(stamp) >= session_date:
                            break
                        index_15m_cursor += 1

            active_session = session_date
            candidate_regime = None
            confirmations = 0
            last_confirmation_bar = None
            session_gap_invalidated = False
            session_gap_reason = None
            session_state_snapshot = snapshot_session_indicator_history()

            current_schedule = schedules.get(session_date)
            if current_schedule and current_schedule.get("kind") == "REGULAR":
                session_open = int(datetime.combine(
                    session_date, current_schedule["open_time"], IST
                ).timestamp())
                if timestamp != session_open:
                    session_gap_invalidated = True
                    session_gap_reason = "NIFTY_SESSION_OPENING_5M_BAR_MISSING"
                    skip_aggregated_session_rows(session_date)
        elif (not session_gap_invalidated
              and previous_index_timestamp is not None
              and timestamp - previous_index_timestamp != 300):
            # Quarantine this session from the first observed continuity break.
            # Restore pre-session state so partial bars cannot contaminate the
            # next valid session's EMA, ATR, ADX or confirmation history.
            session_gap_invalidated = True
            session_gap_reason = "NIFTY_INTRADAY_5M_GAP"
            restore_session_indicator_history(session_state_snapshot)
            skip_aggregated_session_rows(session_date)
            candidate_regime = None
            confirmations = 0
            last_confirmation_bar = None

        previous_index_timestamp = timestamp
        if not session_gap_invalidated:
            index_5m_prefix.append(index_bar)
            index_5m_state.push_5m(index_bar)
            while index_15m_cursor < len(index_15m_all):
                completed = index_15m_all[index_15m_cursor]
                # A 15m candle is complete only after its third 5m candle closes.
                if (normalize_epoch_seconds(completed["timestamp"])
                        + FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS > timestamp):
                    break
                index_15m_prefix.append(completed)
                index_15m_state.push_5m(completed)
                index_15m_state.push_15m(completed)
                if index_15m_state.adx.value is not None:
                    index_adx_history.append(index_15m_state.adx.value)
                index_15m_cursor += 1

        breadth_up = 0
        breadth_down = 0
        breadth_observations = 0
        session_breadth_up = 0
        session_breadth_down = 0
        session_breadth_observations = 0
        # Both breadth references use the same valid constituent sample:
        # previous completed daily close and the first current-session 5m open.
        for symbol, stock_bar in breadth_rows_by_timestamp.get(timestamp, ()):
            previous = prior_close(symbol, session_date)
            session_open = (session_open_by_symbol_date.get(symbol) or {}).get(session_date)
            if previous is None or previous <= 0 or session_open is None or session_open <= 0:
                continue
            try:
                close = Decimal(str(stock_bar["close"]))
                if not close.is_finite() or close <= 0:
                    continue
            except (TypeError, ValueError, ArithmeticError):
                continue
            breadth_observations += 1
            session_breadth_observations += 1
            if close > previous:
                breadth_up += 1
            elif close < previous:
                breadth_down += 1
            if close > session_open:
                session_breadth_up += 1
            elif close < session_open:
                session_breadth_down += 1

        breadth_expected_symbols = len(symbol_rows_by_timestamp)
        breadth_minimum_observations = max(
            MINIMUM_BREADTH_OBSERVATIONS,
            (breadth_expected_symbols * int(HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT) + 99) // 100,
        )
        breadth_coverage_pct = (
            Decimal(breadth_observations) * Decimal(100) / Decimal(breadth_expected_symbols)
            if breadth_expected_symbols else Decimal(0)
        )
        session_breadth_pct = (
            Decimal(session_breadth_up) * Decimal(100) / Decimal(session_breadth_observations)
            if session_breadth_observations else None
        )
        if breadth_coverage_pct < HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT:
            diagnostics["breadth_coverage_below_minimum_timestamps"] += 1
        diagnostics["breadth_coverage_min_pct"] = (
            str(breadth_coverage_pct)
            if diagnostics["breadth_coverage_min_pct"] is None
            else str(min(Decimal(str(diagnostics["breadth_coverage_min_pct"])), breadth_coverage_pct))
        )
        if breadth_observations < breadth_minimum_observations:
            diagnostics["breadth_below_minimum_timestamps"] += 1

        vix_bar = vix_by_timestamp.get(timestamp)
        raw = None
        # The index rows have already been calendar-validated, so reuse the
        # cached session schedule instead of resolving it for every 5m bar.
        schedule = schedules.get(session_date)
        # The shared live regime function explicitly requires a 09:15 first
        # candle. Do not mislabel a verified evening/short special session as
        # missing market data: it is outside the live regime function's
        # supported session assumptions and must remain blocked in research.
        if session_gap_invalidated:
            raw = {
                "regime": "ABNORMAL_MARKET",
                "entries_allowed": False,
                "reason": session_gap_reason or "NIFTY_SESSION_CONTINUITY_INVALIDATED",
                "classification_reasons": [
                    session_gap_reason or "NIFTY_SESSION_CONTINUITY_INVALIDATED"
                ],
            }
        elif schedule is not None and schedule.get("kind") != "REGULAR":
            raw = {
                "regime": "ABNORMAL_MARKET",
                "entries_allowed": False,
                "reason": "SPECIAL_SESSION_UNSUPPORTED_BY_SHARED_LIVE_REGIME_RULES",
                "classification_reasons": [
                    "SPECIAL_SESSION_UNSUPPORTED_BY_SHARED_LIVE_REGIME_RULES"
                ],
            }
            diagnostics["unsupported_special_session_timestamps"] += 1
        elif breadth_observations < breadth_minimum_observations:
            raw = {
                "regime": "ABNORMAL_MARKET",
                "entries_allowed": False,
                "reason": "BREADTH_COVERAGE_BELOW_HISTORICAL_MINIMUM",
                "classification_reasons": ["BREADTH_COVERAGE_BELOW_HISTORICAL_MINIMUM"],
            }
        elif (index_15m_prefix
              and epoch_ist_date(index_15m_prefix[-1]["timestamp"]) == session_date):
            try:
                index_evidence = index_5m_state.market_evidence(index_15m_state)
                raw = market_regime(
                    index_5m_prefix[-100:],
                    index_15m_prefix[-55:],
                    vix_bar.get("close") if vix_bar is not None else None,
                    breadth_up,
                    breadth_down,
                    breadth_observations,
                    historical_indicator_evidence=index_evidence,
                )
            except (TypeError, ValueError, ArithmeticError, KeyError, IndexError):
                raw = None

        current_15m_timestamp = (
            normalize_epoch_seconds(index_15m_prefix[-1]["timestamp"])
            if index_15m_prefix and not session_gap_invalidated else None
        )
        if raw is None:
            raw = {
                "regime": "ABNORMAL_MARKET",
                "entries_allowed": False,
                "reason": (
                    "BREADTH_OBSERVATIONS_BELOW_LIVE_MINIMUM"
                    if breadth_observations < MINIMUM_BREADTH_OBSERVATIONS
                    else "HISTORICAL_MARKET_CONTEXT_CALCULATION_UNAVAILABLE"
                ),
                "classification_reasons": [(
                    "BREADTH_OBSERVATIONS_BELOW_LIVE_MINIMUM"
                    if breadth_observations < MINIMUM_BREADTH_OBSERVATIONS
                    else "HISTORICAL_MARKET_CONTEXT_CALCULATION_UNAVAILABLE"
                )],
            }

        index_evidence = index_5m_state.market_evidence(index_15m_state)
        index_stage2_evidence = _index_stage2_evidence(
            index_5m_prefix, index_15m_prefix, index_5m_state
        )
        raw = _apply_historical_regime_quality_gates(
            raw,
            index_evidence=index_evidence,
            index_adx_history=index_adx_history,
            session_breadth_pct=session_breadth_pct,
            breadth_coverage_pct=breadth_coverage_pct,
            breadth_expected_symbols=breadth_expected_symbols,
            breadth_minimum_observations=breadth_minimum_observations,
            index_stage2_evidence=index_stage2_evidence,
        )
        raw_regime = raw.get("regime")
        eligible = raw_regime in _ALLOWED_ENTRY_REGIMES and raw.get("entries_allowed") is True
        if not eligible:
            candidate_regime = None
            confirmations = 0
            last_confirmation_bar = current_15m_timestamp
        elif current_15m_timestamp is not None:
            if current_15m_timestamp != last_confirmation_bar:
                if (last_confirmation_bar is not None
                        and current_15m_timestamp - last_confirmation_bar == FIFTEEN_MINUTE_INTERVAL_SECONDS
                        and candidate_regime == raw_regime):
                    confirmations += 1
                else:
                    candidate_regime = raw_regime
                    confirmations = 1
                last_confirmation_bar = current_15m_timestamp
            elif candidate_regime != raw_regime:
                # A change within the same completed 15m bucket cannot count
                # as another confirmation or revive an earlier streak.
                candidate_regime = None
                confirmations = 0

        confirmation_candidate_matches = candidate_regime == raw_regime
        confirmed = (
            raw_regime in _ALLOWED_ENTRY_REGIMES
            and confirmation_candidate_matches
            and confirmations >= REGIME_CONFIRMATION_BARS
        )
        if confirmed:
            confirmation_status = "CONFIRMED"
        elif raw_regime in _ALLOWED_ENTRY_REGIMES and not confirmation_candidate_matches:
            confirmation_status = "REGIME_CHANGED_DURING_CONFIRMATION"
        elif raw_regime in _ALLOWED_ENTRY_REGIMES:
            confirmation_status = "INSUFFICIENT_CONSECUTIVE_15M_BARS"
        else:
            confirmation_status = "CURRENT_REGIME_NOT_ENTRY_ELIGIBLE"
        entry_allowed = raw.get("entries_allowed") is True and confirmed
        row = {
            **raw,
            "timestamp": timestamp,
            "raw_regime": raw_regime,
            "confirmation_candidate_regime": candidate_regime,
            "confirmation_status": confirmation_status,
            "confirmed": confirmed,
            "confirmations": confirmations,
            "required_confirmations": REGIME_CONFIRMATION_BARS,
            "entries_allowed": entry_allowed,
            "breadth_advancers": breadth_up,
            "breadth_decliners": breadth_down,
            "breadth_observations": breadth_observations,
            "breadth_expected_symbols": breadth_expected_symbols,
            "breadth_minimum_observations": breadth_minimum_observations,
            "breadth_coverage_pct": str(breadth_coverage_pct),
            "session_breadth_advancers": session_breadth_up,
            "session_breadth_decliners": session_breadth_down,
            "session_breadth_observations": session_breadth_observations,
            "session_breadth_pct": str(session_breadth_pct) if session_breadth_pct is not None else None,
            "base_classifier_regime": raw.get("base_classifier_regime"),
            "market_regime_quality_gate": raw.get("market_regime_quality_gate"),
            "market_regime_quality_failures": list(raw.get("market_regime_quality_failures") or []),
            "vix_observed": vix_bar is not None,
            "nifty_session_continuity": (
                "INVALIDATED" if session_gap_invalidated else "VALID_SO_FAR"
            ),
            "nifty_session_continuity_reason": session_gap_reason,
            "regime_confirmation_bar_timestamp": current_15m_timestamp,
            "source": "HISTORICAL_COMPLETED_CANDLES",
        }
        timeline[timestamp] = row
        diagnostics["timestamps_evaluated"] += 1
        regime = str(row.get("regime") or "UNKNOWN")
        diagnostics["regime_counts"][regime] = diagnostics["regime_counts"].get(regime, 0) + 1
        if entry_allowed:
            diagnostics["entry_allowed_timestamps"] += 1
        else:
            reasons = row.get("classification_reasons") or [row.get("reason") or "REGIME_NOT_CONFIRMED"]
            for reason in reasons:
                diagnostics["blocked_reasons"][str(reason)] = (
                    diagnostics["blocked_reasons"].get(str(reason), 0) + 1
                )
        for quality_reason in (row.get("adaptive_index_regime_filter") or {}).get("failures") or []:
            diagnostics["adaptive_index_regime_filter_rejections"][quality_reason] = (
                diagnostics["adaptive_index_regime_filter_rejections"].get(quality_reason, 0) + 1
            )
        for quality_reason in row.get("market_regime_quality_failures") or []:
            diagnostics["market_regime_quality_gate_rejections"][quality_reason] = (
                diagnostics["market_regime_quality_gate_rejections"].get(quality_reason, 0) + 1
            )
        diagnostics["breadth_observations_min"] = (
            breadth_observations if diagnostics["breadth_observations_min"] is None
            else min(diagnostics["breadth_observations_min"], breadth_observations)
        )
        diagnostics["breadth_observations_max"] = max(
            diagnostics["breadth_observations_max"], breadth_observations
        )

    if not index_rows or not vix_by_timestamp:
        diagnostics["status"] = "MISSING_MARKET_HISTORY"
    elif not timeline:
        diagnostics["status"] = "EMPTY_MARKET_TIMELINE"
    else:
        diagnostics["status"] = "BUILT_COVERAGE_VALIDATION_RECORDED_SEPARATELY"

    cache_saved = (
        save_regime_timeline(regime_cache_key, timeline, diagnostics)
        if regime_cache_key else False
    )
    diagnostics["cache"] = {
        "status": "MISS_STORED" if cache_saved else "MISS_NOT_STORED",
        "key_prefix": regime_cache_key[:12] if regime_cache_key else None,
        "timeline_rows": len(timeline),
        "algorithm_version": "historical-market-regime-timeline-v1",
        "reason": (
            None if cache_saved else
            "CACHE_FINGERPRINT_UNAVAILABLE" if not regime_cache_key else
            "CACHE_PERSISTENCE_UNAVAILABLE"
        ),
    }
    return timeline, diagnostics
