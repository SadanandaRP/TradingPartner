"""Point-in-time historical market regime reconstruction.

This module is historical-only. It reuses the live regime's pure calculation
function but never reads or writes live quote stores, database state, locks,
scanner state, or the persisted live regime guard.
"""
from decimal import Decimal
from math import log10
from datetime import datetime

from core.time_utils import IST, normalize_epoch_seconds, epoch_ist_date
from services.exchange_calendar import ensure_nse_calendar_years, nse_session_schedule, previous_nse_session
from services.historical_candle_continuity import is_next_historical_bar
from services.historical_indicator_state import HistoricalIndicatorState
from services.market_context import market_regime
from services.scan_validation import validate_candles
from services.strategy_engine import aggregate_15m
from services.historical_replay_policy import (
    MINIMUM_BREADTH_OBSERVATIONS, FIFTEEN_MINUTE_INTERVAL_SECONDS,
    FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS, REGIME_CONFIRMATION_BARS,
    HISTORICAL_CHOP_PERIOD, HISTORICAL_CHOP_DIRECTIONAL_THRESHOLD,
    HISTORICAL_CHOPPY_THRESHOLD,
)

_ALLOWED_ENTRY_REGIMES = {
    "STRONG_BULLISH", "WEAK_BULLISH", "STRONG_BEARISH", "WEAK_BEARISH",
}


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


def _historical_choppiness_index_15m(rows, period=HISTORICAL_CHOP_PERIOD):
    """Calculate CHOP from contiguous completed 15m bars, never a forming bar."""
    if len(rows or []) < period + 1:
        return None
    window = list(rows[-(period + 1):])
    stamps = [normalize_epoch_seconds(row["timestamp"]) for row in window]
    if any(right - left != FIFTEEN_MINUTE_INTERVAL_SECONDS for left, right in zip(stamps, stamps[1:])):
        return None
    true_ranges = []
    for previous, current in zip(window[:-1], window[1:]):
        high, low = Decimal(str(current["high"])), Decimal(str(current["low"]))
        previous_close = Decimal(str(previous["close"]))
        true_ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))
    total_tr = sum(true_ranges, Decimal(0))
    highest = max(Decimal(str(row["high"])) for row in window[1:])
    lowest = min(Decimal(str(row["low"])) for row in window[1:])
    price_range = highest - lowest
    if total_tr <= 0 or price_range <= 0:
        return None
    ratio = float(total_tr / price_range)
    if ratio <= 0:
        return None
    value = Decimal(str(100.0 * log10(ratio) / log10(float(period))))
    return max(Decimal(0), min(Decimal(100), value))


def _historical_chop_band(value):
    if value is None:
        return "UNAVAILABLE"
    if value > HISTORICAL_CHOPPY_THRESHOLD:
        return "CHOPPY"
    if value >= HISTORICAL_CHOP_DIRECTIONAL_THRESHOLD:
        return "TRANSITIONAL"
    return "DIRECTIONAL"


def build_historical_regime_timeline(
    candles_by_symbol, daily_by_symbol, index_5m, vix_5m, *,
    holidays=None, special_sessions=None, calendar_years=None,
):
    """Build regime and two-distinct-15m-bar confirmation at each 5m close.

    Breadth is reconstructed from each symbol's completed 5m close versus its
    last completed prior-session daily close. The denominator includes every
    symbol with both observations, including unchanged symbols. This is a
    documented OHLC proxy for live quote breadth, not a historical quote feed.
    """
    input_calendar_years = set()
    input_collections = [
        *(candles_by_symbol or {}).values(),
        *(daily_by_symbol or {}).values(),
        index_5m or [], vix_5m or [],
    ]
    for rows in input_collections:
        for row in rows or []:
            try:
                input_calendar_years.add(epoch_ist_date(row["timestamp"]).year)
            except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                continue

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

    observed_calendar_years = set()

    # Invalid intraday observations cannot contribute to indicators or breadth.
    # Check duplicate timestamps before dropping bad OHLC rows so ambiguous
    # observations never silently become authoritative.
    schedules = {}

    def validated_rows(rows, label):
        timestamped = []
        rejected = 0
        for row in rows or []:
            try:
                stamp = normalize_epoch_seconds(row["timestamp"])
            except (KeyError, TypeError, ValueError, ArithmeticError):
                rejected += 1
                continue
            timestamped.append(row)
            observed_calendar_years.add(datetime.fromtimestamp(stamp, IST).year)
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
                    or not validate_candles([row])["valid"]):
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
    breadth_rejected = {}
    for symbol, rows in (candles_by_symbol or {}).items():
        valid, rejected = validated_rows(rows, f"{symbol}_5M")
        indexed_rows = {
            normalize_epoch_seconds(row["timestamp"]): row for row in valid
        }
        symbol_rows_by_timestamp[symbol] = indexed_rows
        for stamp, row in indexed_rows.items():
            breadth_rows_by_timestamp.setdefault(stamp, []).append((symbol, row))
        if rejected:
            breadth_rejected[symbol] = rejected
    # Validate each daily observation before it can contribute to breadth.
    # Duplicate session dates are ambiguous even when both rows look valid.
    daily_closes = {}
    daily_rejections = {"invalid_rows": 0, "duplicate_sessions": 0, "non_session_rows": 0}
    for symbol, rows in (daily_by_symbol or {}).items():
        by_day, seen_days = {}, set()
        for row in rows or []:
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
            if not nse_session_schedule(day, holidays, special_sessions):
                daily_rejections["non_session_rows"] += 1
                continue
            if not validate_candles([row])["valid"]:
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
        "daily_breadth_input_rejections": daily_rejections,
        "intraday_input_rejections": {"index": index_rejected, "vix": vix_rejected,
                                      "symbols": breadth_rejected},
        "breadth_basis": "COMPLETED_5M_CLOSE_VS_PRIOR_COMPLETED_DAILY_CLOSE",
        "vix_basis": "COMPLETED_5M_CLOSE_NOT_LIVE_LTP",
        "index_15m_basis": "AGGREGATED_FROM_COMPLETED_5M_WITH_SHARED_AGGREGATOR",
        "regime_calculation_source": "services.market_context.market_regime_READ_ONLY",
        "quote_data_available": False,
        "hysteresis_required_distinct_15m_bars": REGIME_CONFIRMATION_BARS,
        "unsupported_special_session_timestamps": 0,
        "nifty_chop_band_counts": {"DIRECTIONAL": 0, "TRANSITIONAL": 0, "CHOPPY": 0, "UNAVAILABLE": 0},
        "nifty_chop_unavailable_timestamps": 0,
    }
    candidate_regime = None
    confirmations = 0
    last_confirmation_bar = None
    active_session = None
    previous_index_timestamp = None
    segment_start = None
    index_5m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
    index_15m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)

    for index_bar in index_rows:
        timestamp = normalize_epoch_seconds(index_bar["timestamp"])
        session_date = epoch_ist_date(timestamp)
        if session_date != active_session:
            active_session = session_date
            candidate_regime = None
            confirmations = 0
            last_confirmation_bar = None

        if (previous_index_timestamp is None or not is_next_historical_bar(
                previous_index_timestamp, timestamp, holidays, special_sessions)):
            index_5m_prefix = []
            index_15m_prefix = []
            index_5m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
            index_15m_state = HistoricalIndicatorState(ema_period=20, atr_period=14, adx_period=14)
            candidate_regime = None
            confirmations = 0
            last_confirmation_bar = None
            segment_start = timestamp
        previous_index_timestamp = timestamp
        index_5m_prefix.append(index_bar)
        index_5m_state.push_5m(index_bar)
        while index_15m_cursor < len(index_15m_all):
            completed = index_15m_all[index_15m_cursor]
            # A 15m candle stamped at its first 5m bucket is complete only
            # after its third 5m candle has closed.
            if normalize_epoch_seconds(completed["timestamp"]) + FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS > timestamp:
                break
            if normalize_epoch_seconds(completed["timestamp"]) >= segment_start:
                index_15m_prefix.append(completed)
                index_15m_state.push_5m(completed)
                index_15m_state.push_15m(completed)
            index_15m_cursor += 1

        breadth_up = 0
        breadth_down = 0
        breadth_observations = 0
        # Visit only symbols that actually have a completed bar at this
        # timestamp. The previous implementation scanned the full universe
        # for every index timestamp, including symbols with no matching bar.
        for symbol, stock_bar in breadth_rows_by_timestamp.get(timestamp, ()):
            previous = prior_close(symbol, session_date)
            if previous is None or previous <= 0:
                continue
            try:
                close = Decimal(str(stock_bar["close"]))
                if not close.is_finite() or close <= 0:
                    continue
            except (TypeError, ValueError, ArithmeticError):
                continue
            breadth_observations += 1
            if close > previous:
                breadth_up += 1
            elif close < previous:
                breadth_down += 1

        if breadth_observations < MINIMUM_BREADTH_OBSERVATIONS:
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
        if schedule is not None and schedule.get("kind") != "REGULAR":
            raw = {
                "regime": "ABNORMAL_MARKET",
                "entries_allowed": False,
                "reason": "SPECIAL_SESSION_UNSUPPORTED_BY_SHARED_LIVE_REGIME_RULES",
                "classification_reasons": [
                    "SPECIAL_SESSION_UNSUPPORTED_BY_SHARED_LIVE_REGIME_RULES"
                ],
            }
            diagnostics["unsupported_special_session_timestamps"] += 1
        elif (breadth_observations >= MINIMUM_BREADTH_OBSERVATIONS
              and index_15m_prefix
              and epoch_ist_date(index_15m_prefix[-1]["timestamp"]) == session_date):
            try:
                raw = market_regime(
                    index_5m_prefix[-100:],
                    index_15m_prefix[-55:],
                    vix_bar.get("close") if vix_bar is not None else None,
                    breadth_up,
                    breadth_down,
                    breadth_observations,
                    historical_indicator_evidence=index_5m_state.market_evidence(index_15m_state),
                )
            except (TypeError, ValueError, ArithmeticError, KeyError, IndexError):
                raw = None

        current_15m_timestamp = (
            normalize_epoch_seconds(index_15m_prefix[-1]["timestamp"])
            if index_15m_prefix else None
        )
        # This prefix is advanced only after the third 5m constituent closes.
        nifty_chop = _historical_choppiness_index_15m(index_15m_prefix)
        nifty_chop_band = _historical_chop_band(nifty_chop)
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
            "nifty_chop14_15m": str(nifty_chop) if nifty_chop is not None else None,
            "nifty_chop_band": nifty_chop_band,
            "nifty_chop_source": "COMPLETED_NIFTY_15M_OHLC",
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
            "vix_observed": vix_bar is not None,
            "regime_confirmation_bar_timestamp": current_15m_timestamp,
            "source": "HISTORICAL_COMPLETED_CANDLES",
        }
        timeline[timestamp] = row
        diagnostics["timestamps_evaluated"] += 1
        diagnostics["nifty_chop_band_counts"][nifty_chop_band] += 1
        if nifty_chop is None:
            diagnostics["nifty_chop_unavailable_timestamps"] += 1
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
    return timeline, diagnostics
