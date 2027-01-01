"""Independent historical entry-decision validator; live validator is untouched."""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from datetime import time, datetime, date
from zoneinfo import ZoneInfo
from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.scan_validation import (_number, _reference_atr, _reference_vwap, _reference_adx, _independent_intraday_structure_evidence)
from services.strategy_engine import (
    atr as _series_atr, adx as _series_adx, ema as _series_ema,
    relative_volume as _series_rvol,
)
from services.historical_replay_policy import (
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT, HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
    MINIMUM_15M_CONTEXT_BARS, HISTORICAL_IMPULSE_BAR_COUNTS,
    HISTORICAL_PULLBACK_BAR_COUNTS, HISTORICAL_MINIMUM_ADX_15M,
    HISTORICAL_ADX_CONFIRMATION_BARS,
    HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR,
    HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR,
    HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES,
    HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO,
    HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION,
    HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
    HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO,
    HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION,
    HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM,
    HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM,
    HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES,
    HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES,
    HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS,
    HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
    HISTORICAL_SCORE_WEIGHTS, HISTORICAL_SCORE_COMPONENT_MINIMUM,
    HISTORICAL_SCORE_COMPONENT_MAXIMUM, HISTORICAL_SCORE_VALIDATION_TOLERANCE,
    HISTORICAL_ADX_SCORE_BASE, HISTORICAL_ADX_SCORE_ANCHOR,
    HISTORICAL_ADX_SCORE_POINTS_PER_UNIT, HISTORICAL_RVOL_SCORE_NORMALIZER,
    HISTORICAL_PULLBACK_SCORE_CENTER, HISTORICAL_PULLBACK_SCORE_SCALE,
    HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION,
    HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR, HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR,
    HISTORICAL_CANDLE_CLOSE_SCORE_RANGE,
    HISTORICAL_CANDLE_BODY_SCORE_WEIGHT, HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT,
    HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT, HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE,
    HISTORICAL_SPREAD_SCORE_BASE,
    HISTORICAL_STOCK_MINIMUM_NATR_PCT, HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS,
    HISTORICAL_STOCK_NATR_ADAPTIVE_MULTIPLE, HISTORICAL_STOCK_MINIMUM_RVOL20,
    HISTORICAL_STOCK_MINIMUM_ADX_5M, HISTORICAL_STOCK_MINIMUM_ER10,
    HISTORICAL_STOCK_ORB_BARS, HISTORICAL_CIRCUIT_PROTECTION_STATUS,
    HISTORICAL_CIRCUIT_PROTECTION_REASON,
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES,
    STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD, STRATEGY_EMA_PERIOD,
    TIME_OF_DAY_RVOL_SESSIONS,
    RELATIVE_STRENGTH_LONG_LOOKBACK, RELATIVE_STRENGTH_SHORT_LOOKBACK,
    HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE,
    HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT,
)
D = Decimal
_IST = ZoneInfo("Asia/Kolkata")


def _historical_policy_reason_token(value, *, percentage=False):
    scaled = D(value) * (D(100) if percentage else D(1))
    return format(scaled.normalize(), "f").replace(".", "_")

def _independent_daily_return(rows, lookback):
    if not isinstance(rows, (list, tuple)) or len(rows) < lookback + 1:
        raise ValueError("INDEPENDENT_RELATIVE_STRENGTH_DAILY_HISTORY_UNAVAILABLE")
    old = _number(rows[-lookback-1]["close"], "RS_BASE_CLOSE")
    new = _number(rows[-1]["close"], "RS_LATEST_CLOSE")
    if old <= 0 or new <= 0:
        raise ValueError("INDEPENDENT_RELATIVE_STRENGTH_CLOSE_INVALID")
    return (new / old - D(1)) * D(100)

def _independent_relative_strength(stock_daily, index_daily):
    def component(period):
        excess = (_independent_daily_return(stock_daily, period)
                  - _independent_daily_return(index_daily, period))
        return max(HISTORICAL_SCORE_COMPONENT_MINIMUM, min(
            HISTORICAL_SCORE_COMPONENT_MAXIMUM,
            HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE
            + excess * HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT,
        ))
    return (
        component(RELATIVE_STRENGTH_LONG_LOOKBACK)
        + component(RELATIVE_STRENGTH_SHORT_LOOKBACK)
    ) / D(2)

def _independent_time_of_day_rvol(candles, current_timestamp, expected_sessions,
                                  holidays, special_sessions):
    if not candles or not expected_sessions or len(expected_sessions) != TIME_OF_DAY_RVOL_SESSIONS:
        raise ValueError("INDEPENDENT_TOD_RVOL_HISTORY_UNAVAILABLE")
    grouped = {}
    for row in candles:
        stamp = normalize_epoch_seconds(row["timestamp"])
        grouped.setdefault(epoch_ist_date(stamp), []).append((stamp, row["volume"]))
    current_stamp = normalize_epoch_seconds(current_timestamp)
    current_local = datetime.fromtimestamp(current_stamp, _IST)
    current_day = current_local.date()
    from services.exchange_calendar import nse_session_schedule
    current_schedule = nse_session_schedule(current_day, holidays, special_sessions)
    if current_schedule is None:
        raise ValueError("INDEPENDENT_TOD_RVOL_CURRENT_SESSION_UNVERIFIED")
    open_time = current_schedule["open_time"]
    close_time = current_schedule["close_time"]
    clock = current_local.time().replace(tzinfo=None)
    elapsed = clock.hour * 60 + clock.minute - (open_time.hour * 60 + open_time.minute)
    if elapsed < 0 or elapsed % FIVE_MINUTE_INTERVAL_MINUTES or clock >= close_time:
        raise ValueError("INDEPENDENT_TOD_RVOL_CURRENT_BAR_OFF_SESSION_GRID")
    current_count = elapsed // FIVE_MINUTE_INTERVAL_MINUTES + 1

    def prefix_volume(day, rows, count, complete):
        schedule = nse_session_schedule(day, holidays, special_sessions)
        if schedule is None:
            raise ValueError("INDEPENDENT_TOD_RVOL_REFERENCE_SESSION_UNVERIFIED")
        regular = []
        for stamp, raw_volume in sorted(rows):
            local = datetime.fromtimestamp(stamp, _IST)
            local_clock = local.time().replace(tzinfo=None)
            if local.date() != day:
                raise ValueError("INDEPENDENT_TOD_RVOL_CROSS_SESSION_ROW")
            if schedule["open_time"] <= local_clock < schedule["close_time"]:
                regular.append((stamp, raw_volume))
            elif local_clock not in (time(15, 30), time(15, 35)):
                raise ValueError("INDEPENDENT_TOD_RVOL_UNRECOGNIZED_EXTENDED_BAR")
        expected_count = int(schedule["expected_candles"])
        if not regular or len(regular) < count or (complete and len(regular) < expected_count):
            raise ValueError("INDEPENDENT_TOD_RVOL_SESSION_INCOMPLETE")
        if complete and len(regular) > expected_count:
            raise ValueError("INDEPENDENT_TOD_RVOL_SESSION_HAS_EXCESS_BARS")
        if not complete and len(regular) > count:
            raise ValueError("INDEPENDENT_TOD_RVOL_CURRENT_SESSION_HAS_BARS_AFTER_CUTOFF")
        first = datetime.fromtimestamp(regular[0][0], _IST).time().replace(tzinfo=None)
        if first != schedule["open_time"]:
            raise ValueError("INDEPENDENT_TOD_RVOL_OPENING_BAR_MISSING")
        total = D(0)
        first_stamp = regular[0][0]
        for index in range(count):
            stamp, raw_volume = regular[index]
            if stamp != first_stamp + index * FIVE_MINUTE_INTERVAL_SECONDS:
                raise ValueError("INDEPENDENT_TOD_RVOL_PREFIX_GAP")
            volume = _number(raw_volume, "TOD_RVOL_VOLUME")
            if volume < 0 or volume != volume.to_integral_value():
                raise ValueError("INDEPENDENT_TOD_RVOL_VOLUME_INVALID")
            total += volume
        if total <= 0:
            raise ValueError("INDEPENDENT_TOD_RVOL_NON_POSITIVE_VOLUME")
        return total

    current = prefix_volume(current_day, grouped.get(current_day, []), current_count, False)
    reference = []
    for day_value in expected_sessions:
        day = date.fromisoformat(str(day_value))
        schedule = nse_session_schedule(day, holidays, special_sessions)
        if schedule is None:
            raise ValueError("INDEPENDENT_TOD_RVOL_REFERENCE_SESSION_UNVERIFIED")
        # Reference sessions must be complete, but compare the cumulative
        # volume at the same time-of-day as the current replay bar.
        reference.append(prefix_volume(day, grouped.get(day, []),
                                       current_count, True))
    average = sum(reference, D(0)) / D(len(reference))
    if average <= 0:
        raise ValueError("INDEPENDENT_TOD_RVOL_REFERENCE_AVERAGE_INVALID")
    return current / average

def _independent_session_vwap_series(session_rows):
    """Rebuild cumulative typical-price VWAP independently for one IST session."""
    total_pv = D(0)
    total_volume = D(0)
    values = []
    for row in session_rows:
        high = _number(row["high"], "VWAP_HIGH")
        low = _number(row["low"], "VWAP_LOW")
        close = _number(row["close"], "VWAP_CLOSE")
        volume = _number(row["volume"], "VWAP_VOLUME")
        if high < low or volume < 0:
            raise ValueError("INDEPENDENT_SESSION_VWAP_INPUT_INVALID")
        total_pv += ((high + low + close) / D(3)) * volume
        total_volume += volume
        values.append(total_pv / total_volume if total_volume > 0 else None)
    return values


def validate_historical_setup_decision(result, candles_5m, *, minimum_score, tick_size, candles_15m=None,
                            reference_indicators=None, relative_strength=None,
                            time_of_day_rvol=None, spread_pct=None, stock_daily=None, index_daily=None, rvol_candles=None, expected_rvol_sessions=None, holidays=None, special_sessions=None):
    """Independently verify the arithmetic and trigger conditions of a SIGNAL.

    Independently verify entry, trigger, score and structural-stop arithmetic.
    """
    if str((result or {}).get("status", "")).upper() != "SIGNAL":
        return {"status": "NOT_APPLICABLE", "valid": True, "checks": {}}
    checks = {}
    try:
        side = str(result.get("side", "")).upper()
        if side not in {"LONG", "SHORT"}:
            raise ValueError("INVALID_SIGNAL_SIDE")
        regime = str(result.get("market_regime") or "").upper()
        regime_aligned_side = {
            "STRONG_BULLISH": "LONG", "WEAK_BULLISH": "LONG",
            "STRONG_BEARISH": "SHORT", "WEAK_BEARISH": "SHORT",
        }.get(regime)
        if regime_aligned_side is None:
            raise ValueError("HISTORICAL_MARKET_REGIME_MISSING_OR_INVALID")
        if side != regime_aligned_side:
            raise ValueError("SIGNAL_DIRECTION_NOT_ALIGNED_WITH_MARKET_REGIME")
        checks["directional_regime_alignment"] = "PASS"
        if len(candles_5m) < 2:
            raise ValueError("INSUFFICIENT_TRIGGER_CANDLES")
        current, previous = candles_5m[-1], candles_5m[-2]
        session_date = epoch_ist_date(current["timestamp"])
        session_rows = [row for row in candles_5m
                        if epoch_ist_date(row["timestamp"]) == session_date]
        if normalize_epoch_seconds(result["trigger_bar_timestamp"]) != normalize_epoch_seconds(current["timestamp"]):
            raise ValueError("TRIGGER_TIMESTAMP_NOT_LATEST_COMPLETED_BAR")
        entry = _number(result["entry_reference"], "ENTRY")
        stop = _number(result["stop_loss"], "STOP")
        one_r = _number(result["one_r"], "ONE_R")
        if entry != _number(current["close"], "CLOSE"):
            raise ValueError("ENTRY_REFERENCE_DIFFERS_FROM_TRIGGER_CLOSE")
        if one_r != abs(entry - stop):
            raise ValueError("ONE_R_DOES_NOT_MATCH_STOP_DISTANCE")
        if side == "LONG" and not stop < entry:
            raise ValueError("LONG_STOP_ENTRY_ORDER_INVALID")
        if side == "SHORT" and not entry < stop:
            raise ValueError("SHORT_ENTRY_STOP_ORDER_INVALID")
        tick = _number(tick_size, "TICK_SIZE")
        if tick <= 0 or any((price / tick) != (price / tick).to_integral_value()
                            for price in (entry, stop)):
            raise ValueError("ENTRY_OR_STOP_NOT_ALIGNED_TO_INSTRUMENT_TICK")
        modules = result.get("module_scores") or {}
        weights = {name: D(weight) for name, weight in HISTORICAL_SCORE_WEIGHTS}
        if set(modules) != set(weights):
            raise ValueError("INCOMPLETE_SCORE_COMPONENTS")
        score = _number(result["score"], "SCORE")
        if score < _number(minimum_score, "MINIMUM_SCORE"):
            raise ValueError("SCORE_BELOW_REQUIRED_MINIMUM")

        # The production path below independently reconstructs every score
        # component from raw point-in-time inputs and verifies the composite.
        # Retain the producer-score consistency check only for legacy callers
        # that do not provide the complete setup-window/15m validation context.
        setup_window = result.get("setup_window")
        if setup_window is None or candles_15m is None:
            recomputed = sum((_number(modules[key], key) * weight / D(100)
                              for key, weight in weights.items()), D(0))
            if abs(recomputed - score) > HISTORICAL_SCORE_VALIDATION_TOLERANCE:
                raise ValueError("COMPOSITE_SCORE_MISMATCH")
            checks["composite_score"] = "PASS"

        # Reuse the independent reference values already calculated for this
        # exact candidate candle snapshot. Standalone callers retain the safe
        # local fallback; production scanner avoids a second full calculation.
        reference_indicators = reference_indicators or {}
        atr_value = (
            _number(reference_indicators["atr14"], "REFERENCE_ATR14")
            if reference_indicators.get("atr14") is not None
            else _reference_atr(candles_5m, STRATEGY_ATR_PERIOD)
        )
        vwap_value = (
            _number(reference_indicators["vwap"], "REFERENCE_VWAP")
            if reference_indicators.get("vwap") is not None
            else _reference_vwap(candles_5m)
        )
        o = _number(current["open"], "OPEN")
        high = _number(current["high"], "HIGH")
        low = _number(current["low"], "LOW")
        close = _number(current["close"], "CLOSE")
        previous_high = _number(previous["high"], "PREVIOUS_HIGH")
        previous_low = _number(previous["low"], "PREVIOUS_LOW")
        if atr_value is None or atr_value <= 0 or vwap_value is None or high <= low:
            raise ValueError("TRIGGER_INDICATORS_UNAVAILABLE")
        body = abs(close - o) / (high - low)
        location = (close - low) / (high - low)
        trigger_range = high - low
        if side == "LONG":
            long_trigger_range_limit = HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR * atr_value
            if trigger_range > long_trigger_range_limit:
                raise ValueError("LONG_TRIGGER_RANGE_EXCEEDS_1_35_ATR")
            checks["long_trigger_range_within_1_35_atr"] = "PASS"
        else:
            short_trigger_range_limit = HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR * atr_value
            if trigger_range > short_trigger_range_limit:
                raise ValueError("SHORT_TRIGGER_RANGE_EXCEEDS_1_35_ATR")
            checks["short_trigger_range_within_1_35_atr"] = "PASS"
        if abs(close - vwap_value) > HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * atr_value:
            raise ValueError("TRIGGER_TOO_FAR_FROM_VWAP")
        if len(session_rows) < HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1:
            raise ValueError("INDEPENDENT_TRIGGER_VWAP_SLOPE_HISTORY_UNAVAILABLE")
        slope_window = session_rows[-(HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1):]
        slope_stamps = [normalize_epoch_seconds(row["timestamp"]) for row in slope_window]
        if any(right - left != FIVE_MINUTE_INTERVAL_SECONDS
               for left, right in zip(slope_stamps, slope_stamps[1:])):
            raise ValueError("INDEPENDENT_TRIGGER_VWAP_SLOPE_HISTORY_GAP")
        session_vwaps = _independent_session_vwap_series(session_rows)
        if session_vwaps[-1] is None or session_vwaps[-(HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1)] is None:
            raise ValueError("INDEPENDENT_TRIGGER_SESSION_VWAP_UNAVAILABLE")
        if session_vwaps[-1] != vwap_value:
            raise ValueError("INDEPENDENT_TRIGGER_SESSION_VWAP_MISMATCH")
        slope_reference = session_vwaps[-(HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1)]
        if side == "LONG":
            if close <= session_vwaps[-1]:
                raise ValueError("INDEPENDENT_TRIGGER_CLOSE_NOT_ABOVE_SESSION_VWAP")
            if session_vwaps[-1] <= slope_reference:
                raise ValueError("INDEPENDENT_TRIGGER_SESSION_VWAP_NOT_RISING")
        else:
            if close >= session_vwaps[-1]:
                raise ValueError("INDEPENDENT_TRIGGER_CLOSE_NOT_BELOW_SESSION_VWAP")
            if session_vwaps[-1] >= slope_reference:
                raise ValueError("INDEPENDENT_TRIGGER_SESSION_VWAP_NOT_FALLING")
        checks["trigger_vwap_side"] = "PASS"
        checks["trigger_vwap_slope_3_bars"] = "PASS"
        if side == "LONG":
            trigger_valid = (close > previous_high and close > o
                             and body >= HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION
                             and location >= HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM)
        else:
            trigger_valid = (close < previous_low and close < o
                             and body >= HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION
                             and location <= HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM)
        if not trigger_valid:
            raise ValueError("TRIGGER_CANDLE_CONDITIONS_NOT_MET")
        checks["trigger_candle"] = "PASS"

        # Independently reconstruct the adaptive stock-regime gates.
        # Match the producer's point-in-time daily NATR rule: latest
        # completed daily NATR versus the median of the preceding 20
        # completed daily sessions; never use the in-progress session.
        daily_rows = list(stock_daily or [])
        daily_atr_values = _series_atr(daily_rows, 14)
        daily_natr_values = []
        for daily_row, daily_atr_value in zip(daily_rows, daily_atr_values):
            daily_close = _number(daily_row["close"], "DAILY_CLOSE_FOR_NATR")
            if daily_atr_value is not None and daily_close > 0:
                daily_natr_values.append(daily_atr_value / daily_close * D(100))
        if len(daily_natr_values) < HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS + 1:
            raise ValueError("INDEPENDENT_STOCK_DAILY_NATR14_OR_PRIOR_20DAY_BASELINE_UNAVAILABLE")
        stock_daily_natr = daily_natr_values[-1]
        prior_20_daily_natr = daily_natr_values[-(HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS + 1):-1]
        ordered_natr = sorted(prior_20_daily_natr)
        middle_natr = len(ordered_natr) // 2
        median_natr = (ordered_natr[middle_natr-1] + ordered_natr[middle_natr]) / D(2)
        stock_natr = stock_daily_natr
        stock_natr_floor = max(
            HISTORICAL_STOCK_MINIMUM_NATR_PCT,
            HISTORICAL_STOCK_NATR_ADAPTIVE_MULTIPLE * median_natr,
        )
        if stock_natr < stock_natr_floor:
            raise ValueError("INDEPENDENT_STOCK_DAILY_NATR14_BELOW_ADAPTIVE_FLOOR")
        checks["stock_natr_adaptive_floor"] = "PASS"

        stock_rvol_values = _series_rvol(candles_5m, 20)
        stock_rvol = stock_rvol_values[-1] if stock_rvol_values else None
        if stock_rvol is None or stock_rvol < HISTORICAL_STOCK_MINIMUM_RVOL20:
            raise ValueError("INDEPENDENT_STOCK_RVOL20_BELOW_1_25_OR_UNAVAILABLE")
        checks["stock_rvol20"] = "PASS"

        stock_adx_values = _series_adx(candles_5m, 14)
        stock_adx = stock_adx_values[-1] if stock_adx_values else None
        if stock_adx is None or stock_adx < HISTORICAL_STOCK_MINIMUM_ADX_5M:
            raise ValueError("INDEPENDENT_STOCK_5M_ADX14_BELOW_22_OR_UNAVAILABLE")
        checks["stock_adx14_5m"] = "PASS"

        er_rows = candles_5m[-11:]
        if len(er_rows) != 11:
            raise ValueError("INDEPENDENT_STOCK_ER10_UNAVAILABLE")
        er_closes = [_number(row["close"], "STOCK_ER_CLOSE") for row in er_rows]
        er_path = sum((abs(right-left) for left, right in zip(er_closes, er_closes[1:])), D(0))
        stock_er = abs(er_closes[-1]-er_closes[0]) / er_path if er_path > 0 else D(0)
        if stock_er < HISTORICAL_STOCK_MINIMUM_ER10:
            raise ValueError("INDEPENDENT_STOCK_ER10_BELOW_0_35")
        checks["stock_er10"] = "PASS"

        orb_rows = session_rows[:HISTORICAL_STOCK_ORB_BARS]
        expected_orb_times = ("09:15", "09:20", "09:25")
        observed_orb_times = tuple(
            datetime.fromtimestamp(normalize_epoch_seconds(row["timestamp"]), _IST).strftime("%H:%M")
            for row in orb_rows
        )
        if len(orb_rows) != HISTORICAL_STOCK_ORB_BARS or observed_orb_times != expected_orb_times:
            raise ValueError("INDEPENDENT_STOCK_0915_0930_ORB_UNAVAILABLE")
        orb_high = max(_number(row["high"], "ORB_HIGH") for row in orb_rows)
        orb_low = min(_number(row["low"], "ORB_LOW") for row in orb_rows)
        if (side == "LONG" and close <= orb_high) or (side == "SHORT" and close >= orb_low):
            raise ValueError("INDEPENDENT_STOCK_ORB_BREAKOUT_NOT_CONFIRMED")
        checks["stock_0915_0930_orb_breakout"] = "PASS"

        # Circuit-limit history is explicitly unavailable by approved Option B.
        setup_diagnostics = result.get("setup_diagnostics") or {}
        circuit_evidence = setup_diagnostics.get("circuit_protection") or {}
        if (circuit_evidence.get("status") != HISTORICAL_CIRCUIT_PROTECTION_STATUS
                or circuit_evidence.get("reason") != HISTORICAL_CIRCUIT_PROTECTION_REASON):
            raise ValueError("CIRCUIT_PROTECTION_NOT_EVALUATED_EVIDENCE_MISSING")
        checks["circuit_protection"] = "NOT_EVALUATED_APPROVED_DATA_LIMITATION"

        # Production scanner signals include setup_window and 15m candles.
        # Keep compatibility for older standalone callers that predate this contract.
        setup_window = result.get("setup_window")
        if setup_window is not None and candles_15m is not None:
            setup_window = result.get("setup_window") or {}
            impulse_len = int(setup_window.get("impulse_bars") or 0)
            pullback_len = int(setup_window.get("pullback_bars") or 0)
            if impulse_len not in HISTORICAL_IMPULSE_BAR_COUNTS or pullback_len not in HISTORICAL_PULLBACK_BAR_COUNTS:
                raise ValueError("INVALID_IMPULSE_PULLBACK_WINDOW_LENGTH")
            start = len(session_rows) - (impulse_len + pullback_len + 1)
            if start < 0 or not session_rows or normalize_epoch_seconds(session_rows[-1]["timestamp"]) != normalize_epoch_seconds(current["timestamp"]):
                raise ValueError("SETUP_WINDOW_NOT_IN_CURRENT_SESSION_CANDLES")
            impulse = session_rows[start:start + impulse_len]
            pullback = session_rows[start + impulse_len:-1]
            reconstructed_window = impulse + pullback + [current]
            stamps = [normalize_epoch_seconds(row["timestamp"]) for row in reconstructed_window]
            if len(impulse) != impulse_len or len(pullback) != pullback_len or any(
                    right-left != FIVE_MINUTE_INTERVAL_SECONDS for left, right in zip(stamps, stamps[1:])):
                raise ValueError("INDEPENDENT_SETUP_WINDOW_GAP_OR_LENGTH_MISMATCH")
            impulse_open = _number(impulse[0]["open"], "IMPULSE_OPEN")
            impulse_close = _number(impulse[-1]["close"], "IMPULSE_CLOSE")
            impulse_high = max(_number(row["high"], "IMPULSE_HIGH") for row in impulse)
            impulse_low = min(_number(row["low"], "IMPULSE_LOW") for row in impulse)
            if (side == "LONG" and impulse_close <= impulse_open) or (
                    side == "SHORT" and impulse_close >= impulse_open):
                raise ValueError("IMPULSE_DIRECTION_DOES_NOT_MATCH_SIGNAL_SIDE")
            if impulse_high <= impulse_low:
                raise ValueError("IMPULSE_RANGE_INVALID")
            if side == "SHORT":
                impulse_opens = [_number(row["open"], "SHORT_IMPULSE_OPEN") for row in impulse]
                impulse_highs = [_number(row["high"], "SHORT_IMPULSE_HIGH") for row in impulse]
                impulse_lows = [_number(row["low"], "SHORT_IMPULSE_LOW") for row in impulse]
                impulse_closes = [_number(row["close"], "SHORT_IMPULSE_CLOSE") for row in impulse]
                bearish_candle_count = sum(
                    1 for opening, closing in zip(impulse_opens, impulse_closes)
                    if closing < opening
                )
                bearish_body_total = sum((
                    opening - closing
                    for opening, closing in zip(impulse_opens, impulse_closes)
                    if closing < opening
                ), D(0))
                bullish_counter_body_total = sum((
                    closing - opening
                    for opening, closing in zip(impulse_opens, impulse_closes)
                    if closing > opening
                ), D(0))
                counter_body_ratio = (
                    bullish_counter_body_total / bearish_body_total
                    if bearish_body_total > 0 else None
                )
                impulse_close_location = (
                    (impulse_closes[-1] - impulse_low) / (impulse_high - impulse_low)
                )
                lower_structure_transitions = sum(
                    1 for index in range(1, len(impulse))
                    if impulse_highs[index] < impulse_highs[index - 1]
                    and impulse_lows[index] < impulse_lows[index - 1]
                )
                minimum_lower_transitions = int((
                    D(len(impulse) - 1)
                    * HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION
                ).to_integral_value(rounding=ROUND_CEILING))
                if not (
                    impulse_highs[-1] < impulse_highs[0]
                    and impulse_lows[-1] < impulse_lows[0]
                    and lower_structure_transitions >= minimum_lower_transitions
                ):
                    raise ValueError("SHORT_IMPULSE_STRUCTURE_NOT_LOWER_HIGH_LOWER_LOW")
                if bearish_candle_count < HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES:
                    raise ValueError("SHORT_IMPULSE_HAS_TOO_FEW_BEARISH_CANDLES")
                if (
                    counter_body_ratio is None
                    or counter_body_ratio > HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO
                ):
                    raise ValueError("SHORT_IMPULSE_COUNTER_MOVEMENT_EXCESSIVE")
                if impulse_close_location > HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM:
                    raise ValueError("SHORT_IMPULSE_CLOSE_NOT_NEAR_LOW")
                checks["short_impulse_structure"] = "PASS"
                checks["short_impulse_directional_quality"] = "PASS"
            else:
                impulse_opens = [_number(row["open"], "LONG_IMPULSE_OPEN") for row in impulse]
                impulse_highs = [_number(row["high"], "LONG_IMPULSE_HIGH") for row in impulse]
                impulse_lows = [_number(row["low"], "LONG_IMPULSE_LOW") for row in impulse]
                impulse_closes = [_number(row["close"], "LONG_IMPULSE_CLOSE") for row in impulse]
                bullish_candle_count = sum(1 for opening, closing in zip(impulse_opens, impulse_closes) if closing > opening)
                bullish_body_total = sum((closing-opening for opening,closing in zip(impulse_opens,impulse_closes) if closing>opening),D(0))
                bearish_counter_body_total = sum((opening-closing for opening,closing in zip(impulse_opens,impulse_closes) if closing<opening),D(0))
                counter_body_ratio = bearish_counter_body_total / bullish_body_total if bullish_body_total > 0 else None
                impulse_close_location = (impulse_closes[-1] - impulse_low) / (impulse_high - impulse_low)
                higher_structure_transitions = sum(
                    1 for index in range(1,len(impulse))
                    if impulse_highs[index] > impulse_highs[index-1] and impulse_lows[index] > impulse_lows[index-1]
                )
                minimum_higher_transitions = int((
                    D(len(impulse)-1) * HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION
                ).to_integral_value(rounding=ROUND_CEILING))
                if not (impulse_highs[-1] > impulse_highs[0] and impulse_lows[-1] > impulse_lows[0]
                        and higher_structure_transitions >= minimum_higher_transitions):
                    raise ValueError("LONG_IMPULSE_STRUCTURE_NOT_HIGHER_HIGH_HIGHER_LOW")
                if bullish_candle_count < HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES:
                    raise ValueError("LONG_IMPULSE_HAS_TOO_FEW_BULLISH_CANDLES")
                if counter_body_ratio is None or counter_body_ratio > HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO:
                    raise ValueError("LONG_IMPULSE_COUNTER_MOVEMENT_EXCESSIVE")
                if impulse_close_location < HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM:
                    raise ValueError("LONG_IMPULSE_CLOSE_NOT_NEAR_HIGH")
                checks["long_impulse_structure"] = "PASS"
                checks["long_impulse_directional_quality"] = "PASS"
            reconstructed_pullback_low = min(_number(row["low"], "PULLBACK_LOW") for row in pullback)
            reconstructed_pullback_high = max(_number(row["high"], "PULLBACK_HIGH") for row in pullback)
            if side == "LONG" and reconstructed_pullback_low <= vwap_value:
                raise ValueError("INDEPENDENT_LONG_PULLBACK_LOW_NOT_ABOVE_SESSION_VWAP")
            if side == "SHORT" and reconstructed_pullback_high >= vwap_value:
                raise ValueError("INDEPENDENT_SHORT_PULLBACK_HIGH_NOT_BELOW_SESSION_VWAP")
            checks["stock_pullback_vwap_structure"] = "PASS"
            if side == "LONG":
                retracement = (impulse_high - reconstructed_pullback_low) / (impulse_high - impulse_low)
            else:
                retracement = (reconstructed_pullback_high - impulse_low) / (impulse_high - impulse_low)
            minimum_retracement = (
                HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT
                if side == "LONG" else HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT
            )
            if not minimum_retracement <= retracement <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT:
                raise ValueError(
                    "INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(minimum_retracement, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            checks["directional_pullback_retracement"] = "PASS"

            # Independently recheck Stage 3 stock choppiness gates.
            cross_sides = []
            cross_rows = []
            for row, row_vwap in zip(session_rows, session_vwaps):
                local_time = datetime.fromtimestamp(normalize_epoch_seconds(row["timestamp"]), _IST)
                minute_of_day = local_time.hour * 60 + local_time.minute
                if minute_of_day >= HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES and row_vwap is not None:
                    row_close = _number(row["close"], "STOCK_VWAP_CROSS_CLOSE")
                    row_reference = _number(row_vwap, "STOCK_VWAP_CROSS_REFERENCE")
                    cross_rows.append(row)
                    cross_sides.append("ABOVE" if row_close > row_reference else "BELOW" if row_close < row_reference else "AT")
            non_neutral_sides = [value for value in cross_sides if value != "AT"]
            vwap_close_crosses = sum(1 for left,right in zip(non_neutral_sides,non_neutral_sides[1:]) if left != right)
            if len(cross_rows) >= 2:
                if vwap_close_crosses > HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES:
                    raise ValueError("INDEPENDENT_STOCK_5M_VWAP_CLOSE_CROSSES_EXCEED_3")
                checks["stock_vwap_close_crossing_limit"] = "PASS"
            else:
                checks["stock_vwap_close_crossing_limit"] = "INSUFFICIENT_HISTORY_ALLOWED_BY_POLICY"

            ema20_values = _series_ema(
                [_number(row["close"], "STOCK_EMA20_CLOSE") for row in candles_5m],
                STRATEGY_EMA_PERIOD,
            )
            slope_lookback = HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS
            if (len(ema20_values) <= slope_lookback or ema20_values[-1] is None
                    or ema20_values[-(slope_lookback+1)] is None):
                raise ValueError("INDEPENDENT_STOCK_5M_EMA20_SLOPE_UNAVAILABLE")
            ema20_slope = ema20_values[-1] - ema20_values[-(slope_lookback+1)]
            if (side == "LONG" and ema20_slope <= 0) or (side == "SHORT" and ema20_slope >= 0):
                raise ValueError("INDEPENDENT_STOCK_5M_EMA20_SLOPE_FLAT_OR_OPPOSING")
            checks["stock_ema20_directional_slope"] = "PASS"
            if side == "SHORT":
                final_pullback = pullback[-1]
                rejection_open = _number(final_pullback["open"], "SHORT_PULLBACK_OPEN")
                rejection_high = _number(final_pullback["high"], "SHORT_PULLBACK_HIGH")
                rejection_low = _number(final_pullback["low"], "SHORT_PULLBACK_LOW")
                rejection_close = _number(final_pullback["close"], "SHORT_PULLBACK_CLOSE")
                rejection_range = rejection_high - rejection_low
                rejection_body = rejection_open - rejection_close
                rejection_close_location = (
                    (rejection_close - rejection_low) / rejection_range
                    if rejection_range > 0 else None
                )
                rejection_upper_wick = rejection_high - max(rejection_open, rejection_close)
                if rejection_close >= rejection_open:
                    raise ValueError("SHORT_PULLBACK_FINAL_CANDLE_NOT_BEARISH")
                if (
                    rejection_close_location is None
                    or rejection_close_location > HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM
                ):
                    raise ValueError("SHORT_PULLBACK_CLOSE_NOT_IN_LOWER_HALF")
                if (
                    rejection_body <= 0
                    or rejection_upper_wick
                    < rejection_body * HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM
                ):
                    raise ValueError("SHORT_PULLBACK_UPPER_REJECTION_WICK_TOO_SMALL")
                checks["short_pullback_rejection"] = "PASS"
            else:
                final_pullback = pullback[-1]
                rejection_open = _number(final_pullback["open"], "LONG_PULLBACK_OPEN")
                rejection_high = _number(final_pullback["high"], "LONG_PULLBACK_HIGH")
                rejection_low = _number(final_pullback["low"], "LONG_PULLBACK_LOW")
                rejection_close = _number(final_pullback["close"], "LONG_PULLBACK_CLOSE")
                rejection_range = rejection_high - rejection_low
                rejection_body = rejection_close - rejection_open
                rejection_close_location = ((rejection_close-rejection_low)/rejection_range if rejection_range>0 else None)
                rejection_lower_wick = min(rejection_open,rejection_close)-rejection_low
                if rejection_close <= rejection_open:
                    raise ValueError("LONG_PULLBACK_FINAL_CANDLE_NOT_BULLISH")
                if (rejection_close_location is None
                        or rejection_close_location < HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM):
                    raise ValueError("LONG_PULLBACK_CLOSE_NOT_IN_UPPER_HALF")
                if (rejection_body <= 0 or rejection_lower_wick
                        < rejection_body * HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM):
                    raise ValueError("LONG_PULLBACK_LOWER_REJECTION_WICK_TOO_SMALL")
                checks["long_pullback_rejection"] = "PASS"
            if candles_15m is None or len(candles_15m) < MINIMUM_15M_CONTEXT_BARS:
                raise ValueError("INDEPENDENT_15M_ADX_INPUT_UNAVAILABLE")
            adx_value = (
                _number(reference_indicators["adx14_15m"], "REFERENCE_ADX14_15M")
                if reference_indicators.get("adx14_15m") is not None
                else _reference_adx(candles_15m, STRATEGY_ADX_PERIOD)
            )
            if adx_value is None or adx_value < HISTORICAL_MINIMUM_ADX_15M:
                raise ValueError(
                    f"INDEPENDENT_15M_ADX_BELOW_{_historical_policy_reason_token(HISTORICAL_MINIMUM_ADX_15M)}"
                )
            independent_adx_values = _series_adx(candles_15m, STRATEGY_ADX_PERIOD)
            required_adx_bars = HISTORICAL_ADX_CONFIRMATION_BARS
            recent_adx_values = independent_adx_values[-required_adx_bars:]
            if (len(recent_adx_values) != required_adx_bars
                    or any(value is None or value < HISTORICAL_MINIMUM_ADX_15M for value in recent_adx_values)):
                raise ValueError("INDEPENDENT_15M_ADX_PERSISTENCE_NOT_CONFIRMED")
            checks["independent_15m_adx_persistence"] = "PASS"

            # Rebuild every historical score component from raw point-in-time
            # inputs and independently reconstructed candle/indicator evidence.
            # Do not trust the producer's module_scores as the source of truth.
            if relative_strength is None or time_of_day_rvol is None:
                raise ValueError("INDEPENDENT_SCORE_RAW_INPUTS_UNAVAILABLE")
            supplied_rs = _number(relative_strength, "RELATIVE_STRENGTH_INPUT")
            supplied_rvol = _number(time_of_day_rvol, "TIME_OF_DAY_RVOL_INPUT")
            if not HISTORICAL_SCORE_COMPONENT_MINIMUM <= supplied_rs <= HISTORICAL_SCORE_COMPONENT_MAXIMUM or supplied_rvol <= 0:
                raise ValueError("INDEPENDENT_SCORE_RAW_INPUTS_INVALID")
            if stock_daily is None or index_daily is None or rvol_candles is None:
                raise ValueError("INDEPENDENT_RAW_HISTORY_NOT_PROVIDED")
            rs_input = _independent_relative_strength(stock_daily, index_daily)
            rvol_input = _independent_time_of_day_rvol(
                rvol_candles, current["timestamp"], expected_rvol_sessions,
                holidays, special_sessions)
            if abs(rs_input - supplied_rs) > HISTORICAL_SCORE_VALIDATION_TOLERANCE:
                raise ValueError("INDEPENDENT_RELATIVE_STRENGTH_INPUT_MISMATCH")
            if abs(rvol_input - supplied_rvol) > HISTORICAL_SCORE_VALIDATION_TOLERANCE:
                raise ValueError("INDEPENDENT_TIME_OF_DAY_RVOL_INPUT_MISMATCH")
            checks["independent_raw_relative_strength"] = "PASS"
            checks["independent_raw_time_of_day_rvol"] = "PASS"
            if result.get("time_of_day_rvol") is None or (
                    _number(result["time_of_day_rvol"], "RESULT_TIME_OF_DAY_RVOL") != rvol_input):
                raise ValueError("TIME_OF_DAY_RVOL_INPUT_MISMATCH")
            if spread_pct is not None and _number(spread_pct, "SPREAD_PCT_INPUT") < 0:
                raise ValueError("SPREAD_PCT_INPUT_INVALID")

            expected_components = {
                "adx_momentum": max(HISTORICAL_SCORE_COMPONENT_MINIMUM, min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, HISTORICAL_ADX_SCORE_BASE + (adx_value - HISTORICAL_ADX_SCORE_ANCHOR) * HISTORICAL_ADX_SCORE_POINTS_PER_UNIT)),
                "dual_relative_strength": rs_input if side == "LONG" else HISTORICAL_SCORE_COMPONENT_MAXIMUM - rs_input,
                "time_of_day_rvol": min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, rvol_input / HISTORICAL_RVOL_SCORE_NORMALIZER * HISTORICAL_SCORE_COMPONENT_MAXIMUM),
                "golden_retracement": max(HISTORICAL_SCORE_COMPONENT_MINIMUM, HISTORICAL_SCORE_COMPONENT_MAXIMUM - abs(retracement - HISTORICAL_PULLBACK_SCORE_CENTER) * HISTORICAL_PULLBACK_SCORE_SCALE),
            }
            body_score = min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, abs(close - o) / (high - low) / HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION * HISTORICAL_SCORE_COMPONENT_MAXIMUM)
            close_score = (
                (location - HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR) / HISTORICAL_CANDLE_CLOSE_SCORE_RANGE * HISTORICAL_SCORE_COMPONENT_MAXIMUM
                if side == "LONG" else
                (HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR - location) / HISTORICAL_CANDLE_CLOSE_SCORE_RANGE * HISTORICAL_SCORE_COMPONENT_MAXIMUM
            )
            close_score = max(HISTORICAL_SCORE_COMPONENT_MINIMUM, min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, close_score))
            spread_score = HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE if spread_pct is None else (
                HISTORICAL_SPREAD_SCORE_BASE / (D(1) + _number(spread_pct, "SPREAD_PCT_INPUT"))
            )
            expected_components["candle_conviction_spread"] = (
                body_score * HISTORICAL_CANDLE_BODY_SCORE_WEIGHT
                + close_score * HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT
                + spread_score * HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT
            )
            tolerance = HISTORICAL_SCORE_VALIDATION_TOLERANCE
            for component_name, expected_value in expected_components.items():
                supplied_value = _number(modules[component_name], component_name)
                if not HISTORICAL_SCORE_COMPONENT_MINIMUM <= supplied_value <= HISTORICAL_SCORE_COMPONENT_MAXIMUM:
                    raise ValueError(f"{component_name.upper()}_OUT_OF_RANGE")
                if abs(supplied_value - expected_value) > tolerance:
                    raise ValueError(f"{component_name.upper()}_COMPONENT_MISMATCH")
                checks[f"score_component_{component_name}"] = "PASS"

            independent_composite = sum((
                expected_components[name] * weight / HISTORICAL_SCORE_COMPONENT_MAXIMUM
                for name, weight in weights.items()
            ), D(0))
            if abs(independent_composite - score) > tolerance:
                raise ValueError("INDEPENDENT_COMPOSITE_SCORE_MISMATCH")
            checks["impulse_pullback_reconstruction"] = "PASS"
            checks["independent_15m_adx"] = "PASS"
            checks["independent_score_components"] = "PASS"
            
        # Validate the structural stop from the setup itself.
        if setup_window is not None and candles_15m is not None:
            pullback_low = reconstructed_pullback_low
            pullback_high = reconstructed_pullback_high
        else:
            pullback_low = _number(result.get("pullback_low"), "PULLBACK_LOW")
            pullback_high = _number(result.get("pullback_high"), "PULLBACK_HIGH")
        raw_stop = (pullback_low - HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE * atr_value if side == "LONG"
                    else pullback_high + HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE * atr_value)
        stop_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_stop = (raw_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if ((side == "LONG" and expected_stop >= entry)
                or (side == "SHORT" and expected_stop <= entry) or expected_stop <= 0):
            raise ValueError("STOP_NOT_BEYOND_SETUP_INVALIDATION")
        minimum_stop_distance = max(
            atr_value,
            entry * HISTORICAL_MINIMUM_STOP_DISTANCE_PCT / D(100),
        )
        maximum_stop_distance = entry * HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT / D(100)
        if minimum_stop_distance > maximum_stop_distance:
            raise ValueError("STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM")
        if abs(entry - expected_stop) < minimum_stop_distance:
            adjusted_stop = entry - minimum_stop_distance if side == "LONG" else entry + minimum_stop_distance
            expected_stop = (adjusted_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if stop != expected_stop:
            raise ValueError("STRUCTURAL_STOP_DOES_NOT_MATCH_PULLBACK_ATR_AND_MINIMUM_DISTANCE")
        if abs(entry - stop) > maximum_stop_distance:
            raise ValueError(
                "STOP_DISTANCE_EXCEEDS_"
                f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT)}_PERCENT_MAXIMUM"
            )
        checks["structural_stop"] = "PASS"

        return {"status": "PASS", "valid": True, "checks": checks,
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {"status": "FAIL", "valid": False, "checks": checks,
                "failure_reason": str(exc) or "DECISION_VALIDATION_FAILED",
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}

