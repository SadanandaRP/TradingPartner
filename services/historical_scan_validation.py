"""Independent historical entry-decision validator; live validator is untouched."""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from datetime import time, datetime, date
from zoneinfo import ZoneInfo
from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.scan_validation import (_number, _reference_ema, _reference_atr, _reference_vwap, _reference_adx, _independent_intraday_structure_evidence)
from services.historical_replay_policy import (
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT, HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
    MINIMUM_15M_CONTEXT_BARS, HISTORICAL_IMPULSE_BAR_COUNTS,
    HISTORICAL_PULLBACK_BAR_COUNTS, HISTORICAL_MINIMUM_ADX_15M,
    HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR,
    STRATEGY_FAST_EMA_PERIOD, STRATEGY_EMA_PERIOD,
    HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR,
    HISTORICAL_MINIMUM_STRUCTURE_TRANSITION_FRACTION,
    HISTORICAL_IMPULSE_DISPLACEMENT_SCORE_SCALE_ATR,
    HISTORICAL_EMA_ALIGNMENT_SPREAD_SCORE_SCALE_ATR,
    HISTORICAL_TRIGGER_BODY_SCORE_FULL_SCALE_FRACTION,
    HISTORICAL_TRIGGER_CLOSE_SCORE_FULL_SCALE_FRACTION,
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
    FIVE_MINUTE_INTERVAL_SECONDS, FIVE_MINUTE_INTERVAL_MINUTES,
    STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD,
    TIME_OF_DAY_RVOL_SESSIONS,
    HISTORICAL_MINIMUM_TIME_OF_DAY_RVOL,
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


def validate_historical_setup_decision(result, candles_5m, *, minimum_score, tick_size, baseline_minimum_score=None, candles_15m=None,
                            reference_indicators=None, relative_strength=None,
                            time_of_day_rvol=None, spread_pct=None, stock_daily=None, index_daily=None, rvol_candles=None, expected_rvol_sessions=None, holidays=None, special_sessions=None):
    """Independently verify the arithmetic and trigger conditions of a SIGNAL.

    Independently verify entry, trigger, score and structural-stop arithmetic.
    """
    if str((result or {}).get("status", "")).upper() != "SIGNAL":
        return {"status": "NOT_APPLICABLE", "valid": True, "checks": {}}
    checks = {}
    baseline_eligibility = None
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
        generation_floor = _number(minimum_score, "MINIMUM_SCORE")
        if score < generation_floor:
            raise ValueError("SCORE_BELOW_CANDIDATE_GENERATION_FLOOR")
        checks["candidate_generation_score_floor"] = "PASS"
        if baseline_minimum_score is not None:
            baseline_floor = _number(
                baseline_minimum_score, "REGIME_BASELINE_MINIMUM_SCORE"
            )
            baseline_passed = score >= baseline_floor
            baseline_eligibility = {
                "eligible": baseline_passed,
                "status": "PASS" if baseline_passed else "REJECTED_BELOW_REGIME_SCORE_THRESHOLD",
                "score": str(score),
                "minimum_score_required": str(baseline_floor),
            }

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
        if side == "SHORT":
            short_trigger_range = high - low
            short_trigger_range_limit = HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR * atr_value
            if short_trigger_range > short_trigger_range_limit:
                raise ValueError("SHORT_TRIGGER_RANGE_EXCEEDS_1_35_ATR")
            checks["short_trigger_range_within_1_35_atr"] = "PASS"
        if abs(close - vwap_value) > HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * atr_value:
            raise ValueError("TRIGGER_TOO_FAR_FROM_VWAP")
        if side == "LONG":
            if close <= vwap_value:
                raise ValueError("INDEPENDENT_TRIGGER_CLOSE_NOT_ABOVE_SESSION_VWAP")
        elif close >= vwap_value:
            raise ValueError("INDEPENDENT_TRIGGER_CLOSE_NOT_BELOW_SESSION_VWAP")
        checks["trigger_vwap_side"] = "PASS"
        ema9 = _reference_ema(candles_5m, STRATEGY_FAST_EMA_PERIOD)
        ema20 = _reference_ema(candles_5m, STRATEGY_EMA_PERIOD)
        ema9_previous = _reference_ema(candles_5m[:-1], STRATEGY_FAST_EMA_PERIOD)
        ema20_previous = _reference_ema(candles_5m[:-1], STRATEGY_EMA_PERIOD)
        if None in (ema9, ema20, ema9_previous, ema20_previous):
            raise ValueError("INDEPENDENT_DUAL_EMA_HISTORY_UNAVAILABLE")
        ema_alignment_valid = (
            close > ema9 > ema20 and ema9 > ema9_previous and ema20 > ema20_previous
            if side == "LONG" else
            close < ema9 < ema20 and ema9 < ema9_previous and ema20 < ema20_previous
        )
        if not ema_alignment_valid:
            raise ValueError("INDEPENDENT_EMA9_EMA20_ALIGNMENT_FAILED")
        checks["dual_ema_directional_alignment"] = "PASS"
        ema_spread_atr = abs(ema9 - ema20) / atr_value
        ema_component_score = min(D(100), ema_spread_atr / HISTORICAL_EMA_ALIGNMENT_SPREAD_SCORE_SCALE_ATR * D(100))
        vwap_distance_atr = abs(close - vwap_value) / atr_value
        vwap_proximity_score = max(D(0), D(100) - vwap_distance_atr / HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * D(100))
        ema_alignment_score = (ema_component_score + vwap_proximity_score) / D(2)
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
            impulse_opens = [_number(row["open"], "IMPULSE_OPEN") for row in impulse]
            impulse_highs = [_number(row["high"], "IMPULSE_HIGH") for row in impulse]
            impulse_lows = [_number(row["low"], "IMPULSE_LOW") for row in impulse]
            impulse_closes = [_number(row["close"], "IMPULSE_CLOSE") for row in impulse]
            impulse_displacement = (
                impulse_closes[-1] - impulse_opens[0] if side == "LONG"
                else impulse_opens[0] - impulse_closes[-1]
            )
            impulse_displacement_atr = impulse_displacement / atr_value
            directional_transitions = 0
            for index in range(1, len(impulse)):
                if side == "LONG":
                    advancing = impulse_highs[index] > impulse_highs[index - 1] and impulse_lows[index] > impulse_lows[index - 1]
                else:
                    advancing = impulse_highs[index] < impulse_highs[index - 1] and impulse_lows[index] < impulse_lows[index - 1]
                if advancing:
                    directional_transitions += 1
            minimum_transitions = int((
                D(len(impulse) - 1) * HISTORICAL_MINIMUM_STRUCTURE_TRANSITION_FRACTION
            ).to_integral_value(rounding=ROUND_CEILING))
            endpoint_structure_valid = (
                impulse_highs[-1] > impulse_highs[0] and impulse_lows[-1] > impulse_lows[0]
                if side == "LONG" else
                impulse_highs[-1] < impulse_highs[0] and impulse_lows[-1] < impulse_lows[0]
            )
            if not endpoint_structure_valid or directional_transitions < minimum_transitions:
                raise ValueError("INDEPENDENT_IMPULSE_STRUCTURE_NOT_CONFIRMED")
            if impulse_displacement_atr < HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR:
                raise ValueError("INDEPENDENT_IMPULSE_DISPLACEMENT_BELOW_0_10_ATR")
            transition_fraction = D(directional_transitions) / D(len(impulse) - 1)
            displacement_score = min(D(100), max(D(0),
                impulse_displacement_atr / HISTORICAL_IMPULSE_DISPLACEMENT_SCORE_SCALE_ATR * D(100)))
            price_structure_score = (transition_fraction * D(100) + displacement_score) / D(2)
            reconstructed_pullback_low = min(_number(row["low"], "PULLBACK_LOW") for row in pullback)
            reconstructed_pullback_high = max(_number(row["high"], "PULLBACK_HIGH") for row in pullback)
            if side == "LONG":
                retracement = (impulse_high - reconstructed_pullback_low) / (impulse_high - impulse_low)
            else:
                retracement = (reconstructed_pullback_high - impulse_low) / (impulse_high - impulse_low)
            if not HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT <= retracement <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT:
                raise ValueError(
                    "INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            pullback_structure_valid = (
                reconstructed_pullback_low > impulse_low if side == "LONG"
                else reconstructed_pullback_high < impulse_high
            )
            if not pullback_structure_valid:
                raise ValueError("INDEPENDENT_PULLBACK_STRUCTURE_NOT_CONFIRMED")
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
            directional_rs_score = rs_input if side == "LONG" else HISTORICAL_SCORE_COMPONENT_MAXIMUM - rs_input
            if abs(rvol_input - supplied_rvol) > HISTORICAL_SCORE_VALIDATION_TOLERANCE:
                raise ValueError("INDEPENDENT_TIME_OF_DAY_RVOL_INPUT_MISMATCH")
            if rvol_input < HISTORICAL_MINIMUM_TIME_OF_DAY_RVOL:
                raise ValueError("TIME_OF_DAY_RVOL_BELOW_0_80")
            checks["minimum_time_of_day_rvol_0_80"] = "PASS"
            checks["independent_raw_relative_strength"] = "PASS"
            checks["independent_raw_time_of_day_rvol"] = "PASS"
            if result.get("time_of_day_rvol") is None or (
                    _number(result["time_of_day_rvol"], "RESULT_TIME_OF_DAY_RVOL") != rvol_input):
                raise ValueError("TIME_OF_DAY_RVOL_INPUT_MISMATCH")
            if spread_pct is not None and _number(spread_pct, "SPREAD_PCT_INPUT") < 0:
                raise ValueError("SPREAD_PCT_INPUT_INVALID")

            body_fraction = abs(close - o) / (high - low)
            location = (close - low) / (high - low)
            pullback_score = max(D(0), D(100) - abs(retracement - HISTORICAL_PULLBACK_SCORE_CENTER) * HISTORICAL_PULLBACK_SCORE_SCALE)
            body_score = min(D(100), body_fraction / HISTORICAL_TRIGGER_BODY_SCORE_FULL_SCALE_FRACTION * D(100))
            directional_location = location if side == "LONG" else D(1) - location
            close_score = min(D(100), directional_location / HISTORICAL_TRIGGER_CLOSE_SCORE_FULL_SCALE_FRACTION * D(100))
            pullback_trigger_score = (pullback_score + body_score + close_score) / D(3)
            expected_components = {
                "price_structure_trend": price_structure_score,
                "relative_strength": directional_rs_score,
                "vwap_ema_alignment": ema_alignment_score,
                "adx_momentum": max(HISTORICAL_SCORE_COMPONENT_MINIMUM, min(
                    HISTORICAL_SCORE_COMPONENT_MAXIMUM,
                    HISTORICAL_ADX_SCORE_BASE + (adx_value - HISTORICAL_ADX_SCORE_ANCHOR) * HISTORICAL_ADX_SCORE_POINTS_PER_UNIT)),
                "time_of_day_rvol": min(HISTORICAL_SCORE_COMPONENT_MAXIMUM,
                    rvol_input / HISTORICAL_RVOL_SCORE_NORMALIZER * HISTORICAL_SCORE_COMPONENT_MAXIMUM),
                "pullback_trigger_quality": pullback_trigger_score,
            }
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
            checks["dual_ema_and_impulse_structure"] = "PASS"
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

        return {
            "status": (
                "PASS_CANDIDATE_ONLY"
                if baseline_eligibility is not None and not baseline_eligibility["eligible"]
                else "PASS"
            ),
            "valid": True,
            "checks": checks,
            "baseline_eligibility": baseline_eligibility,
            "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC",
        }
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {
            "status": "FAIL",
            "valid": False,
            "checks": checks,
            "baseline_eligibility": baseline_eligibility,
            "failure_reason": str(exc) or "DECISION_VALIDATION_FAILED",
            "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC",
        }

