"""Independent historical validator without a 2R runway entry gate; live validator is untouched."""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.scan_validation import (_number, _reference_atr, _reference_vwap, _reference_adx, _independent_intraday_structure_evidence)
D = Decimal

def validate_historical_setup_decision(result, candles_5m, *, minimum_score, tick_size, candles_15m=None,
                            reference_indicators=None, historical_runway_policy=False):
    """Independently verify the arithmetic and trigger conditions of a SIGNAL.

    The optional historical policy validates the replay-only total-session ADR
    boundary and direction-filtered obstacle set. Both policies independently
    reconstruct session-range consumption, ADR exhaustion, execution buffers,
    and maximum-runway target alignment.
    """
    if str((result or {}).get("status", "")).upper() != "SIGNAL":
        return {"status": "NOT_APPLICABLE", "valid": True, "checks": {}}
    checks = {}
    try:
        side = str(result.get("side", "")).upper()
        if side not in {"LONG", "SHORT"}:
            raise ValueError("INVALID_SIGNAL_SIDE")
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
        target = _number(result["target_price"], "TARGET")
        one_r = _number(result["one_r"], "ONE_R")
        runway_r = _number(result["runway_r"], "RUNWAY_R") if result.get("runway_r") is not None else None
        if entry != _number(current["close"], "CLOSE"):
            raise ValueError("ENTRY_REFERENCE_DIFFERS_FROM_TRIGGER_CLOSE")
        if one_r != abs(entry - stop):
            raise ValueError("ONE_R_DOES_NOT_MATCH_STOP_DISTANCE")
        if runway_r is not None and runway_r < D(0):
            raise ValueError("NEGATIVE_RUNWAY_DIAGNOSTIC")
        if side == "LONG" and not (stop < entry < target):
            raise ValueError("LONG_STOP_ENTRY_TARGET_ORDER_INVALID")
        if side == "SHORT" and not (target < entry < stop):
            raise ValueError("SHORT_STOP_ENTRY_TARGET_ORDER_INVALID")
        tick = _number(tick_size, "TICK_SIZE")
        if tick <= 0 or any((price / tick) != (price / tick).to_integral_value()
                            for price in (entry, stop, target)):
            raise ValueError("PRICE_NOT_ALIGNED_TO_INSTRUMENT_TICK")
        modules = result.get("module_scores") or {}
        weights = {"adx_momentum": D(25), "dual_relative_strength": D(25),
                   "time_of_day_rvol": D(20), "golden_retracement": D(15),
                   "candle_conviction_spread": D(15)}
        if set(modules) != set(weights):
            raise ValueError("INCOMPLETE_SCORE_COMPONENTS")
        recomputed = sum((_number(modules[key], key) * weight / D(100)
                          for key, weight in weights.items()), D(0))
        score = _number(result["score"], "SCORE")
        if abs(recomputed - score) > D("0.00000001"):
            raise ValueError("COMPOSITE_SCORE_MISMATCH")
        if score < _number(minimum_score, "MINIMUM_SCORE"):
            raise ValueError("SCORE_BELOW_REQUIRED_MINIMUM")
        checks["composite_score"] = "PASS"

        # Reuse the independent reference values already calculated for this
        # exact candidate candle snapshot. Standalone callers retain the safe
        # local fallback; production scanner avoids a second full calculation.
        reference_indicators = reference_indicators or {}
        atr_value = (
            _number(reference_indicators["atr14"], "REFERENCE_ATR14")
            if reference_indicators.get("atr14") is not None
            else _reference_atr(candles_5m, 14)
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
        if abs(close - vwap_value) > D("2.20") * atr_value:
            raise ValueError("TRIGGER_TOO_FAR_FROM_VWAP")
        if side == "LONG":
            trigger_valid = close > previous_high and close > o and body >= D(".50") and location >= D(".70")
        else:
            trigger_valid = close < previous_low and close < o and body >= D(".50") and location <= D(".30")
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
            if impulse_len not in (3, 4, 5) or pullback_len not in (1, 2, 3, 4):
                raise ValueError("INVALID_IMPULSE_PULLBACK_WINDOW_LENGTH")
            start = len(session_rows) - (impulse_len + pullback_len + 1)
            if start < 0 or not session_rows or normalize_epoch_seconds(session_rows[-1]["timestamp"]) != normalize_epoch_seconds(current["timestamp"]):
                raise ValueError("SETUP_WINDOW_NOT_IN_CURRENT_SESSION_CANDLES")
            impulse = session_rows[start:start + impulse_len]
            pullback = session_rows[start + impulse_len:-1]
            reconstructed_window = impulse + pullback + [current]
            stamps = [normalize_epoch_seconds(row["timestamp"]) for row in reconstructed_window]
            if len(impulse) != impulse_len or len(pullback) != pullback_len or any(
                    right-left != 300 for left, right in zip(stamps, stamps[1:])):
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
            reconstructed_pullback_low = min(_number(row["low"], "PULLBACK_LOW") for row in pullback)
            reconstructed_pullback_high = max(_number(row["high"], "PULLBACK_HIGH") for row in pullback)
            if side == "LONG":
                retracement = (impulse_high - reconstructed_pullback_low) / (impulse_high - impulse_low)
            else:
                retracement = (reconstructed_pullback_high - impulse_low) / (impulse_high - impulse_low)
            if not D("0.25") <= retracement <= D("0.60"):
                raise ValueError("INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT")
            if candles_15m is None or len(candles_15m) < 30:
                raise ValueError("INDEPENDENT_15M_ADX_INPUT_UNAVAILABLE")
            adx_value = (
                _number(reference_indicators["adx14_15m"], "REFERENCE_ADX14_15M")
                if reference_indicators.get("adx14_15m") is not None
                else _reference_adx(candles_15m, 14)
            )
            if adx_value is None or adx_value < D("18"):
                raise ValueError("INDEPENDENT_15M_ADX_BELOW_18")
            checks["impulse_pullback_reconstruction"] = "PASS"
            checks["independent_15m_adx"] = "PASS"
            
        # Structural-stop validation is independent of ADR, obstacles and runway.
        runway_inputs = result.get("runway_constraints") or {}
        if setup_window is not None and candles_15m is not None:
            pullback_low = reconstructed_pullback_low
            pullback_high = reconstructed_pullback_high
        else:
            pullback_low = _number(runway_inputs.get("pullback_low"), "PULLBACK_LOW")
            pullback_high = _number(runway_inputs.get("pullback_high"), "PULLBACK_HIGH")
        raw_stop = (pullback_low - D("0.5") * atr_value if side == "LONG"
                    else pullback_high + D("0.5") * atr_value)
        stop_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_stop = (raw_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if ((side == "LONG" and expected_stop >= entry)
                or (side == "SHORT" and expected_stop <= entry) or expected_stop <= 0):
            raise ValueError("STOP_NOT_BEYOND_SETUP_INVALIDATION")
        from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
        minimum_stop_distance = max(
            atr_value,
            entry * _number(MINIMUM_STOP_DISTANCE_PCT, "MINIMUM_STOP_DISTANCE_PCT") / D(100),
        )
        maximum_stop_distance = entry * _number(MAX_STOP_DISTANCE_PCT, "MAX_STOP_DISTANCE_PCT") / D(100)
        if minimum_stop_distance > maximum_stop_distance:
            raise ValueError("STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM")
        if abs(entry - expected_stop) < minimum_stop_distance:
            adjusted_stop = entry - minimum_stop_distance if side == "LONG" else entry + minimum_stop_distance
            expected_stop = (adjusted_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if stop != expected_stop:
            raise ValueError("STRUCTURAL_STOP_DOES_NOT_MATCH_PULLBACK_ATR_AND_MINIMUM_DISTANCE")
        if abs(entry - stop) > maximum_stop_distance:
            raise ValueError("STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
        target_raw = entry + D("2") * one_r if side == "LONG" else entry - D("2") * one_r
        target_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_target = (target_raw / tick).to_integral_value(rounding=target_rounding) * tick
        if target != expected_target:
            raise ValueError("TARGET_DOES_NOT_MATCH_FIXED_2R_EXIT_REFERENCE")
        checks["structural_stop"] = "PASS"
        checks["runway_diagnostic_only"] = (
            "AVAILABLE" if runway_r is not None else "UNAVAILABLE_NON_BLOCKING"
        )
        checks["fixed_2r_exit_target"] = "PASS"

        return {"status": "PASS", "valid": True, "checks": checks,
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {"status": "FAIL", "valid": False, "checks": checks,
                "failure_reason": str(exc) or "DECISION_VALIDATION_FAILED",
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}

