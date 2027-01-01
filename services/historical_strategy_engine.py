"""Historical-only evaluator; shared live strategy code remains unchanged."""
from __future__ import annotations
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING, InvalidOperation
from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.strategy_engine import (
    dec, ema, atr, vwap, relative_volume, adx, setup_no_signal_reason,
    _setup_input_diagnostics as _shared_setup_input_diagnostics,
)
from services.historical_replay_policy import (
    BASELINE_SCORE_THRESHOLD,
    HISTORICAL_REGIME_SCORE_THRESHOLDS,
    HISTORICAL_SCORE_POLICY_LABEL,
    STRATEGY_FAST_EMA_PERIOD, STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD, STRATEGY_RVOL_PERIOD,
    FIVE_MINUTE_INTERVAL_SECONDS,
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT, HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
    INDICATOR_WARMUP_5M_BARS, MINIMUM_15M_CONTEXT_BARS, SESSION_WARMUP_5M_BARS,
    HISTORICAL_IMPULSE_BAR_COUNTS, HISTORICAL_PULLBACK_BAR_COUNTS,
    HISTORICAL_MINIMUM_ADX_15M,
    HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR,
    HISTORICAL_MINIMUM_STRUCTURE_TRANSITION_FRACTION,
    HISTORICAL_IMPULSE_DISPLACEMENT_SCORE_SCALE_ATR,
    HISTORICAL_EMA_ALIGNMENT_SPREAD_SCORE_SCALE_ATR,
    HISTORICAL_TRIGGER_BODY_SCORE_FULL_SCALE_FRACTION,
    HISTORICAL_TRIGGER_CLOSE_SCORE_FULL_SCALE_FRACTION,
    HISTORICAL_MINIMUM_TIME_OF_DAY_RVOL,
    HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR,
    HISTORICAL_SHORT_MINIMUM_BREAKOUT_DISPLACEMENT_ATR,
    HISTORICAL_SHORT_MINIMUM_DIRECTIONAL_RELATIVE_STRENGTH_SCORE,
    HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
    HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO,
    HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION,
    HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM,
    HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
    HISTORICAL_SCORE_WEIGHTS, HISTORICAL_SCORE_COMPONENT_MINIMUM,
    HISTORICAL_SCORE_COMPONENT_MAXIMUM,
    HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE,
    HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT,
    HISTORICAL_ADX_SCORE_BASE, HISTORICAL_ADX_SCORE_ANCHOR,
    HISTORICAL_ADX_SCORE_POINTS_PER_UNIT, HISTORICAL_RVOL_SCORE_NORMALIZER,
    HISTORICAL_PULLBACK_SCORE_CENTER, HISTORICAL_PULLBACK_SCORE_SCALE,
    HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION,
    HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR,
    HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR,
    HISTORICAL_CANDLE_CLOSE_SCORE_RANGE,
    HISTORICAL_CANDLE_BODY_SCORE_WEIGHT, HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT,
    HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT, HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE,
    HISTORICAL_SPREAD_SCORE_BASE,
)

D = Decimal


def historical_relative_strength_score(stock_daily, index_daily, lookback):
    """Historical-only NIFTY-relative return score; independent of live market helpers."""
    if len(stock_daily) <= lookback or len(index_daily) <= lookback:
        return None
    stock_old = dec(stock_daily[-lookback - 1]["close"])
    stock_new = dec(stock_daily[-1]["close"])
    index_old = dec(index_daily[-lookback - 1]["close"])
    index_new = dec(index_daily[-1]["close"])
    if stock_old <= 0 or index_old <= 0:
        return None
    stock_return = (stock_new / stock_old - D(1)) * D(100)
    index_return = (index_new / index_old - D(1)) * D(100)
    excess_return = stock_return - index_return
    return max(
        HISTORICAL_SCORE_COMPONENT_MINIMUM,
        min(
            HISTORICAL_SCORE_COMPONENT_MAXIMUM,
            HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE
            + excess_return * HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT,
        ),
    )


def _historical_policy_reason_token(value, *, percentage=False):
    scaled = dec(value) * (D(100) if percentage else D(1))
    return format(scaled.normalize(), "f").replace(".", "_")


def score_signal(parts):
    """Frozen historical composite score; independent of live strategy weights."""
    weights = dict(HISTORICAL_SCORE_WEIGHTS)
    if set(parts) != set(weights):
        raise ValueError("all configured historical score components are required")
    total = D(0)
    for key, weight in weights.items():
        value = dec(parts[key])
        if not HISTORICAL_SCORE_COMPONENT_MINIMUM <= value <= HISTORICAL_SCORE_COMPONENT_MAXIMUM:
            raise ValueError(f"{key} score must be within the historical 0..100 range")
        total += value * D(weight) / HISTORICAL_SCORE_COMPONENT_MAXIMUM
    return total


def directional_relative_strength_score(relative_strength, side):
    value = dec(relative_strength)
    if not HISTORICAL_SCORE_COMPONENT_MINIMUM <= value <= HISTORICAL_SCORE_COMPONENT_MAXIMUM:
        raise ValueError("relative_strength must be between 0 and 100")
    normalized_side = str(side).upper()
    if normalized_side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    return value if normalized_side == "LONG" else HISTORICAL_SCORE_COMPONENT_MAXIMUM - value


def adx_momentum_score(adx_value):
    value = dec(adx_value)
    return max(
        HISTORICAL_SCORE_COMPONENT_MINIMUM,
        min(
            HISTORICAL_SCORE_COMPONENT_MAXIMUM,
            HISTORICAL_ADX_SCORE_BASE
            + (value - HISTORICAL_ADX_SCORE_ANCHOR) * HISTORICAL_ADX_SCORE_POINTS_PER_UNIT,
        ),
    )


def candle_conviction_spread_score(side, candle, spread_pct):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    opening, high, low, close = [dec(candle[key]) for key in ("open", "high", "low", "close")]
    spread = None if spread_pct is None else dec(spread_pct)
    if high <= low or (spread is not None and spread < 0):
        raise ValueError("invalid historical trigger candle or spread")
    body = min(
        HISTORICAL_SCORE_COMPONENT_MAXIMUM,
        abs(close - opening) / (high - low)
        / HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION
        * HISTORICAL_SCORE_COMPONENT_MAXIMUM,
    )
    location = (close - low) / (high - low)
    close_score = (
        (location - HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR)
        / HISTORICAL_CANDLE_CLOSE_SCORE_RANGE * HISTORICAL_SCORE_COMPONENT_MAXIMUM
        if side == "LONG" else
        (HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR - location)
        / HISTORICAL_CANDLE_CLOSE_SCORE_RANGE * HISTORICAL_SCORE_COMPONENT_MAXIMUM
    )
    close_score = max(
        HISTORICAL_SCORE_COMPONENT_MINIMUM,
        min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, close_score),
    )
    spread_score = (
        HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE if spread is None
        else HISTORICAL_SPREAD_SCORE_BASE / (D(1) + spread)
    )
    return (
        body * HISTORICAL_CANDLE_BODY_SCORE_WEIGHT
        + close_score * HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT
        + spread_score * HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT
    )


def trigger_diagnostic(side, candle, previous, atr14, vwap_value):
    opening, high, low, close = [dec(candle[key]) for key in ("open", "high", "low", "close")]
    valid = high > low
    body = abs(close - opening) / (high - low) if valid else None
    location = (close - low) / (high - low) if valid else None
    distance = abs(close - dec(vwap_value)) if vwap_value is not None else None
    limit = HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * dec(atr14) if atr14 is not None and dec(atr14) > 0 else None
    trigger_range = high - low if valid else None
    short_limit = HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR * dec(atr14) if atr14 is not None and dec(atr14) > 0 else None
    checks = {
        "candle_range_valid": valid,
        "atr_available": atr14 is not None and dec(atr14) > 0,
        "vwap_available": vwap_value is not None,
        "previous_bar_break": close > dec(previous["high"]) if side == "LONG" else close < dec(previous["low"]),
        "body_at_least_50pct": body is not None and body >= HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
        "close_location": location is not None and (location >= HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM if side == "LONG" else location <= HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
        "vwap_distance_within_2_2_atr": distance is not None and limit is not None and distance <= limit,
        "vwap_side": vwap_value is not None and (close > dec(vwap_value) if side == "LONG" else close < dec(vwap_value)),
    }
    if side == "SHORT":
        checks["short_trigger_range_within_limit"] = trigger_range is not None and short_limit is not None and trigger_range <= short_limit
    return {
        "side": side,
        "latest_candle": {key: str(candle[key]) for key in ("open", "high", "low", "close")},
        "previous_candle": {key: str(previous[key]) for key in ("open", "high", "low", "close")},
        "latest_candle_direction": "BULLISH" if close > opening else ("BEARISH" if close < opening else "DOJI"),
        "body_fraction": str(body) if body is not None else None,
        "close_location_fraction": str(location) if location is not None else None,
        "vwap": str(vwap_value) if vwap_value is not None else None,
        "atr14": str(atr14) if atr14 is not None else None,
        "vwap_distance": str(distance) if distance is not None else None,
        "vwap_distance_limit": str(limit) if limit is not None else None,
        "trigger_range": str(trigger_range) if trigger_range is not None else None,
        "short_trigger_range_limit": str(short_limit) if side == "SHORT" and short_limit is not None else None,
        "checks": checks, "passed": all(checks.values()),
        "failed_checks": [key for key, value in checks.items() if not value],
    }


def disjoint_impulse_pullback_windows(session_rows):
    """Yield historical-policy impulse/pullback windows before the trigger bar."""
    count = len(session_rows)
    for impulse_len in HISTORICAL_IMPULSE_BAR_COUNTS:
        for pullback_len in HISTORICAL_PULLBACK_BAR_COUNTS:
            start = count - (impulse_len + pullback_len + 1)
            if start < 0:
                continue
            impulse = session_rows[start:start + impulse_len]
            pullback = session_rows[start + impulse_len:count - 1]
            if len(impulse) == impulse_len and len(pullback) == pullback_len:
                yield impulse_len, pullback_len, impulse, pullback


def pullback_retracement(side, impulse_high, impulse_low, pullback):
    high, low = dec(impulse_high), dec(impulse_low)
    impulse_range = high - low
    if impulse_range <= 0 or side not in {"LONG", "SHORT"}:
        return None
    if side == "LONG":
        deepest = min(dec(row["low"]) for row in pullback)
        return (high - deepest) / impulse_range
    deepest = max(dec(row["high"]) for row in pullback)
    return (deepest - low) / impulse_range


def historical_impulse_quality(side, impulse, atr14):
    """Check directional impulse structure and displacement symmetrically."""
    side = str(side).upper()
    if side not in {"LONG", "SHORT"} or not impulse:
        return {"passed": False, "failed_checks": ["INVALID_OR_EMPTY_IMPULSE"], "score": "0"}
    if atr14 is None or dec(atr14) <= 0:
        return {"passed": False, "failed_checks": ["IMPULSE_ATR_UNAVAILABLE"], "score": "0"}
    opens = [dec(row["open"]) for row in impulse]
    highs = [dec(row["high"]) for row in impulse]
    lows = [dec(row["low"]) for row in impulse]
    closes = [dec(row["close"]) for row in impulse]
    if len(impulse) < 2 or max(highs) <= min(lows):
        return {"passed": False, "failed_checks": ["IMPULSE_RANGE_INVALID"], "score": "0"}
    if side == "LONG":
        displacement = closes[-1] - opens[0]
        endpoint_structure = highs[-1] > highs[0] and lows[-1] > lows[0]
        transitions = sum(1 for i in range(1, len(impulse)) if highs[i] > highs[i-1] and lows[i] > lows[i-1])
    else:
        displacement = opens[0] - closes[-1]
        endpoint_structure = highs[-1] < highs[0] and lows[-1] < lows[0]
        transitions = sum(1 for i in range(1, len(impulse)) if highs[i] < highs[i-1] and lows[i] < lows[i-1])
    transition_fraction = D(transitions) / D(len(impulse) - 1)
    minimum_transitions = int((D(len(impulse) - 1) * HISTORICAL_MINIMUM_STRUCTURE_TRANSITION_FRACTION).to_integral_value(rounding=ROUND_CEILING))
    displacement_atr = displacement / dec(atr14)
    displacement_score = min(D(100), max(D(0), displacement_atr / HISTORICAL_IMPULSE_DISPLACEMENT_SCORE_SCALE_ATR * D(100)))
    score = (transition_fraction * D(100) + displacement_score) / D(2)
    checks = {
        "directional_impulse": displacement > 0,
        "higher_high_higher_low_or_lower_high_lower_low": endpoint_structure,
        "minimum_directional_transitions": transitions >= minimum_transitions,
        "minimum_displacement_0_10_atr": displacement_atr >= HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR,
    }
    return {"passed": all(checks.values()), "checks": checks,
        "failed_checks": [name for name, passed in checks.items() if not passed],
        "directional_displacement": str(displacement), "directional_displacement_atr": str(displacement_atr),
        "minimum_displacement_atr": str(HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR),
        "structure_transitions": transitions, "minimum_structure_transitions": minimum_transitions,
        "transition_fraction": str(transition_fraction), "score": str(score)}


def vwap_ema_alignment_score(ema9_value, ema20_value, atr14, close, vwap_value):
    """Score EMA separation and distance from session VWAP after trend gates pass."""
    atr_value = dec(atr14)
    if atr_value <= 0:
        raise ValueError("ATR must be positive for EMA/VWAP alignment scoring")
    ema_spread_atr = abs(dec(ema9_value) - dec(ema20_value)) / atr_value
    ema_score = min(D(100), ema_spread_atr / HISTORICAL_EMA_ALIGNMENT_SPREAD_SCORE_SCALE_ATR * D(100))
    vwap_distance_atr = abs(dec(close) - dec(vwap_value)) / atr_value
    vwap_score = max(D(0), D(100) - vwap_distance_atr / HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * D(100))
    return (ema_score + vwap_score) / D(2)


def pullback_trigger_quality_score(side, candle, retracement):
    """Blend retracement, trigger-body strength and directional close location."""
    opening, high, low, close = [dec(candle[key]) for key in ("open", "high", "low", "close")]
    candle_range = high - low
    if candle_range <= 0:
        raise ValueError("Trigger candle range must be positive")
    pull_score = max(D(0), D(100) - abs(dec(retracement) - HISTORICAL_PULLBACK_SCORE_CENTER) * HISTORICAL_PULLBACK_SCORE_SCALE)
    body_fraction = abs(close - opening) / candle_range
    body_score = min(D(100), body_fraction / HISTORICAL_TRIGGER_BODY_SCORE_FULL_SCALE_FRACTION * D(100))
    location = (close - low) / candle_range
    directional_location = location if side == "LONG" else D(1) - location
    close_score = min(D(100), directional_location / HISTORICAL_TRIGGER_CLOSE_SCORE_FULL_SCALE_FRACTION * D(100))
    return (pull_score + body_score + close_score) / D(3)


def _historical_setup_input_diagnostics(*args, **kwargs):
    """Reuse shared candle evidence without inheriting the removed 2R runway field."""
    result = _shared_setup_input_diagnostics(*args, **kwargs)
    input_bars = result.get("input_bars")
    if isinstance(input_bars, dict):
        input_bars.update({
            "historical_5m_required": INDICATOR_WARMUP_5M_BARS,
            "historical_15m_required": MINIMUM_15M_CONTEXT_BARS,
            "same_session_5m_required": SESSION_WARMUP_5M_BARS,
        })
    thresholds = result.get("thresholds")
    if isinstance(thresholds, dict):
        thresholds.update({
            "minimum_adx_15m": str(HISTORICAL_MINIMUM_ADX_15M),
            "minimum_setup_score": str(kwargs.get("minimum_score")) if kwargs.get("minimum_score") is not None else None,
            "candidate_generation_score_floor": str(kwargs.get("minimum_score")) if kwargs.get("minimum_score") is not None else None,
            "regime_score_thresholds": dict(HISTORICAL_REGIME_SCORE_THRESHOLDS),
            "score_policy_label": HISTORICAL_SCORE_POLICY_LABEL,
            "pullback_retracement_minimum": str(HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
            "minimum_trigger_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
            "long_trigger_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
            "short_trigger_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
            "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
            "short_trigger_maximum_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR),
            "ema_fast_period": STRATEGY_FAST_EMA_PERIOD,
            "ema_slow_period": STRATEGY_EMA_PERIOD,
            "minimum_impulse_displacement_atr": str(HISTORICAL_MINIMUM_IMPULSE_DISPLACEMENT_ATR),
            "minimum_structure_transition_fraction": str(HISTORICAL_MINIMUM_STRUCTURE_TRANSITION_FRACTION),
            "score_weights": {name: weight for name, weight in HISTORICAL_SCORE_WEIGHTS},
            "nifty_chop_context_only": True,
            "trigger_vwap_side_required": True,
            "structural_stop_atr_buffer_multiple": str(HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE),
            "minimum_stop_distance_pct": str(HISTORICAL_MINIMUM_STOP_DISTANCE_PCT),
            "maximum_stop_distance_pct": str(HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT),
            "impulse_bar_counts": list(HISTORICAL_IMPULSE_BAR_COUNTS),
            "pullback_bar_counts": list(HISTORICAL_PULLBACK_BAR_COUNTS),
        })
        thresholds.pop("minimum_runway_r", None)
    return result

def build_structural_stop(side, entry, pullback, atr14, tick):
    """Construct and validate the historical structural stop."""
    e, a, ts = dec(entry), dec(atr14), dec(tick)
    if a <= 0 or ts <= 0: return None, "STOP_DISTANCE_INPUT_INVALID"
    if side not in {"LONG", "SHORT"}: return None, "INVALID_SETUP_DIRECTION"
    raw = (dec(pullback["low"]) - HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE * a
           if side == "LONG" else
           dec(pullback["high"]) + HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE * a)
    mode = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    stop = (raw / ts).to_integral_value(rounding=mode) * ts
    if (side == "LONG" and stop >= e) or (side == "SHORT" and stop <= e) or stop <= 0: return None, "STOP_NOT_BEYOND_SETUP_INVALIDATION"
    minimum = max(a, e * HISTORICAL_MINIMUM_STOP_DISTANCE_PCT / D(100))
    maximum = e * HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT / D(100)
    if minimum > maximum: return None, "STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"
    if abs(e-stop) < minimum:
        adjusted = e-minimum if side == "LONG" else e+minimum
        stop = (adjusted / ts).to_integral_value(rounding=mode) * ts
    one_r = abs(e-stop)
    if one_r <= 0: return None, "STOP_DISTANCE_INPUT_INVALID"
    if one_r > maximum: return None, "STOP_DISTANCE_EXCEEDS_MAXIMUM"
    return {"stop":stop,"one_r":one_r}, None


def evaluate_setup(symbol,candles_5m,candles_15m,*,tick_size,
                   relative_strength=50,liquidity=50,spread_pct=None,minimum_score=BASELINE_SCORE_THRESHOLD,
                   session_candles=None,time_of_day_rvol=None,indicator_snapshot=None,feed_generation=None,
                   require_indicator_snapshot=False,historical_indicators=None,market_regime=None,
                   market_chop14_15m=None,market_chop_band=None,
):
    if (len(candles_5m) < INDICATOR_WARMUP_5M_BARS
            or len(candles_15m) < MINIMUM_15M_CONTEXT_BARS):
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="HISTORICAL_INPUT",
            reason="INSUFFICIENT_HISTORICAL_BARS", minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INSUFFICIENT_HISTORICAL_BARS",
                "setup_diagnostics":diagnostic}
    i=len(candles_5m)-1
    snapshot_matches = bool(
        isinstance(indicator_snapshot, dict)
        and indicator_snapshot.get("status") == "READY"
        # A timestamp match is insufficient after a same-timestamp correction.
        # Only consume a rolling snapshot after the builder generation is processed.
        and indicator_snapshot.get("rolling_sync_status") == "SYNCED"
        and indicator_snapshot.get("indicator_source") == "CANDLE_STORE_COMPLETED_CANDLES"
        and int(indicator_snapshot.get("indicator_source_generation") or 0)
            == int(indicator_snapshot.get("generation") or -1)
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("5m") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("15m") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_5m_timestamp") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_15m_timestamp") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and (
            feed_generation is None
            or int(indicator_snapshot.get("feed_generation") or 0) == int(feed_generation)
        )
    )
    if require_indicator_snapshot and not snapshot_matches:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="INDICATOR_SNAPSHOT",
            reason="ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
            minimum_score=minimum_score,
        )
        return {"symbol": symbol, "status": "REJECTED",
                "reason": "ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
                "setup_diagnostics": diagnostic}
    closes = [dec(candle["close"]) for candle in candles_5m]
    ema9_series = ema(closes, STRATEGY_FAST_EMA_PERIOD)
    ema20_series = ema(closes, STRATEGY_EMA_PERIOD)
    calculated_ema9, calculated_ema20 = ema9_series[i], ema20_series[i]
    calculated_ema9_previous = ema9_series[i-1] if i > 0 else None
    calculated_ema20_previous = ema20_series[i-1] if i > 0 else None
    if historical_indicators is not None:
        if (historical_indicators.get("timestamp_5m") != normalize_epoch_seconds(candles_5m[-1]["timestamp"])
                or historical_indicators.get("timestamp_15m") != normalize_epoch_seconds(candles_15m[-1]["timestamp"])):
            raise ValueError("Historical indicator timestamps do not match the replay prefix")
        e9_value = historical_indicators.get("ema9") if historical_indicators.get("ema9") is not None else calculated_ema9
        e9_previous = historical_indicators.get("ema9_previous") if historical_indicators.get("ema9_previous") is not None else calculated_ema9_previous
        e20_value = historical_indicators.get("ema20") if historical_indicators.get("ema20") is not None else calculated_ema20
        e20_previous = historical_indicators.get("ema20_previous") if historical_indicators.get("ema20_previous") is not None else calculated_ema20_previous
        a14_value = historical_indicators.get("atr14")
        vw_value = historical_indicators.get("vwap")
        rv_value = historical_indicators.get("relative_volume20")
        adx_value = historical_indicators.get("adx14")
    elif snapshot_matches:
        e9_value = dec(indicator_snapshot["ema9"]) if indicator_snapshot.get("ema9") is not None else calculated_ema9
        e9_previous = dec(indicator_snapshot["ema9_previous"]) if indicator_snapshot.get("ema9_previous") is not None else calculated_ema9_previous
        e20_value = dec(indicator_snapshot["ema20"]) if indicator_snapshot.get("ema20") is not None else calculated_ema20
        e20_previous = dec(indicator_snapshot["ema20_previous"]) if indicator_snapshot.get("ema20_previous") is not None else calculated_ema20_previous
        a14_value = dec(indicator_snapshot["atr14"]) if indicator_snapshot.get("atr14") is not None else None
        vw_value = dec(indicator_snapshot["vwap"]) if indicator_snapshot.get("vwap") is not None else None
        rv_value = dec(indicator_snapshot["relative_volume20"]) if indicator_snapshot.get("relative_volume20") is not None else None
        adx_value = dec(indicator_snapshot["adx14"]) if indicator_snapshot.get("adx14") is not None else None
    else:
        a14 = atr(candles_5m, STRATEGY_ATR_PERIOD)
        vw = vwap(candles_5m)
        rv = relative_volume(candles_5m, STRATEGY_RVOL_PERIOD)
        adx15 = adx(candles_15m, STRATEGY_ADX_PERIOD)
        e9_value, e9_previous = calculated_ema9, calculated_ema9_previous
        e20_value, e20_previous = calculated_ema20, calculated_ema20_previous
        a14_value, vw_value, rv_value = a14[i], vw[i], rv[i]
        adx_value = adx15[-1] if adx15 else None
    indicator_values = {
        "ema9": str(e9_value) if e9_value is not None else None,
        "ema20": str(e20_value) if e20_value is not None else None,
        "ema9_previous": str(e9_previous) if e9_previous is not None else None,
        "ema20_previous": str(e20_previous) if e20_previous is not None else None,
        "atr14_5m": str(a14_value) if a14_value is not None else None,
        "vwap_5m": str(vw_value) if vw_value is not None else None,
        "relative_volume20_5m": str(rv_value) if rv_value is not None else None,
        "adx14_15m": str(adx_value) if adx_value is not None else None,
        "time_of_day_rvol": str(time_of_day_rvol) if time_of_day_rvol is not None else None,
    }
    session_rows = list(session_candles) if session_candles is not None else list(candles_5m)
    if None in (e9_value, e9_previous, e20_value, e20_previous, a14_value, vw_value, rv_value, adx_value):
        diagnostic = _historical_setup_input_diagnostics(candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="INDICATOR_VALIDATION", reason="INDICATOR_WARMUP", minimum_score=minimum_score)
        return {"symbol": symbol, "status": "REJECTED", "reason": "INDICATOR_WARMUP", "setup_diagnostics": diagnostic}
    tod_rvol=dec(time_of_day_rvol) if time_of_day_rvol is not None else rv_value
    indicator_values["time_of_day_rvol"] = str(tod_rvol) if tod_rvol is not None else None
    if tod_rvol is None or tod_rvol<=0:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="RELATIVE_VOLUME", reason="TIME_OF_DAY_RVOL_UNAVAILABLE",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"TIME_OF_DAY_RVOL_UNAVAILABLE",
                "setup_diagnostics":diagnostic}
    if tod_rvol < HISTORICAL_MINIMUM_TIME_OF_DAY_RVOL:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="RELATIVE_VOLUME", reason="TIME_OF_DAY_RVOL_BELOW_0_80",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"TIME_OF_DAY_RVOL_BELOW_0_80",
                "setup_diagnostics":diagnostic}
    if not session_rows:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="NO_CURRENT_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"NO_CURRENT_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    try:
        session_dates={epoch_ist_date(x["timestamp"]) for x in session_rows}
        stamps=[normalize_epoch_seconds(x["timestamp"]) for x in session_rows]
    except (KeyError,ValueError,TypeError,OverflowError):
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="INVALID_SESSION_CANDLE_TIMESTAMP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INVALID_SESSION_CANDLE_TIMESTAMP",
                "setup_diagnostics":diagnostic}
    if len(session_dates)!=1:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="CROSS_SESSION_SETUP_WINDOW",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"CROSS_SESSION_SETUP_WINDOW",
                "setup_diagnostics":diagnostic}
    if stamps!=sorted(stamps) or len(set(stamps))!=len(stamps):
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    if len(session_rows) < SESSION_WARMUP_5M_BARS:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_SETUP", reason="INSUFFICIENT_SAME_SESSION_SETUP_BARS",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"INSUFFICIENT_SAME_SESSION_SETUP_BARS",
                "setup_diagnostics":diagnostic}
    c=session_rows[-1];prev=session_rows[-2]
    session_vwap_values = vwap(session_rows)
    current_session_vwap = session_vwap_values[-1] if session_vwap_values else None
    vwap_session_consistent = current_session_vwap is not None and current_session_vwap == vw_value
    normalized_regime = str(market_regime or "").upper()
    trend_side = {"STRONG_BULLISH": "LONG", "WEAK_BULLISH": "LONG",
        "STRONG_BEARISH": "SHORT", "WEAK_BEARISH": "SHORT"}.get(normalized_regime)
    latest_close = dec(session_rows[-1]["close"])
    ema_alignment_passed = trend_side is None or (vwap_session_consistent and (
        latest_close > e9_value > e20_value and e9_value > e9_previous and e20_value > e20_previous
        if trend_side == "LONG" else
        latest_close < e9_value < e20_value and e9_value < e9_previous and e20_value < e20_previous))
    if not ema_alignment_passed:
        diagnostic = _historical_setup_input_diagnostics(candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="EMA_ALIGNMENT", reason="EMA9_EMA20_TREND_ALIGNMENT_FAILED", minimum_score=minimum_score)
        diagnostic["ema_alignment"] = {"side": trend_side, "passed": False, "ema9": str(e9_value), "ema20": str(e20_value),
            "ema9_previous": str(e9_previous), "ema20_previous": str(e20_previous), "close": str(latest_close), "vwap": str(vw_value)}
        return {"symbol": symbol, "status": "NO_SIGNAL", "reason": "EMA9_EMA20_TREND_ALIGNMENT_FAILED", "setup_diagnostics": diagnostic}
    diagnostics = {
        **_historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            minimum_score=minimum_score,
        ),
        "failed_stage": None,
        "failure_reason": None,
        "market_regime": str(market_regime or "").upper(),
        "nifty_chop14_15m": str(market_chop14_15m) if market_chop14_15m is not None else None,
        "nifty_chop_band": str(market_chop_band or "UNAVAILABLE"),
        "ema_alignment": {"side": trend_side, "passed": ema_alignment_passed,
            "ema9": str(e9_value), "ema20": str(e20_value),
            "ema9_previous": str(e9_previous), "ema20_previous": str(e20_previous)},
        "regime_alignment_rejections": 0,
        "windows_tested": 0, "directional_impulses": 0,
        "pullbacks_in_range": 0, "directional_trigger_bars": 0,
        "valid_triggers": 0, "score_passes": 0,
        "impulse_quality_passes": 0,
        "impulse_quality_rejections": 0,
        "short_trigger_range_passes": 0,
        "short_trigger_range_rejections": 0,
        "stop_distance_failures": 0,
        "level_validation_failures": 0,
        "latest_5m_timestamp": c.get("timestamp"),
        "latest_5m_candle": {k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "previous_5m_candle": {k:prev.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "session_bars": len(session_rows), "window_records": [],
        "vwap_side_rejections": 0,
    }
    results=[]
    normalized_regime = str(market_regime or "").upper()
    allowed_side = {
        "STRONG_BULLISH": "LONG", "WEAK_BULLISH": "LONG",
        "STRONG_BEARISH": "SHORT", "WEAK_BEARISH": "SHORT",
    }.get(normalized_regime)
    if allowed_side is None:
        diagnostics["failed_stage"] = "REGIME_ALIGNMENT"
        diagnostics["failure_reason"] = "HISTORICAL_MARKET_REGIME_UNCLASSIFIED"
        return {"symbol": symbol, "status": "NO_SIGNAL",
                "reason": "HISTORICAL_MARKET_REGIME_UNCLASSIFIED",
                "setup_diagnostics": diagnostics}
    for impulse_len,pull_len,impulse,pull in disjoint_impulse_pullback_windows(session_rows):
        diagnostics["windows_tested"] += 1
        imp_high=max(dec(x["high"]) for x in impulse)
        imp_low=min(dec(x["low"]) for x in impulse)
        imp_open=dec(impulse[0]["open"])
        imp_close=dec(impulse[-1]["close"])
        bullish=imp_close>imp_open
        bearish=imp_close<imp_open
        sides=[]
        window_record={"impulse_bars":impulse_len,"pullback_bars":pull_len,
            "impulse_direction":"LONG" if bullish else ("SHORT" if bearish else "NON_DIRECTIONAL"),
            "impulse_open":str(imp_open),"impulse_close":str(imp_close),
            "impulse_high":str(imp_high),"impulse_low":str(imp_low),
            "impulse_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in impulse],
            "pullback_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in pull],
            "trigger_candle_timestamp":c.get("timestamp"),
            "trigger_candle":{k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},"attempts":[]}
        window_stamps=[normalize_epoch_seconds(x["timestamp"]) for x in impulse+pull+[c]]
        if any(b - a != FIVE_MINUTE_INTERVAL_SECONDS for a, b in zip(window_stamps, window_stamps[1:])):
            window_record["rejection_stage"]="SETUP_WINDOW"
            window_record["rejection_reason"]="GAP_IN_SETUP_WINDOW"
            diagnostics["window_records"].append(window_record)
            continue
        if not bullish and not bearish:
            window_record["rejection_stage"] = "IMPULSE"
            window_record["rejection_reason"] = "IMPULSE_NOT_DIRECTIONAL"
            diagnostics["window_records"].append(window_record)
            continue
        diagnostics["directional_impulses"] += 1
        impulse_side = "LONG" if bullish else "SHORT"
        impulse_quality = historical_impulse_quality(impulse_side, impulse, a14_value)
        window_record["impulse_quality"] = impulse_quality
        if not impulse_quality["passed"]:
            diagnostics["impulse_quality_rejections"] += 1
            failure = ",".join(impulse_quality["failed_checks"])
            window_record["attempts"].append({"side": impulse_side, "impulse_quality": impulse_quality,
                "rejection_stage": "IMPULSE_QUALITY", "rejection_reason": failure})
            window_record["rejection_stage"] = "IMPULSE_QUALITY"
            window_record["rejection_reason"] = failure
            diagnostics["window_records"].append(window_record)
            continue
        diagnostics["impulse_quality_passes"] += 1
        retrace = pullback_retracement(impulse_side, imp_high, imp_low, pull)
        in_band = retrace is not None and HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT <= retrace <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT
        pullback_low = min(dec(row["low"]) for row in pull)
        pullback_high = max(dec(row["high"]) for row in pull)
        structure_ok = pullback_low > imp_low if impulse_side == "LONG" else pullback_high < imp_high
        pullback_passed = in_band and structure_ok
        attempt = {"side": impulse_side, "retracement": str(retrace) if retrace is not None else None,
            "pullback_in_25_60_band": pullback_passed, "pullback_structure_valid": structure_ok,
            "impulse_quality": impulse_quality}
        window_record["attempts"].append(attempt)
        if not in_band:
            attempt["rejection_stage"] = "PULLBACK_RETRACEMENT"
            attempt["rejection_reason"] = "PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
        elif not structure_ok:
            attempt["rejection_stage"] = "PULLBACK_STRUCTURE"
            attempt["rejection_reason"] = "PULLBACK_STRUCTURE_NOT_CONFIRMED"
        else:
            diagnostics["pullbacks_in_range"] += 1
            attempt["trigger_candle_direction_match"] = (
                dec(c["close"]) > dec(c["open"]) if impulse_side == "LONG"
                else dec(c["close"]) < dec(c["open"])
            )
            if attempt["trigger_candle_direction_match"]:
                if allowed_side == impulse_side:
                    diagnostics["directional_trigger_bars"] += 1
                    sides.append((impulse_side, retrace, attempt, {"low": pullback_low, "high": pullback_high}))
                else:
                    diagnostics["regime_alignment_rejections"] += 1
                    attempt["rejection_stage"] = "REGIME_ALIGNMENT"
                    attempt["rejection_reason"] = f"{impulse_side}_NOT_ALIGNED_WITH_{normalized_regime}"
            else:
                attempt["rejection_stage"] = "DIRECTION_CONFIRMATION"
                attempt["rejection_reason"] = "LATEST_CANDLE_DIRECTION_MISMATCH"

        for side,retrace,attempt,pullback_range in sides:
            trigger_eval=trigger_diagnostic(side, c, prev, a14_value,
                vw_value if vwap_session_consistent else None)
            attempt["trigger_evaluation"]=trigger_eval
            if side == "SHORT":
                if trigger_eval["checks"].get("short_trigger_range_within_limit") is True:
                    diagnostics["short_trigger_range_passes"] += 1
                else:
                    diagnostics["short_trigger_range_rejections"] += 1
            if not trigger_eval["passed"]:
                attempt["rejection_stage"]="TRIGGER_CONFIRMATION"
                attempt["rejection_reason"]=",".join(trigger_eval["failed_checks"])
                if not trigger_eval["checks"].get("vwap_side"):
                    diagnostics["vwap_side_rejections"] += 1
                continue
            attempt["trigger_valid"]=True
            diagnostics["valid_triggers"] += 1
            adx_score = adx_momentum_score(adx_value)
            rs_score = directional_relative_strength_score(relative_strength, side)
            alignment_score = vwap_ema_alignment_score(e9_value, e20_value, a14_value, dec(c["close"]), vw_value)
            rvol_score = min(HISTORICAL_SCORE_COMPONENT_MAXIMUM, tod_rvol / HISTORICAL_RVOL_SCORE_NORMALIZER * HISTORICAL_SCORE_COMPONENT_MAXIMUM)
            pullback_trigger_score = pullback_trigger_quality_score(side, c, retrace)
            price_structure_score = dec(impulse_quality["score"])
            score_parts = {
                "price_structure_trend": price_structure_score,
                "relative_strength": rs_score,
                "vwap_ema_alignment": alignment_score,
                "adx_momentum": adx_score,
                "time_of_day_rvol": rvol_score,
                "pullback_trigger_quality": pullback_trigger_score,
            }
            score = score_signal(score_parts)
            attempt["score"] = str(score)
            attempt["minimum_score"] = str(dec(minimum_score))
            attempt["module_scores"] = {key: str(value) for key, value in score_parts.items()}
            if score<D(minimum_score):
                attempt["rejection_stage"]="SCORE"; attempt["rejection_reason"]="TRIGGER_SCORE_BELOW_MINIMUM"; continue
            diagnostics["score_passes"] += 1
            # Defer structural-stop construction until the candidate has passed
            # regime alignment, trigger confirmation, and the weighted score gate.
            # This preserves the same stop policy while avoiding stop work for
            # candidates already rejected by earlier, cheaper filters.
            stop_levels, stop_failure = build_structural_stop(
                side, dec(c["close"]), pullback_range, a14_value, tick_size
            )
            if stop_levels:
                attempt["risk_result"] = {
                    "stop": str(stop_levels["stop"]),
                    "one_r": str(stop_levels["one_r"]),
                }
            else:
                attempt["structural_stop_failure_reason"] = stop_failure
                diagnostics["stop_distance_failures"] += 1
            if not attempt.get("risk_result"):
                attempt["rejection_stage"] = "STRUCTURAL_STOP"
                attempt["rejection_reason"] = (
                    attempt.get("structural_stop_failure_reason")
                    or "STRUCTURAL_STOP_VALIDATION_FAILED"
                )
                continue
            entry = dec(c["close"])
            levels = {
                "stop": D(attempt["risk_result"]["stop"]),
                "one_r": D(attempt["risk_result"]["one_r"]),
            }
            attempt["decision"]="SIGNAL"
            module_scores = {key: str(value) for key, value in score_parts.items()}
            results.append({"symbol":symbol,"side":side,"status":"SIGNAL","score":str(score),
                "market_regime": normalized_regime,
                # Execution contract needs the same tick size used by strategy level construction.
                "tick_size":str(dec(tick_size)),
                "time_of_day_rvol":str(tod_rvol),"trigger_bar_volume":str(dec(c.get("volume",0))),
                "trigger_bar_timestamp":c.get("timestamp"),"module_scores":module_scores,
                "setup_window":{"impulse_bars":impulse_len,"pullback_bars":pull_len},
                "context_scores":{"liquidity":str(dec(liquidity))},
                "entry_reference":str(entry),"stop_loss":str(levels["stop"]),
                "one_r":str(levels["one_r"]),
                "indicators":{"ema9":str(e9_value),"ema20":str(e20_value),"atr14":str(a14_value),"vwap":str(vw_value),
                    "rvol":str(tod_rvol),"rvol_per_bar":str(rv_value),
                    "adx15":str(adx_value)},
                "market_context":{"nifty_chop14_15m":str(market_chop14_15m) if market_chop14_15m is not None else None,
                    "nifty_chop_band":str(market_chop_band or "UNAVAILABLE")},
                "short_entry_filters": ({"trigger_range": trigger_eval.get("trigger_range"),
                    "maximum_trigger_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR)} if side == "SHORT" else None),
                "risk_checks":{"minimum_score":str(dec(minimum_score)),
                    "candidate_generation_score_floor":str(dec(minimum_score)),
                    "regime_score_thresholds":dict(HISTORICAL_REGIME_SCORE_THRESHOLDS),
                    "score_policy_label":HISTORICAL_SCORE_POLICY_LABEL,
                    "trigger_valid":True}})
        diagnostics["window_records"].append(window_record)
    results.sort(key=lambda x:(-D(x["score"]), x["setup_window"]["pullback_bars"],x["setup_window"]["impulse_bars"]))

    if results:
        results[0]["setup_diagnostics"] = diagnostics
        return results[0]
    if diagnostics["regime_alignment_rejections"]:
        diagnostics["failed_stage"] = "REGIME_ALIGNMENT"
        diagnostics["failure_reason"] = "DIRECTIONAL_REGIME_ALIGNMENT_BLOCKED"
    return {"symbol":symbol,"status":"NO_SIGNAL","reason":(
            "DIRECTIONAL_REGIME_ALIGNMENT_BLOCKED"
            if diagnostics["regime_alignment_rejections"]
            else setup_no_signal_reason(diagnostics)),
        "setup_diagnostics":diagnostics}
