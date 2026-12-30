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
    STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD, STRATEGY_RVOL_PERIOD,
    FIVE_MINUTE_INTERVAL_SECONDS,
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT, HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
    INDICATOR_WARMUP_5M_BARS, MINIMUM_15M_CONTEXT_BARS, SESSION_WARMUP_5M_BARS,
    HISTORICAL_IMPULSE_BAR_COUNTS, HISTORICAL_PULLBACK_BAR_COUNTS,
    HISTORICAL_MINIMUM_ADX_15M,
    HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
    HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM,
    HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR,
    HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
    HISTORICAL_DIRECTIONAL_ER_LOOKBACK_BARS,
    HISTORICAL_DIRECTIONAL_ER_LONG_MINIMUM,
    HISTORICAL_DIRECTIONAL_ER_SHORT_MAXIMUM,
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
        raise ValueError("all five historical score components are required")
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


def trigger_diagnostic(side, candle, previous, atr14, vwap_value, vwap_slope_reference):
    opening, high, low, close = [dec(candle[key]) for key in ("open", "high", "low", "close")]
    valid = high > low
    body = abs(close - opening) / (high - low) if valid else None
    location = (close - low) / (high - low) if valid else None
    distance = abs(close - dec(vwap_value)) if vwap_value is not None else None
    limit = (
        HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR * dec(atr14)
        if atr14 is not None and dec(atr14) > 0 else None
    )
    checks = {
        "candle_range_valid": valid,
        "atr_available": atr14 is not None and dec(atr14) > 0,
        "vwap_available": vwap_value is not None,
        "previous_bar_break": (
            close > dec(previous["high"]) if side == "LONG"
            else close < dec(previous["low"])
        ),
        "body_at_least_50pct": body is not None and body >= HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION,
        "close_location": (
            location is not None and (
                location >= HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM
                if side == "LONG"
                else location <= HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM
            )
        ),
        "vwap_distance_within_2_2_atr": distance is not None and limit is not None and distance <= limit,
        "vwap_side": vwap_value is not None and (close > dec(vwap_value) if side == "LONG" else close < dec(vwap_value)),
        "vwap_slope_history_available": vwap_value is not None and vwap_slope_reference is not None,
        "vwap_slope": vwap_value is not None and vwap_slope_reference is not None and (
            dec(vwap_value) > dec(vwap_slope_reference) if side == "LONG"
            else dec(vwap_value) < dec(vwap_slope_reference)
        ),
    }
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
        "vwap_side_value": str(vwap_value) if vwap_value is not None else None,
        "vwap_slope_reference": str(vwap_slope_reference) if vwap_slope_reference is not None else None,
        "vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
        "checks": checks,
        "passed": all(checks.values()),
        "failed_checks": [key for key, value in checks.items() if not value],
    }


def signed_directional_efficiency_ratio(session_rows, lookback=HISTORICAL_DIRECTIONAL_ER_LOOKBACK_BARS):
    """Return signed Kaufman ER for contiguous completed same-session 5m candles."""
    if lookback <= 0 or len(session_rows) < lookback + 1:
        return None
    window = session_rows[-(lookback + 1):]
    try:
        stamps = [normalize_epoch_seconds(row["timestamp"]) for row in window]
        if any(right - left != FIVE_MINUTE_INTERVAL_SECONDS
               for left, right in zip(stamps, stamps[1:])):
            return None
        closes = [dec(row["close"]) for row in window]
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return None
    if any(not value.is_finite() or value <= 0 for value in closes):
        return None
    path_length = sum(
        (abs(right - left) for left, right in zip(closes, closes[1:])), D(0)
    )
    if path_length <= 0:
        return None
    return (closes[-1] - closes[0]) / path_length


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
            "pullback_retracement_minimum": str(HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
            "minimum_trigger_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
            "long_trigger_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
            "short_trigger_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
            "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
            "trigger_vwap_side_required": True,
            "trigger_vwap_slope_required": True,
            "trigger_vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
            "directional_efficiency_ratio_lookback_bars": HISTORICAL_DIRECTIONAL_ER_LOOKBACK_BARS,
            "directional_efficiency_ratio_long_minimum": str(HISTORICAL_DIRECTIONAL_ER_LONG_MINIMUM),
            "directional_efficiency_ratio_short_maximum": str(HISTORICAL_DIRECTIONAL_ER_SHORT_MAXIMUM),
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


def setup_no_signal_reason(diagnostics):
    """Return the furthest reached rejection stage across all setup attempts.

    Window attempts are overlapping alternatives. Prefer the most advanced
    pipeline stage reached by any attempt so an early rejection from another
    window cannot hide a later, more informative failure.
    """
    stage_priority = {
        "SETUP_WINDOW": 0,
        "IMPULSE": 1,
        "PULLBACK_RETRACEMENT": 2,
        "DIRECTION_CONFIRMATION": 3,
        "REGIME_ALIGNMENT": 4,
        "TRIGGER_CONFIRMATION": 5,
        "DIRECTIONAL_EFFICIENCY_RATIO": 6,
        "SCORE": 7,
        "STRUCTURAL_STOP": 8,
    }
    candidates = []
    for window in (diagnostics or {}).get("window_records") or []:
        if not isinstance(window, dict):
            continue
        stage = window.get("rejection_stage")
        reason = window.get("rejection_reason")
        if stage and reason:
            candidates.append((stage_priority.get(str(stage), -1), str(stage), str(reason)))
        for attempt in window.get("attempts") or []:
            if not isinstance(attempt, dict):
                continue
            stage = attempt.get("rejection_stage")
            reason = attempt.get("rejection_reason")
            if stage and reason:
                candidates.append((stage_priority.get(str(stage), -1), str(stage), str(reason)))
    if candidates:
        _, stage, reason = max(candidates, key=lambda item: (item[0], item[1], item[2]))
        diagnostics["failed_stage"] = stage
        diagnostics["failure_reason"] = reason
        return reason
    reason = (diagnostics or {}).get("failure_reason")
    if reason:
        return str(reason)
    return "NO_VALID_SETUP_CANDIDATE"


def evaluate_setup(symbol,candles_5m,candles_15m,*,tick_size,
                   relative_strength=50,liquidity=50,spread_pct=None,minimum_score=BASELINE_SCORE_THRESHOLD,
                   session_candles=None,time_of_day_rvol=None,indicator_snapshot=None,feed_generation=None,
                   require_indicator_snapshot=False,historical_indicators=None,market_regime=None,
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
    if historical_indicators is not None:
        if (historical_indicators.get("timestamp_5m") != normalize_epoch_seconds(candles_5m[-1]["timestamp"])
                or historical_indicators.get("timestamp_15m") != normalize_epoch_seconds(candles_15m[-1]["timestamp"])):
            raise ValueError("Historical indicator timestamps do not match the replay prefix")
        e20_value = historical_indicators.get("ema20")
        a14_value = historical_indicators.get("atr14")
        vw_value = historical_indicators.get("vwap")
        rv_value = historical_indicators.get("relative_volume20")
        adx_value = historical_indicators.get("adx14")
    elif snapshot_matches:
        e20_value=dec(indicator_snapshot["ema20"]) if indicator_snapshot.get("ema20") is not None else None
        a14_value=dec(indicator_snapshot["atr14"]) if indicator_snapshot.get("atr14") is not None else None
        vw_value=dec(indicator_snapshot["vwap"]) if indicator_snapshot.get("vwap") is not None else None
        rv_value=dec(indicator_snapshot["relative_volume20"]) if indicator_snapshot.get("relative_volume20") is not None else None
        adx_value=dec(indicator_snapshot["adx14"]) if indicator_snapshot.get("adx14") is not None else None
    else:
        closes=[dec(c["close"]) for c in candles_5m]
        e20=ema(closes,STRATEGY_EMA_PERIOD);a14=atr(candles_5m,STRATEGY_ATR_PERIOD);vw=vwap(candles_5m);rv=relative_volume(candles_5m,STRATEGY_RVOL_PERIOD)
        adx15=adx(candles_15m,STRATEGY_ADX_PERIOD)
        e20_value=e20[i];a14_value=a14[i];vw_value=vw[i];rv_value=rv[i]
        adx_value=adx15[-1] if adx15 else None
    indicator_values = {
        "ema20_5m": str(e20_value) if e20_value is not None else None,
        "atr14_5m": str(a14_value) if a14_value is not None else None,
        "vwap_5m": str(vw_value) if vw_value is not None else None,
        "relative_volume20_5m": str(rv_value) if rv_value is not None else None,
        "adx14_15m": str(adx_value) if adx_value is not None else None,
        "time_of_day_rvol": str(time_of_day_rvol) if time_of_day_rvol is not None else None,
    }
    session_rows=list(session_candles) if session_candles is not None else list(candles_5m)
    # EMA20 and per-bar RVOL are readiness prerequisites, not directional
    # entry filters. Every scanner candidate must have all five published values.
    if None in (e20_value,a14_value,vw_value,rv_value,adx_value):
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="INDICATOR_VALIDATION", reason="INDICATOR_WARMUP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INDICATOR_WARMUP",
                "setup_diagnostics":diagnostic}
    if adx_value < HISTORICAL_MINIMUM_ADX_15M:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="TREND_STRENGTH", reason=f"ADX_BELOW_{_historical_policy_reason_token(HISTORICAL_MINIMUM_ADX_15M)}",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":f"ADX_BELOW_{_historical_policy_reason_token(HISTORICAL_MINIMUM_ADX_15M)}",
                "setup_diagnostics":diagnostic}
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
    vwap_slope_reference = None
    vwap_slope_history_valid = len(session_rows) >= HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1
    slope_window = []
    if vwap_slope_history_valid:
        slope_window = session_rows[-(HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1):]
        slope_stamps = [normalize_epoch_seconds(row["timestamp"]) for row in slope_window]
        vwap_slope_history_valid = all(
            right - left == FIVE_MINUTE_INTERVAL_SECONDS
            for left, right in zip(slope_stamps, slope_stamps[1:])
        )
        if vwap_slope_history_valid:
            vwap_slope_reference = session_vwap_values[-(HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS + 1)]
    current_session_vwap = session_vwap_values[-1] if session_vwap_values else None
    vwap_session_consistent = current_session_vwap is not None and current_session_vwap == vw_value
    if not vwap_session_consistent:
        vwap_slope_history_valid = False
        vwap_slope_reference = None
    diagnostics = {
        **_historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            minimum_score=minimum_score,
        ),
        "failed_stage": None,
        "failure_reason": None,
        "market_regime": str(market_regime or "").upper(),
        "regime_alignment_rejections": 0,
        "windows_tested": 0, "directional_impulses": 0,
        "pullbacks_in_range": 0, "directional_trigger_bars": 0,
        "valid_triggers": 0, "score_passes": 0,
        "directional_efficiency_ratio_passes": 0,
        "directional_efficiency_ratio_rejections": 0,
        "stop_distance_failures": 0,
        "level_validation_failures": 0,
        "latest_5m_timestamp": c.get("timestamp"),
        "latest_5m_candle": {k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "previous_5m_candle": {k:prev.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "session_bars": len(session_rows), "window_records": [],
        "vwap_side_rejections": 0, "vwap_slope_rejections": 0,
        "vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
        "vwap_slope_reference_timestamp": slope_window[0].get("timestamp") if vwap_slope_history_valid else None,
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
            window_record["rejection_stage"]="IMPULSE"
            window_record["rejection_reason"]="IMPULSE_NOT_DIRECTIONAL"
            diagnostics["window_records"].append(window_record)
            continue
        diagnostics["directional_impulses"] += 1
        if bullish:
            retrace=pullback_retracement("LONG",imp_high,imp_low,pull)
            in_band=retrace is not None and HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT <= retrace <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT
            long_attempt={"side":"LONG","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(long_attempt)
            if not in_band:
                long_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                long_attempt["rejection_reason"]=(
                    "PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                pullback_range = {
                    "low": min(dec(x["low"]) for x in pull),
                    "high": max(dec(x["high"]) for x in pull),
                }
                long_attempt["trigger_candle_direction_match"]=dec(c["close"])>dec(c["open"])
                if long_attempt["trigger_candle_direction_match"]:
                    if allowed_side == "LONG":
                        diagnostics["directional_trigger_bars"] += 1
                        sides.append(("LONG",retrace,long_attempt,pullback_range))
                    else:
                        diagnostics["regime_alignment_rejections"] += 1
                        long_attempt["rejection_stage"] = "REGIME_ALIGNMENT"
                        long_attempt["rejection_reason"] = f"LONG_NOT_ALIGNED_WITH_{normalized_regime}"
                else:
                    long_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    long_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BULLISH"
        if bearish:
            retrace=pullback_retracement("SHORT",imp_high,imp_low,pull)
            in_band=retrace is not None and HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT <= retrace <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT
            short_attempt={"side":"SHORT","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(short_attempt)
            if not in_band:
                short_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                short_attempt["rejection_reason"]=(
                    "PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                pullback_range = {
                    "low": min(dec(x["low"]) for x in pull),
                    "high": max(dec(x["high"]) for x in pull),
                }
                short_attempt["trigger_candle_direction_match"]=dec(c["close"])<dec(c["open"])
                if short_attempt["trigger_candle_direction_match"]:
                    if allowed_side == "SHORT":
                        diagnostics["directional_trigger_bars"] += 1
                        sides.append(("SHORT",retrace,short_attempt,pullback_range))
                    else:
                        diagnostics["regime_alignment_rejections"] += 1
                        short_attempt["rejection_stage"] = "REGIME_ALIGNMENT"
                        short_attempt["rejection_reason"] = f"SHORT_NOT_ALIGNED_WITH_{normalized_regime}"
                else:
                    short_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    short_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BEARISH"
        for side,retrace,attempt,pullback_range in sides:
            trigger_eval=trigger_diagnostic(
                side, c, prev, a14_value,
                vw_value if vwap_session_consistent else None,
                vwap_slope_reference if vwap_slope_history_valid else None,
            )
            attempt["trigger_evaluation"]=trigger_eval
            if not trigger_eval["passed"]:
                attempt["rejection_stage"]="TRIGGER_CONFIRMATION"
                attempt["rejection_reason"]=",".join(trigger_eval["failed_checks"])
                if not trigger_eval["checks"].get("vwap_side"):
                    diagnostics["vwap_side_rejections"] += 1
                if not trigger_eval["checks"].get("vwap_slope"):
                    diagnostics["vwap_slope_rejections"] += 1
                continue
            directional_er = signed_directional_efficiency_ratio(session_rows)
            er_threshold = (
                HISTORICAL_DIRECTIONAL_ER_LONG_MINIMUM
                if side == "LONG" else HISTORICAL_DIRECTIONAL_ER_SHORT_MAXIMUM
            )
            er_passed = directional_er is not None and (
                directional_er >= er_threshold if side == "LONG"
                else directional_er <= er_threshold
            )
            attempt["directional_efficiency_ratio"] = (
                str(directional_er) if directional_er is not None else None
            )
            attempt["directional_efficiency_ratio_lookback_bars"] = HISTORICAL_DIRECTIONAL_ER_LOOKBACK_BARS
            attempt["directional_efficiency_ratio_threshold"] = str(er_threshold)
            attempt["directional_efficiency_ratio_passed"] = er_passed
            if not er_passed:
                diagnostics["directional_efficiency_ratio_rejections"] += 1
                attempt["rejection_stage"] = "DIRECTIONAL_EFFICIENCY_RATIO"
                attempt["rejection_reason"] = (
                    "DIRECTIONAL_EFFICIENCY_RATIO_UNAVAILABLE"
                    if directional_er is None
                    else "DIRECTIONAL_EFFICIENCY_RATIO_BELOW_DIRECTIONAL_MINIMUM"
                )
                continue
            diagnostics["directional_efficiency_ratio_passes"] += 1
            attempt["trigger_valid"]=True
            diagnostics["valid_triggers"] += 1
            adx_score=adx_momentum_score(adx_value)
            # Relative strength is directional: reward outperformance for longs
            # and underperformance versus NIFTY for shorts on the same 0..100 scale.
            dual_rs_score=directional_relative_strength_score(relative_strength,side)
            rvol_score=min(HISTORICAL_SCORE_COMPONENT_MAXIMUM,tod_rvol/HISTORICAL_RVOL_SCORE_NORMALIZER*HISTORICAL_SCORE_COMPONENT_MAXIMUM)
            pull_score=max(HISTORICAL_SCORE_COMPONENT_MINIMUM,HISTORICAL_SCORE_COMPONENT_MAXIMUM-abs(retrace-HISTORICAL_PULLBACK_SCORE_CENTER)*HISTORICAL_PULLBACK_SCORE_SCALE)
            candle_score=candle_conviction_spread_score(side,c,spread_pct)
            score=score_signal({"adx_momentum":adx_score,
                "dual_relative_strength":dual_rs_score,"time_of_day_rvol":rvol_score,
                "golden_retracement":pull_score,"candle_conviction_spread":candle_score})
            attempt["score"]=str(score); attempt["minimum_score"]=str(dec(minimum_score))
            attempt["module_scores"]={"adx_momentum":str(adx_score),"dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),"golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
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
            module_scores={"adx_momentum":str(adx_score),
                "dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),
                "golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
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
                "indicators":{"ema20":str(e20_value),"atr14":str(a14_value),"vwap":str(vw_value),
                    "rvol":str(tod_rvol),"rvol_per_bar":str(rv_value),
                    "adx15":str(adx_value)},
                "risk_checks":{"minimum_score":str(dec(minimum_score)),"trigger_valid":True}})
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
