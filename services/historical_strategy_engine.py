"""Historical-only evaluator; shared live strategy code remains unchanged."""
from __future__ import annotations
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING, InvalidOperation
from datetime import datetime
from core.time_utils import IST, normalize_epoch_seconds, epoch_ist_date
from services.strategy_engine import (
    dec, ema, atr, vwap, relative_volume, adx, setup_no_signal_reason,
    _setup_input_diagnostics as _shared_setup_input_diagnostics,
)
from services.historical_replay_policy import (
    BASELINE_SCORE_THRESHOLD,
    HISTORICAL_REGIME_SCORE_THRESHOLDS,
    HISTORICAL_SCORE_POLICY_LABEL,
    STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD, STRATEGY_RVOL_PERIOD,
    FIVE_MINUTE_INTERVAL_SECONDS,
    HISTORICAL_MINIMUM_STOP_DISTANCE_PCT, HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
    INDICATOR_WARMUP_5M_BARS, MINIMUM_15M_CONTEXT_BARS, SESSION_WARMUP_5M_BARS,
    HISTORICAL_IMPULSE_BAR_COUNTS, HISTORICAL_PULLBACK_BAR_COUNTS,
    HISTORICAL_MINIMUM_ADX_15M, HISTORICAL_ADX_CONFIRMATION_BARS,
    HISTORICAL_ADX_REJECT_CONSECUTIVE_DECLINES,
    HISTORICAL_VWAP_CHOP_LOOKBACK_BARS, HISTORICAL_VWAP_CHOP_MINIMUM_WINDOW_BARS,
    HISTORICAL_VWAP_CHOP_REQUIRE_COMPLETE_WINDOW,
    HISTORICAL_VWAP_CHOP_MAX_CROSSINGS,
    HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM,
    HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM,
    HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT, HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT,
    HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE,
    HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE,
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
    HISTORICAL_STOCK_MINIMUM_NATR_PCT, HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS,
    HISTORICAL_STOCK_NATR_ADAPTIVE_MULTIPLE, HISTORICAL_STOCK_MINIMUM_RVOL20,
    HISTORICAL_STOCK_MINIMUM_ADX_5M, HISTORICAL_STOCK_MINIMUM_ER10,
    HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES, HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES,
    HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS,
    HISTORICAL_STOCK_ORB_BARS, HISTORICAL_CIRCUIT_PROTECTION_STATUS,
    HISTORICAL_CIRCUIT_PROTECTION_REASON,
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
    trigger_range = high - low if valid else None
    long_trigger_range_limit = (
        HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR * dec(atr14)
        if atr14 is not None and dec(atr14) > 0 else None
    )
    short_trigger_range_limit = (
        HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR * dec(atr14)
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
    if side == "LONG":
        checks["long_trigger_range_within_limit"] = (
            trigger_range is not None
            and long_trigger_range_limit is not None
            and trigger_range <= long_trigger_range_limit
        )
    else:
        checks["short_trigger_range_within_limit"] = (
            trigger_range is not None
            and short_trigger_range_limit is not None
            and trigger_range <= short_trigger_range_limit
        )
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
        "trigger_range": str(trigger_range) if trigger_range is not None else None,
        "trigger_range_limit": str(
            long_trigger_range_limit if side == "LONG" else short_trigger_range_limit
        ) if (long_trigger_range_limit if side == "LONG" else short_trigger_range_limit) is not None else None,
        "trigger_range_limit_atr": str(
            HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR if side == "LONG"
            else HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR
        ),
        "checks": checks,
        "passed": all(checks.values()),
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


def _adx_trend_diagnostic(adx_values):
    """Describe the latest three completed 15m ADX readings without gating entries."""
    values = list(adx_values[-3:]) if adx_values else []
    if len(values) < 3 or any(value is None for value in values):
        return {
            "status": "INSUFFICIENT_HISTORY",
            "required_completed_15m_bars": 3,
            "observed_values": [str(value) if value is not None else None for value in values],
            "direction": None,
            "falling_steps": None,
            "consecutive_falling": None,
        }
    first, second, latest = [dec(value) for value in values]
    deltas = (second - first, latest - second)
    falling_steps = sum(1 for delta in deltas if delta < 0)
    direction = (
        "FALLING" if falling_steps == 2
        else "RISING" if all(delta > 0 for delta in deltas)
        else "FLAT" if all(delta == 0 for delta in deltas)
        else "MIXED"
    )
    return {
        "status": "AVAILABLE",
        "required_completed_15m_bars": 3,
        "observed_values": [str(value) for value in (first, second, latest)],
        "direction": direction,
        "falling_steps": falling_steps,
        "consecutive_falling": falling_steps == 2,
        "latest_change": str(deltas[-1]),
    }


def _vwap_crossing_diagnostic(
    session_rows, session_vwap_values, lookback_bars=12, minimum_bars=6,
    maximum_crossings=2,
):
    """Count VWAP side changes using available same-session bars, up to 12."""
    rows = list(session_rows[-lookback_bars:])
    values = list(session_vwap_values[-lookback_bars:])
    observed_bars = min(len(rows), len(values))
    if observed_bars < minimum_bars:
        return {
            "status": "INSUFFICIENT_HISTORY",
            "lookback_completed_5m_bars": lookback_bars,
            "minimum_required_bars": minimum_bars,
            "observed_bars": observed_bars,
            "crossings": None,
            "side_sequence": [],
        }
    rows = rows[-observed_bars:]
    values = values[-observed_bars:]
    stamps = [normalize_epoch_seconds(row["timestamp"]) for row in rows]
    if any(right - left != FIVE_MINUTE_INTERVAL_SECONDS for left, right in zip(stamps, stamps[1:])):
        return {
            "status": "GAP_IN_WINDOW",
            "lookback_completed_5m_bars": lookback_bars,
            "observed_bars": len(rows),
            "crossings": None,
            "side_sequence": [],
        }
    if any(value is None for value in values):
        return {
            "status": "VWAP_UNAVAILABLE",
            "lookback_completed_5m_bars": lookback_bars,
            "observed_bars": len(rows),
            "crossings": None,
            "side_sequence": [],
        }
    sides = []
    for row, value in zip(rows, values):
        close = dec(row["close"])
        reference = dec(value)
        sides.append("ABOVE" if close > reference else "BELOW" if close < reference else "AT")
    non_neutral_sides = [side for side in sides if side != "AT"]
    crossings = sum(
        1 for left, right in zip(non_neutral_sides, non_neutral_sides[1:])
        if left != right
    )
    # Preserve the full-window rule (reject at 3 crossings) while scaling
    # the rejection threshold proportionally during the opening-session warm-up.
    reject_at_crossings = (
        ((maximum_crossings + 1) * len(rows) + lookback_bars - 1)
        // lookback_bars
    )
    reject_at_crossings = max(1, reject_at_crossings)
    return {
        "status": "AVAILABLE",
        "lookback_completed_5m_bars": lookback_bars,
        "minimum_required_bars": minimum_bars,
        "observed_bars": len(rows),
        "maximum_crossings_allowed": reject_at_crossings - 1,
        "reject_at_crossings": reject_at_crossings,
        "crossings": crossings,
        "side_sequence": sides,
        "first_timestamp": stamps[0],
        "latest_timestamp": stamps[-1],
        "neutral_bars_skipped": sides.count("AT"),
    }


def historical_short_impulse_quality(impulse):
    """Measure bearish structure and directional quality using completed bars only."""
    if not impulse:
        return {"passed": False, "failed_checks": ["SHORT_IMPULSE_EMPTY"]}
    opens = [dec(row["open"]) for row in impulse]
    highs = [dec(row["high"]) for row in impulse]
    lows = [dec(row["low"]) for row in impulse]
    closes = [dec(row["close"]) for row in impulse]
    impulse_high = max(highs)
    impulse_low = min(lows)
    impulse_range = impulse_high - impulse_low
    bearish_body = sum(
        (opening - close for opening, close in zip(opens, closes) if close < opening),
        D(0),
    )
    bullish_body = sum(
        (close - opening for opening, close in zip(opens, closes) if close > opening),
        D(0),
    )
    counter_body_ratio = bullish_body / bearish_body if bearish_body > 0 else None
    close_location = (
        (closes[-1] - impulse_low) / impulse_range if impulse_range > 0 else None
    )
    lower_transitions = sum(
        1 for index in range(1, len(impulse))
        if highs[index] < highs[index - 1] and lows[index] < lows[index - 1]
    )
    minimum_transitions = int((
        D(max(0, len(impulse) - 1))
        * HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION
    ).to_integral_value(rounding=ROUND_CEILING))
    bearish_candle_count = sum(
        1 for opening, close in zip(opens, closes) if close < opening
    )
    checks = {
        "lower_high_lower_low_structure": (
            len(impulse) >= 2
            and highs[-1] < highs[0]
            and lows[-1] < lows[0]
            and lower_transitions >= minimum_transitions
        ),
        "minimum_bearish_impulse_candles": (
            bearish_candle_count >= HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES
        ),
        "counter_movement_within_limit": (
            counter_body_ratio is not None
            and counter_body_ratio <= HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO
        ),
        "impulse_close_near_low": (
            close_location is not None
            and close_location <= HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM
        ),
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "failed_checks": [name for name, passed in checks.items() if not passed],
        "bearish_candle_count": bearish_candle_count,
        "bearish_body_total": str(bearish_body),
        "bullish_counter_body_total": str(bullish_body),
        "counter_body_ratio": (
            str(counter_body_ratio) if counter_body_ratio is not None else None
        ),
        "impulse_close_location": (
            str(close_location) if close_location is not None else None
        ),
        "lower_high_lower_low_transitions": lower_transitions,
        "minimum_required_transitions": minimum_transitions,
    }


def historical_long_impulse_quality(impulse):
    """Measure bullish structure and directional quality using completed bars only."""
    if not impulse:
        return {"passed": False, "failed_checks": ["LONG_IMPULSE_EMPTY"]}
    opens = [dec(row["open"]) for row in impulse]
    highs = [dec(row["high"]) for row in impulse]
    lows = [dec(row["low"]) for row in impulse]
    closes = [dec(row["close"]) for row in impulse]
    impulse_high = max(highs)
    impulse_low = min(lows)
    impulse_range = impulse_high - impulse_low
    bullish_body = sum(
        (close - opening for opening, close in zip(opens, closes) if close > opening),
        D(0),
    )
    bearish_body = sum(
        (opening - close for opening, close in zip(opens, closes) if close < opening),
        D(0),
    )
    counter_body_ratio = bearish_body / bullish_body if bullish_body > 0 else None
    close_location = (
        (closes[-1] - impulse_low) / impulse_range if impulse_range > 0 else None
    )
    higher_transitions = sum(
        1 for index in range(1, len(impulse))
        if highs[index] > highs[index - 1] and lows[index] > lows[index - 1]
    )
    minimum_transitions = int((
        D(max(0, len(impulse) - 1))
        * HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION
    ).to_integral_value(rounding=ROUND_CEILING))
    bullish_candle_count = sum(
        1 for opening, close in zip(opens, closes) if close > opening
    )
    checks = {
        "positive_net_impulse": len(impulse) >= 1 and closes[-1] > opens[0],
        "higher_high_higher_low_structure": (
            len(impulse) >= 2
            and highs[-1] > highs[0]
            and lows[-1] > lows[0]
            and higher_transitions >= minimum_transitions
        ),
        "minimum_bullish_impulse_candles": (
            bullish_candle_count >= HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES
        ),
        "counter_movement_within_limit": (
            counter_body_ratio is not None
            and counter_body_ratio <= HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO
        ),
        "impulse_close_near_high": (
            close_location is not None
            and close_location >= HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM
        ),
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "failed_checks": [name for name, passed in checks.items() if not passed],
        "bullish_candle_count": bullish_candle_count,
        "bullish_body_total": str(bullish_body),
        "bearish_counter_body_total": str(bearish_body),
        "counter_body_ratio": (
            str(counter_body_ratio) if counter_body_ratio is not None else None
        ),
        "impulse_close_location": (
            str(close_location) if close_location is not None else None
        ),
        "higher_high_higher_low_transitions": higher_transitions,
        "minimum_required_transitions": minimum_transitions,
    }


def historical_long_pullback_rejection(pullback):
    """Require the final LONG pullback bar to reject lower prices."""
    if not pullback:
        return {"passed": False, "failed_checks": ["LONG_PULLBACK_EMPTY"]}
    candle = pullback[-1]
    opening, high, low, close = [
        dec(candle[key]) for key in ("open", "high", "low", "close")
    ]
    candle_range = high - low
    body = close - opening
    close_location = (close - low) / candle_range if candle_range > 0 else None
    lower_wick = min(opening, close) - low
    checks = {
        "final_pullback_candle_bullish": close > opening,
        "final_pullback_close_in_upper_half": (
            close_location is not None
            and close_location >= HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM
        ),
        "lower_rejection_wick_present": (
            body > 0
            and lower_wick >= (
                body * HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM
            )
        ),
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "failed_checks": [name for name, passed in checks.items() if not passed],
        "final_pullback_close_location": (
            str(close_location) if close_location is not None else None
        ),
        "final_pullback_body": str(body),
        "final_pullback_lower_wick": str(lower_wick),
    }


def historical_short_pullback_rejection(pullback):
    """Require the final pullback bar to reject higher prices."""
    if not pullback:
        return {"passed": False, "failed_checks": ["SHORT_PULLBACK_EMPTY"]}
    candle = pullback[-1]
    opening, high, low, close = [
        dec(candle[key]) for key in ("open", "high", "low", "close")
    ]
    candle_range = high - low
    body = opening - close
    close_location = (close - low) / candle_range if candle_range > 0 else None
    upper_wick = high - max(opening, close)
    checks = {
        "final_pullback_candle_bearish": close < opening,
        "final_pullback_close_in_lower_half": (
            close_location is not None
            and close_location <= HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM
        ),
        "upper_rejection_wick_present": (
            body > 0
            and upper_wick >= (
                body * HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM
            )
        ),
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "failed_checks": [name for name, passed in checks.items() if not passed],
        "final_pullback_close_location": (
            str(close_location) if close_location is not None else None
        ),
        "final_pullback_body": str(body),
        "final_pullback_upper_wick": str(upper_wick),
    }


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
            "pullback_retracement_long_minimum": str(HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_short_minimum": str(HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
            "minimum_trigger_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
            "long_trigger_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
            "short_trigger_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
            "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
            "long_trigger_maximum_range_atr": str(HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR),
            "short_trigger_maximum_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR),
            "long_impulse_min_bullish_candles": HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES,
            "long_impulse_max_counter_body_ratio": str(HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO),
            "long_impulse_close_location_minimum": str(HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM),
            "long_structure_minimum_higher_transition_fraction": str(HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION),
            "short_impulse_min_bearish_candles": HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
            "short_impulse_max_counter_body_ratio": str(HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO),
            "short_impulse_close_location_maximum": str(HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM),
            "short_structure_minimum_lower_transition_fraction": str(HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION),
            "short_pullback_rejection_close_location_maximum": str(HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM),
            "short_pullback_rejection_upper_wick_body_minimum": str(HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM),
            "trigger_vwap_side_required": True,
            "trigger_vwap_slope_required": True,
            "trigger_vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
            "structural_stop_atr_buffer_multiple": str(HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE),
            "minimum_stop_distance_pct": str(HISTORICAL_MINIMUM_STOP_DISTANCE_PCT),
            "minimum_stop_distance_atr_multiple": str(HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE),
            "maximum_stop_distance_pct": str(HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT),
            "impulse_bar_counts": list(HISTORICAL_IMPULSE_BAR_COUNTS),
            "pullback_bar_counts": list(HISTORICAL_PULLBACK_BAR_COUNTS),
        })
        thresholds.pop("minimum_runway_r", None)
    result.setdefault("circuit_protection", {
        "status": HISTORICAL_CIRCUIT_PROTECTION_STATUS,
        "reason": HISTORICAL_CIRCUIT_PROTECTION_REASON,
    })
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
    minimum = max(
        HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE * a,
        e * HISTORICAL_MINIMUM_STOP_DISTANCE_PCT / D(100),
    )
    maximum = e * HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT / D(100)
    if minimum > maximum: return None, "STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"
    one_r = abs(e-stop)
    if one_r < minimum: return None, "STOP_DISTANCE_BELOW_MINIMUM"
    if one_r <= 0: return None, "STOP_DISTANCE_INPUT_INVALID"
    if one_r > maximum: return None, "STOP_DISTANCE_EXCEEDS_MAXIMUM"
    return {"stop":stop,"one_r":one_r}, None


def _historical_efficiency_ratio(rows, period=10):
    if len(rows) < period + 1:
        return None
    closes = [dec(row["close"]) for row in rows[-(period + 1):]]
    path = sum((abs(right-left) for left, right in zip(closes, closes[1:])), D(0))
    return abs(closes[-1]-closes[0])/path if path > 0 else D(0)


def _historical_stock_regime_evidence(candles_5m, session_rows, daily_candles,
                                     *, close, vwap_value, relative_volume_value,
                                     atr14_value, adx14_5m_value, side):
    evidence = {
        "status": "UNAVAILABLE", "failures": [],
        "natr_daily_pct": None, "natr_previous_20day_median_pct": None,
        "natr_required_floor_pct": None, "rvol20": str(relative_volume_value) if relative_volume_value is not None else None,
        "adx14_5m": None, "er10_5m": None,
        "vwap_close_crosses_since_0930": None, "vwap_close_cross_status": "UNAVAILABLE",
        "ema20_slope_value": None, "ema20_slope_status": "UNAVAILABLE",
        "orb_high": None, "orb_low": None, "orb_status": "UNAVAILABLE",
        "circuit_protection_status": HISTORICAL_CIRCUIT_PROTECTION_STATUS,
        "circuit_protection_reason": HISTORICAL_CIRCUIT_PROTECTION_REASON,
    }
    failures = evidence["failures"]
    # Daily timeframe only: use the latest completed daily NATR as the
    # current reading, compared with the median of the 20 completed sessions
    # immediately before it. The in-progress replay session is never used.
    daily_rows = list(daily_candles or [])
    daily_atr_values = atr(daily_rows, 14)
    daily_natr_values = []
    for row, daily_atr_value in zip(daily_rows, daily_atr_values):
        try:
            daily_close = dec(row["close"])
            if daily_atr_value is not None and daily_close > 0:
                daily_natr_values.append(daily_atr_value / daily_close * D(100))
        except (KeyError, TypeError, ValueError, ArithmeticError):
            continue
    current_daily_natr = None
    median_natr = None
    if len(daily_natr_values) >= HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS + 1:
        current_daily_natr = daily_natr_values[-1]
        baseline_natr = daily_natr_values[-(HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS + 1):-1]
        ordered = sorted(baseline_natr)
        middle = len(ordered) // 2
        median_natr = (ordered[middle-1] + ordered[middle]) / D(2)
    current_close = dec(close)
    natr = current_daily_natr
    natr_floor = (max(HISTORICAL_STOCK_MINIMUM_NATR_PCT,
                      HISTORICAL_STOCK_NATR_ADAPTIVE_MULTIPLE * median_natr)
                  if median_natr is not None else None)
    evidence["natr_daily_pct"] = str(natr) if natr is not None else None
    evidence["natr_previous_20day_median_pct"] = str(median_natr) if median_natr is not None else None
    evidence["natr_required_floor_pct"] = str(natr_floor) if natr_floor is not None else None
    if natr is None:
        failures.append("STOCK_DAILY_NATR14_UNAVAILABLE_OR_INSUFFICIENT_21_COMPLETED_SESSIONS")
    elif median_natr is None:
        failures.append("STOCK_PREVIOUS_20DAY_MEDIAN_DAILY_NATR_UNAVAILABLE")
    elif natr < natr_floor:
        failures.append("STOCK_DAILY_NATR14_BELOW_ADAPTIVE_FLOOR")

    if relative_volume_value is None:
        failures.append("STOCK_RVOL20_UNAVAILABLE")
    elif relative_volume_value < HISTORICAL_STOCK_MINIMUM_RVOL20:
        failures.append("STOCK_RVOL20_BELOW_1_25")

    adx_value = adx14_5m_value
    if adx_value is None:
        adx_values = adx(candles_5m, 14)
        adx_value = adx_values[-1] if adx_values else None
    evidence["adx14_5m"] = str(adx_value) if adx_value is not None else None
    if adx_value is None:
        failures.append("STOCK_5M_ADX14_UNAVAILABLE")
    elif adx_value < HISTORICAL_STOCK_MINIMUM_ADX_5M:
        failures.append("STOCK_5M_ADX14_BELOW_22")

    er = _historical_efficiency_ratio(candles_5m, 10)
    evidence["er10_5m"] = str(er) if er is not None else None
    if er is None:
        failures.append("STOCK_5M_ER10_UNAVAILABLE")
    elif er < HISTORICAL_STOCK_MINIMUM_ER10:
        failures.append("STOCK_5M_ER10_BELOW_0_35")

    orb_rows = list(session_rows[:HISTORICAL_STOCK_ORB_BARS])
    expected_times = ("09:15", "09:20", "09:25")
    observed_times = [datetime.fromtimestamp(
        normalize_epoch_seconds(row["timestamp"]), IST
    ).strftime("%H:%M") for row in orb_rows]
    if len(orb_rows) != HISTORICAL_STOCK_ORB_BARS or tuple(observed_times) != expected_times:
        failures.append("STOCK_0915_0930_ORB_HISTORY_UNAVAILABLE")
    else:
        orb_high = max(dec(row["high"]) for row in orb_rows)
        orb_low = min(dec(row["low"]) for row in orb_rows)
        evidence["orb_high"], evidence["orb_low"] = str(orb_high), str(orb_low)
        evidence["orb_status"] = "AVAILABLE"
        if side == "LONG" and current_close <= orb_high:
            failures.append("STOCK_CLOSE_NOT_ABOVE_0915_0930_ORB_HIGH")
        elif side == "SHORT" and current_close >= orb_low:
            failures.append("STOCK_CLOSE_NOT_BELOW_0915_0930_ORB_LOW")
    # Session-level choppiness checks use completed 5m candles only.
    # Count close-side changes against each completed candle's own session VWAP,
    # beginning with the 09:30 candle; exact VWAP closes are neutral.
    session_vwap_values = vwap(session_rows) if session_rows else []
    cross_rows = []
    for row, row_vwap in zip(session_rows, session_vwap_values):
        local_time = datetime.fromtimestamp(normalize_epoch_seconds(row["timestamp"]), IST)
        minute_of_day = local_time.hour * 60 + local_time.minute
        if minute_of_day >= HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES and row_vwap is not None:
            row_close = dec(row["close"])
            row_reference = dec(row_vwap)
            cross_rows.append("ABOVE" if row_close > row_reference else "BELOW" if row_close < row_reference else "AT")
    non_neutral_sides = [value for value in cross_rows if value != "AT"]
    vwap_close_crosses = sum(
        1 for left, right in zip(non_neutral_sides, non_neutral_sides[1:])
        if left != right
    )
    evidence["vwap_close_crosses_since_0930"] = vwap_close_crosses
    evidence["vwap_close_cross_start"] = "09:30"
    evidence["vwap_close_cross_maximum"] = HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES
    if len(cross_rows) < 2:
        evidence["vwap_close_cross_status"] = "INSUFFICIENT_HISTORY"
    else:
        evidence["vwap_close_cross_status"] = "AVAILABLE"
        if vwap_close_crosses > HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES:
            failures.append("STOCK_5M_VWAP_CLOSE_CROSSES_EXCEED_3")

    # Compare EMA20 now with its value three completed 5m bars earlier.
    # The required slope follows the Stage 2 directional market regime.
    close_series = [dec(row["close"]) for row in candles_5m]
    ema20_series = ema(close_series, STRATEGY_EMA_PERIOD)
    slope_lookback = HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS
    ema20_now = ema20_series[-1] if ema20_series else None
    ema20_reference = ema20_series[-(slope_lookback + 1)] if len(ema20_series) > slope_lookback else None
    evidence["ema20_slope_lookback_bars"] = slope_lookback
    evidence["ema20_slope_value"] = (
        str(ema20_now - ema20_reference)
        if ema20_now is not None and ema20_reference is not None else None
    )
    if ema20_now is None or ema20_reference is None:
        evidence["ema20_slope_status"] = "INSUFFICIENT_HISTORY"
        failures.append("STOCK_5M_EMA20_SLOPE_UNAVAILABLE")
    else:
        slope = ema20_now - ema20_reference
        evidence["ema20_slope_status"] = "AVAILABLE"
        evidence["ema20_slope_direction"] = "RISING" if slope > 0 else "FALLING" if slope < 0 else "FLAT"
        if (side == "LONG" and slope <= 0) or (side == "SHORT" and slope >= 0):
            failures.append("STOCK_5M_EMA20_SLOPE_FLAT_OR_OPPOSING")

    if vwap_value is None:
        failures.append("STOCK_SESSION_VWAP_UNAVAILABLE")
    evidence["status"] = "PASS" if not failures else "BLOCKED"
    return evidence


def evaluate_setup(symbol,candles_5m,candles_15m,*,tick_size,
                   relative_strength=50,liquidity=50,spread_pct=None,minimum_score=BASELINE_SCORE_THRESHOLD,
                   session_candles=None,time_of_day_rvol=None,indicator_snapshot=None,feed_generation=None,
                   require_indicator_snapshot=False,historical_indicators=None,market_regime=None,
                   daily_candles=None,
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
    adx15_history = adx(candles_15m, STRATEGY_ADX_PERIOD)
    previous_adx_value = (
        adx15_history[-2]
        if len(adx15_history) >= HISTORICAL_ADX_CONFIRMATION_BARS
        else None
    )
    adx_trend_diagnostic = _adx_trend_diagnostic(adx15_history)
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
        e20_value=e20[i];a14_value=a14[i];vw_value=vw[i];rv_value=rv[i]
        adx_value=adx15_history[-1] if adx15_history else None
    session_rows=list(session_candles) if session_candles is not None else list(candles_5m)
    indicator_values = {
        "ema20_5m": str(e20_value) if e20_value is not None else None,
        "atr14_5m": str(a14_value) if a14_value is not None else None,
        "vwap_5m": str(vw_value) if vw_value is not None else None,
        "relative_volume20_5m": str(rv_value) if rv_value is not None else None,
        "adx14_15m": str(adx_value) if adx_value is not None else None,
        "adx14_15m_previous": str(previous_adx_value) if previous_adx_value is not None else None,
        "adx14_15m_trend": adx_trend_diagnostic,
        "time_of_day_rvol": str(time_of_day_rvol) if time_of_day_rvol is not None else None,
    }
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
    if previous_adx_value is None:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows,
            indicators=indicator_values, failed_stage="TREND_STRENGTH",
            reason="ADX_PERSISTENCE_HISTORY_UNAVAILABLE", minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"ADX_PERSISTENCE_HISTORY_UNAVAILABLE",
                "setup_diagnostics":diagnostic}
    if previous_adx_value < HISTORICAL_MINIMUM_ADX_15M:
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows,
            indicators=indicator_values, failed_stage="TREND_STRENGTH",
            reason="ADX_PERSISTENCE_NOT_CONFIRMED", minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"ADX_PERSISTENCE_NOT_CONFIRMED",
                "setup_diagnostics":diagnostic}
    if (
        HISTORICAL_ADX_REJECT_CONSECUTIVE_DECLINES
        and adx_trend_diagnostic.get("status") == "AVAILABLE"
        and adx_trend_diagnostic.get("consecutive_falling") is True
    ):
        diagnostic = _historical_setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            indicators=indicator_values, failed_stage="TREND_STRENGTH",
            reason="ADX_CONSECUTIVE_DECLINE", minimum_score=minimum_score,
        )
        diagnostic["adx_trend_diagnostic"] = adx_trend_diagnostic
        diagnostic["adx_deterioration_rejections"] = 1
        return {
            "symbol": symbol, "status": "NO_SIGNAL",
            "reason": "ADX_CONSECUTIVE_DECLINE",
            "setup_diagnostics": diagnostic,
        }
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
    vwap_crossing_diagnostic = _vwap_crossing_diagnostic(
        session_rows, session_vwap_values,
        lookback_bars=HISTORICAL_VWAP_CHOP_LOOKBACK_BARS,
        minimum_bars=HISTORICAL_VWAP_CHOP_MINIMUM_WINDOW_BARS,
        maximum_crossings=HISTORICAL_VWAP_CHOP_MAX_CROSSINGS,
    )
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
        "long_trigger_range_passes": 0,
        "long_trigger_range_rejections": 0,
        "short_trigger_range_passes": 0,
        "short_trigger_range_rejections": 0,
        "long_impulse_quality_passes": 0,
        "long_impulse_quality_rejections": 0,
        "short_impulse_quality_passes": 0,
        "short_impulse_quality_rejections": 0,
        "short_pullback_rejection_passes": 0,
        "short_pullback_rejection_rejections": 0,
        "long_pullback_rejection_passes": 0,
        "long_pullback_rejection_rejections": 0,
        "vwap_chop_rejections": 0,
        "vwap_chop_history_unavailable_rejections": 0,
        "adx_deterioration_rejections": 0,
        "stop_distance_failures": 0,
        "level_validation_failures": 0,
        "latest_5m_timestamp": c.get("timestamp"),
        "latest_5m_candle": {k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "previous_5m_candle": {k:prev.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "session_bars": len(session_rows), "window_records": [],
        "vwap_side_rejections": 0, "vwap_slope_rejections": 0,
        "vwap_slope_lookback_bars": HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS,
        "vwap_slope_reference_timestamp": slope_window[0].get("timestamp") if vwap_slope_history_valid else None,
        "vwap_crossing_diagnostic": vwap_crossing_diagnostic,
        "adx_trend_diagnostic": adx_trend_diagnostic,
    }
    stage3_evidence = _historical_stock_regime_evidence(
        candles_5m, session_rows, daily_candles,
        close=c["close"], vwap_value=current_session_vwap,
        relative_volume_value=rv_value, atr14_value=a14_value,
        adx14_5m_value=(historical_indicators or {}).get("adx14_5m"),
        side=("LONG" if str(market_regime or "").upper() in {"STRONG_BULLISH", "WEAK_BULLISH"} else "SHORT"),
    )
    diagnostics["adaptive_stock_regime_filter"] = stage3_evidence
    diagnostics["circuit_protection"] = {
        "status": HISTORICAL_CIRCUIT_PROTECTION_STATUS,
        "reason": HISTORICAL_CIRCUIT_PROTECTION_REASON,
    }
    if stage3_evidence["failures"]:
        diagnostics["failed_stage"] = "ADAPTIVE_STOCK_REGIME"
        diagnostics["failure_reason"] = ",".join(stage3_evidence["failures"])
        return {"symbol": symbol, "status": "NO_SIGNAL",
                "reason": "ADAPTIVE_STOCK_REGIME_FILTER_BLOCKED",
                "setup_diagnostics": diagnostics}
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
        if bearish:
            impulse_quality = historical_short_impulse_quality(impulse)
            window_record["short_impulse_quality"] = impulse_quality
            if not impulse_quality["passed"]:
                diagnostics["short_impulse_quality_rejections"] += 1
                window_record["rejection_stage"] = "SHORT_IMPULSE_QUALITY"
                window_record["rejection_reason"] = ",".join(
                    impulse_quality["failed_checks"]
                )
                diagnostics["window_records"].append(window_record)
                continue
            diagnostics["short_impulse_quality_passes"] += 1
        if bullish:
            impulse_quality = historical_long_impulse_quality(impulse)
            window_record["long_impulse_quality"] = impulse_quality
            if not impulse_quality["passed"]:
                diagnostics["long_impulse_quality_rejections"] += 1
                window_record["rejection_stage"] = "LONG_IMPULSE_QUALITY"
                window_record["rejection_reason"] = ",".join(
                    impulse_quality["failed_checks"]
                )
                diagnostics["window_records"].append(window_record)
                continue
            diagnostics["long_impulse_quality_passes"] += 1
            retrace=pullback_retracement("LONG",imp_high,imp_low,pull)
            in_band=retrace is not None and HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT <= retrace <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT
            long_attempt={"side":"LONG","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(long_attempt)
            if not in_band:
                long_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                long_attempt["rejection_reason"]=(
                    "PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                rejection = historical_long_pullback_rejection(pull)
                long_attempt["pullback_rejection"] = rejection
                if not rejection["passed"]:
                    diagnostics["long_pullback_rejection_rejections"] += 1
                    long_attempt["rejection_stage"] = "LONG_PULLBACK_REJECTION"
                    long_attempt["rejection_reason"] = ",".join(
                        rejection["failed_checks"]
                    )
                else:
                    diagnostics["long_pullback_rejection_passes"] += 1
                    pullback_range = {
                        "low": min(dec(x["low"]) for x in pull),
                        "high": max(dec(x["high"]) for x in pull),
                    }
                    long_attempt["stock_pullback_above_vwap"] = (
                        current_session_vwap is not None
                        and pullback_range["low"] > current_session_vwap
                    )
                    if not long_attempt["stock_pullback_above_vwap"]:
                        long_attempt["rejection_stage"] = "STOCK_PULLBACK_VWAP_STRUCTURE"
                        long_attempt["rejection_reason"] = "LONG_PULLBACK_LOW_NOT_ABOVE_SESSION_VWAP"
                        continue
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
            in_band=retrace is not None and HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT <= retrace <= HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT
            short_attempt={"side":"SHORT","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(short_attempt)
            if not in_band:
                short_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                short_attempt["rejection_reason"]=(
                    "PULLBACK_RETRACEMENT_OUTSIDE_"
                    f"{_historical_policy_reason_token(HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT, percentage=True)}_"
                    f"{_historical_policy_reason_token(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT, percentage=True)}_PERCENT"
                )
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                rejection = historical_short_pullback_rejection(pull)
                short_attempt["pullback_rejection"] = rejection
                if not rejection["passed"]:
                    diagnostics["short_pullback_rejection_rejections"] += 1
                    short_attempt["rejection_stage"] = "SHORT_PULLBACK_REJECTION"
                    short_attempt["rejection_reason"] = ",".join(
                        rejection["failed_checks"]
                    )
                else:
                    diagnostics["short_pullback_rejection_passes"] += 1
                    pullback_range = {
                        "low": min(dec(x["low"]) for x in pull),
                        "high": max(dec(x["high"]) for x in pull),
                    }
                    short_attempt["stock_pullback_below_vwap"] = (
                        current_session_vwap is not None
                        and pullback_range["high"] < current_session_vwap
                    )
                    if not short_attempt["stock_pullback_below_vwap"]:
                        short_attempt["rejection_stage"] = "STOCK_PULLBACK_VWAP_STRUCTURE"
                        short_attempt["rejection_reason"] = "SHORT_PULLBACK_HIGH_NOT_BELOW_SESSION_VWAP"
                        continue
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
            if side == "LONG":
                if trigger_eval["checks"].get("long_trigger_range_within_limit") is True:
                    diagnostics["long_trigger_range_passes"] += 1
                else:
                    diagnostics["long_trigger_range_rejections"] += 1
            else:
                if trigger_eval["checks"].get("short_trigger_range_within_limit") is True:
                    diagnostics["short_trigger_range_passes"] += 1
                else:
                    diagnostics["short_trigger_range_rejections"] += 1
            if not trigger_eval["passed"]:
                attempt["rejection_stage"]="TRIGGER_CONFIRMATION"
                attempt["rejection_reason"]=",".join(trigger_eval["failed_checks"])
                if not trigger_eval["checks"].get("vwap_side"):
                    diagnostics["vwap_side_rejections"] += 1
                if not trigger_eval["checks"].get("vwap_slope"):
                    diagnostics["vwap_slope_rejections"] += 1
                continue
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
                    "adx15":str(adx_value),
                    "stock_adx5":stage3_evidence.get("adx14_5m"),
                    "stock_er10":stage3_evidence.get("er10_5m"),
                    "stock_daily_natr14_pct":stage3_evidence.get("natr_daily_pct"),
                    "stock_previous_20day_median_daily_natr_pct":stage3_evidence.get("natr_previous_20day_median_pct"),
                    "stock_rvol20":stage3_evidence.get("rvol20"),
                    "orb_high":stage3_evidence.get("orb_high"),
                    "orb_low":stage3_evidence.get("orb_low")},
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
