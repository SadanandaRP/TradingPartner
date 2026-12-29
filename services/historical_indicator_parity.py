"""Historical-only parity checks for indicator values consumed by replay.

The reference calculations are the same independent Decimal reference functions
used by the live scanner validator. No live rolling store or generation state is
read or modified.
"""
from decimal import Decimal

from services.scan_validation import (
    _number,
    _reference_ema,
    _reference_relative_volume,
    _reference_atr,
    _reference_vwap,
    _reference_adx,
)
from services.historical_replay_policy import (
    STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD,
    STRATEGY_RVOL_PERIOD, INDICATOR_PARITY_ABSOLUTE_TOLERANCE,
    INDICATOR_PARITY_RELATIVE_TOLERANCE,
)


def _reference_directional_indicators(candles, period=14):
    """Return final Wilder +DI/-DI from completed candles using independent batch math."""
    if period < 1 or len(candles) < period + 1:
        return None, None
    directional = []
    for index in range(1, len(candles)):
        current, previous = candles[index], candles[index - 1]
        high = _number(current["high"], "HIGH")
        low = _number(current["low"], "LOW")
        previous_high = _number(previous["high"], "PREVIOUS_HIGH")
        previous_low = _number(previous["low"], "PREVIOUS_LOW")
        previous_close = _number(previous["close"], "PREVIOUS_CLOSE")
        upward = high - previous_high
        downward = previous_low - low
        plus_dm = upward if upward > downward and upward > 0 else Decimal(0)
        minus_dm = downward if downward > upward and downward > 0 else Decimal(0)
        true_range = max(high - low, abs(high - previous_close), abs(low - previous_close))
        directional.append((plus_dm, minus_dm, true_range))
    smoothed_plus = sum((row[0] for row in directional[:period]), Decimal(0))
    smoothed_minus = sum((row[1] for row in directional[:period]), Decimal(0))
    smoothed_tr = sum((row[2] for row in directional[:period]), Decimal(0))
    for plus_dm, minus_dm, true_range in directional[period:]:
        smoothed_plus = smoothed_plus - smoothed_plus / Decimal(period) + plus_dm
        smoothed_minus = smoothed_minus - smoothed_minus / Decimal(period) + minus_dm
        smoothed_tr = smoothed_tr - smoothed_tr / Decimal(period) + true_range
    if smoothed_tr <= 0:
        return None, None
    return (
        smoothed_plus / smoothed_tr * Decimal(100),
        smoothed_minus / smoothed_tr * Decimal(100),
    )


def verify_historical_indicators(candles_5m, candles_15m, strategy_indicators):
    """Compare strategy-engine outputs with independent reference calculations."""
    snapshot = strategy_indicators if isinstance(strategy_indicators, dict) else {}
    try:
        plus_di, minus_di = _reference_directional_indicators(
            candles_15m, STRATEGY_ADX_PERIOD
        )
        reference = {
            "ema20": _reference_ema(candles_5m, STRATEGY_EMA_PERIOD),
            "ema20_15m_previous": _reference_ema(
                candles_15m[:-1], STRATEGY_EMA_PERIOD
            ) if len(candles_15m) > 1 else None,
            "ema20_15m": _reference_ema(candles_15m, STRATEGY_EMA_PERIOD),
            "plus_di14_15m": plus_di,
            "minus_di14_15m": minus_di,
            "atr14": _reference_atr(candles_5m, STRATEGY_ATR_PERIOD),
            "vwap": _reference_vwap(candles_5m),
            "relative_volume20": _reference_relative_volume(candles_5m, STRATEGY_RVOL_PERIOD),
            "adx14_15m": _reference_adx(candles_15m, STRATEGY_ADX_PERIOD),
        }
        actual_fields = {
            "ema20": "ema20",
            "atr14": "atr14",
            "vwap": "vwap",
            "relative_volume20": "rvol_per_bar",
            "adx14_15m": "adx15",
            "ema20_15m_previous": "ema20_15m_previous",
            "ema20_15m": "ema20_15m",
            "plus_di14_15m": "plus_di14_15m",
            "minus_di14_15m": "minus_di14_15m",
        }
        checks = {}
        for key, expected in reference.items():
            raw = snapshot.get(actual_fields[key])
            if expected is None or raw is None:
                checks[key] = {
                    "status": "FAIL",
                    "reason": "REFERENCE_OR_STRATEGY_INDICATOR_UNAVAILABLE",
                }
                continue
            actual = Decimal(str(raw))
            expected = Decimal(str(expected))
            if not actual.is_finite() or not expected.is_finite():
                checks[key] = {"status": "FAIL", "reason": "NON_FINITE_INDICATOR"}
                continue
            difference = abs(actual - expected)
            tolerance = max(INDICATOR_PARITY_ABSOLUTE_TOLERANCE, abs(expected) * INDICATOR_PARITY_RELATIVE_TOLERANCE)
            checks[key] = {
                "status": "PASS" if difference <= tolerance else "FAIL",
                "strategy_value": str(actual),
                "reference_value": str(expected),
                "absolute_difference": str(difference),
                "tolerance": str(tolerance),
            }
        valid = all(item["status"] == "PASS" for item in checks.values())
        return {
            "status": "PASS" if valid else "FAIL",
            "valid": valid,
            "checks": checks,
            "method": "STRATEGY_ENGINE_VS_INDEPENDENT_DECIMAL_REFERENCE",
        }
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {
            "status": "FAIL",
            "valid": False,
            "checks": {},
            "failure_reason": str(exc) or "HISTORICAL_INDICATOR_PARITY_FAILED",
            "method": "STRATEGY_ENGINE_VS_INDEPENDENT_DECIMAL_REFERENCE",
        }
