"""Historical-only parity checks for indicator values consumed by replay.

The reference calculations are the same independent Decimal reference functions
used by the live scanner validator. No live rolling store or generation state is
read or modified.
"""
from decimal import Decimal

from services.scan_validation import (
    _reference_ema,
    _reference_relative_volume,
    _reference_atr,
    _reference_vwap,
    _reference_adx,
)
from services.historical_replay_policy import (
    STRATEGY_FAST_EMA_PERIOD, STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD,
    STRATEGY_RVOL_PERIOD, INDICATOR_PARITY_ABSOLUTE_TOLERANCE,
    INDICATOR_PARITY_RELATIVE_TOLERANCE,
)


def verify_historical_indicators(candles_5m, candles_15m, strategy_indicators):
    """Compare strategy-engine outputs with independent reference calculations."""
    snapshot = strategy_indicators if isinstance(strategy_indicators, dict) else {}
    try:
        reference = {
            "ema9": _reference_ema(candles_5m, STRATEGY_FAST_EMA_PERIOD),
            "ema20": _reference_ema(candles_5m, STRATEGY_EMA_PERIOD),
            "atr14": _reference_atr(candles_5m, STRATEGY_ATR_PERIOD),
            "vwap": _reference_vwap(candles_5m),
            "relative_volume20": _reference_relative_volume(candles_5m, STRATEGY_RVOL_PERIOD),
            "adx14_15m": _reference_adx(candles_15m, STRATEGY_ADX_PERIOD),
        }
        actual_fields = {
            "ema9": "ema9",
            "ema20": "ema20",
            "atr14": "atr14",
            "vwap": "vwap",
            "relative_volume20": "rvol_per_bar",
            "adx14_15m": "adx15",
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
