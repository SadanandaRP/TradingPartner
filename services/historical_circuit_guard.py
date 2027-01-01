"""Conservative historical circuit-proximity guard for NSE F&O underlyings.

NSE applies an initial dynamic 10% operating range to securities with
derivatives and may flex it intraday. Historical FYERS OHLCV does not contain
the timestamped flex events. The initial range is therefore used only as a
conservative boundary: candidates too close to it, or beyond it, are rejected.
This never fabricates a wider historical limit.
"""
from decimal import Decimal, InvalidOperation

DYNAMIC_OPERATING_RANGE_PCT = Decimal("10.0")
MINIMUM_CIRCUIT_DISTANCE_PCT = Decimal("1.5")


def historical_circuit_guard_policy():
    return {
        "policy": "NSE_FO_INITIAL_DYNAMIC_10PCT_CONSERVATIVE_BOUNDARY",
        "initial_dynamic_operating_range_pct": str(DYNAMIC_OPERATING_RANGE_PCT),
        "minimum_distance_from_operating_range_pct": str(MINIMUM_CIRCUIT_DISTANCE_PCT),
        "distance_denominator": "CURRENT_PRICE",
        "checks": ["COMPLETED_SIGNAL_CLOSE", "NEXT_BAR_ENTRY_OPEN"],
        "missing_intraday_flex_history": "FAIL_CLOSED_AT_OR_BEYOND_INITIAL_BOUNDARY",
        "historical_intraday_flex_events_available": False,
    }


def evaluate_dynamic_band_distance(previous_close, price, side):
    """Return whether price is safely beyond the required buffer from its side's boundary."""
    try:
        base = Decimal(str(previous_close))
        current = Decimal(str(price))
    except (InvalidOperation, TypeError, ValueError):
        return {"passed": False, "reason": "CIRCUIT_GUARD_REFERENCE_PRICE_UNAVAILABLE"}
    direction = str(side or "").upper()
    if (not base.is_finite() or not current.is_finite()
            or base <= 0 or current <= 0 or direction not in {"LONG", "SHORT"}):
        return {"passed": False, "reason": "CIRCUIT_GUARD_INVALID_INPUT"}
    fraction = DYNAMIC_OPERATING_RANGE_PCT / Decimal("100")
    upper_boundary = base * (Decimal("1") + fraction)
    lower_boundary = base * (Decimal("1") - fraction)
    # Both limits apply regardless of trade direction. If price has crossed
    # either initial boundary, the exchange may have flexed/slid the operating
    # range and the unarchived intraday update makes the exact band unknowable.
    if current >= upper_boundary:
        return {
            "passed": False,
            "reason": "CIRCUIT_GUARD_DYNAMIC_UPPER_RANGE_FLEX_UNOBSERVED",
            "boundary": str(upper_boundary),
        }
    if current <= lower_boundary:
        return {
            "passed": False,
            "reason": "CIRCUIT_GUARD_DYNAMIC_LOWER_RANGE_FLEX_UNOBSERVED",
            "boundary": str(lower_boundary),
        }
    upper_distance_pct = (upper_boundary - current) / current * Decimal("100")
    lower_distance_pct = (current - lower_boundary) / current * Decimal("100")
    nearest_distance_pct = min(upper_distance_pct, lower_distance_pct)
    passed = nearest_distance_pct > MINIMUM_CIRCUIT_DISTANCE_PCT
    nearest_boundary = (
        "UPPER" if upper_distance_pct <= lower_distance_pct else "LOWER"
    )
    return {
        "passed": passed,
        "reason": (
            None if passed
            else "CIRCUIT_GUARD_WITHIN_1_5PCT_OF_INITIAL_DYNAMIC_BOUNDARY"
        ),
        "boundary": str(
            upper_boundary if nearest_boundary == "UPPER" else lower_boundary
        ),
        "nearest_boundary": nearest_boundary,
        "upper_distance_pct": str(upper_distance_pct),
        "lower_distance_pct": str(lower_distance_pct),
        "nearest_distance_pct": str(nearest_distance_pct),
        "side": direction,
    }
