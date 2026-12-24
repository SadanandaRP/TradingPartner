"""Fail-closed checks for daily FYERS NSE cash-market security controls.

The daily symbol master exposes trade status, series, surveillance indicator and
static circuit prices. These checks are a paper-entry safety layer, not a live
exchange order-eligibility guarantee; live orders remain disabled.
"""
from decimal import Decimal, InvalidOperation

CIRCUIT_PROXIMITY_BUFFER_PCT = Decimal("0.50")
_CLEAN_SURVEILLANCE_VALUES = {
    "", "0", "NA", "N/A", "NONE", "NIL", "NO", "NORMAL", "-",
    "NULL", "FALSE", "N", "NOT APPLICABLE", "NOT UNDER SURVEILLANCE",
}


def _optional_positive(value, field):
    if value is None or str(value).strip() == "":
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(field + "_INVALID") from exc
    if not parsed.is_finite() or parsed < 0:
        raise ValueError(field + "_INVALID")
    return parsed if parsed > 0 else None


def evaluate_security_control(control, *, side, ltp,
                               circuit_buffer_pct=CIRCUIT_PROXIMITY_BUFFER_PCT):
    """Validate current daily-master eligibility and avoid entries near circuits."""
    reasons = []
    if side not in {"LONG", "SHORT"}:
        reasons.append("SECURITY_SIDE_INVALID")
    if not isinstance(control, dict):
        return {"status": "NOT_VERIFIED", "allowed": False,
                "reasons": ["SECURITY_CONTROL_MASTER_MISSING"]}

    if control.get("trade_status") != 1:
        reasons.append("SECURITY_NOT_ACTIVE_IN_FYERS_MASTER")

    series = str(control.get("series") or "").strip().upper()
    if series != "EQ":
        reasons.append("SECURITY_SERIES_NOT_INTRADAY_EQ")

    surveillance = control.get("surveillance_status")
    if surveillance is None:
        reasons.append("SECURITY_SURVEILLANCE_STATUS_UNKNOWN")
    elif str(surveillance).strip().upper() not in _CLEAN_SURVEILLANCE_VALUES:
        reasons.append("SECURITY_UNDER_ASM_GSM_SURVEILLANCE")

    try:
        price = Decimal(str(ltp))
        if not price.is_finite() or price <= 0:
            raise ValueError()
    except (InvalidOperation, TypeError, ValueError):
        price = None
        reasons.append("SECURITY_LTP_INVALID")

    try:
        upper = _optional_positive(control.get("upper_price"), "UPPER_CIRCUIT")
        lower = _optional_positive(control.get("lower_price"), "LOWER_CIRCUIT")
        buffer_pct = Decimal(str(circuit_buffer_pct))
        if not buffer_pct.is_finite() or buffer_pct < 0 or buffer_pct > 5:
            raise ValueError("CIRCUIT_BUFFER_CONFIGURATION_INVALID")
        if (upper is None) != (lower is None):
            raise ValueError("CIRCUIT_BAND_INCOMPLETE")
        if upper is not None and lower is not None and lower >= upper:
            raise ValueError("CIRCUIT_BAND_ORDER_INVALID")
    except (InvalidOperation, TypeError, ValueError) as exc:
        upper = lower = None
        reasons.append(str(exc) if str(exc).startswith("CIRCUIT_") else "CIRCUIT_BAND_DATA_INVALID")
        buffer_pct = CIRCUIT_PROXIMITY_BUFFER_PCT

    band_status = "NOT_PUBLISHED_OR_DYNAMIC"
    if upper is not None and lower is not None and price is not None:
        band_status = "STATIC_BAND_CHECKED"
        if price > upper or price < lower:
            reasons.append("SECURITY_LTP_OUTSIDE_PUBLISHED_CIRCUIT_BAND")
        else:
            buffer = price * buffer_pct / Decimal("100")
            if upper - price <= buffer:
                reasons.append("SECURITY_NEAR_UPPER_CIRCUIT")
            if price - lower <= buffer:
                reasons.append("SECURITY_NEAR_LOWER_CIRCUIT")

    return {
        "status": "BLOCKED" if reasons else "CLEAR",
        "allowed": not reasons,
        "reasons": list(dict.fromkeys(reasons)),
        "series": series or None,
        "trade_status": control.get("trade_status"),
        "surveillance_status": surveillance,
        "upper_price": str(upper) if upper is not None else None,
        "lower_price": str(lower) if lower is not None else None,
        "price_band_status": band_status,
        "circuit_buffer_pct": str(buffer_pct),
        "cas_eligible": control.get("cas_eligible"),
        "master_session_date": control.get("master_session_date"),
    }
