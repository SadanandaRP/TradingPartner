"""Independent integrity and indicator checks for scanner research inputs.

These checks do not generate signals or authorize entries. Any failed check
is a hard research rejection; final paper-entry gates remain independent.
"""
from decimal import Decimal, InvalidOperation
from core.time_utils import normalize_epoch_seconds, epoch_ist_date

D = Decimal


def _number(value, field):
    if isinstance(value, bool):
        raise ValueError(f"{field}_NOT_NUMERIC")
    try:
        result = D(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field}_NOT_NUMERIC")
    if not result.is_finite():
        raise ValueError(f"{field}_NOT_FINITE")
    return result


def validate_candles(candles, *, interval_seconds=None, require_contiguous=False):
    """Validate candle schema, OHLCV relationships and timestamp ordering."""
    errors = []
    samples = []
    previous = None
    session = None
    checked = 0
    for index, candle in enumerate(candles or []):
        try:
            stamp = normalize_epoch_seconds(candle["timestamp"])
            values = {key: _number(candle[key], key.upper())
                      for key in ("open", "high", "low", "close", "volume")}
            o, h, low, close, volume = (values[k] for k in ("open", "high", "low", "close", "volume"))
            if min(o, h, low, close) <= 0:
                raise ValueError("NON_POSITIVE_OHLC")
            if volume < 0:
                raise ValueError("NEGATIVE_VOLUME")
            if h < max(o, low, close) or low > min(o, h, close):
                raise ValueError("INCONSISTENT_OHLC")
            if previous is not None:
                if stamp <= previous:
                    raise ValueError("DUPLICATE_OR_OUT_OF_ORDER_TIMESTAMP")
                if require_contiguous and interval_seconds and stamp - previous != interval_seconds:
                    raise ValueError("MISSING_OR_IRREGULAR_INTERVAL")
                if require_contiguous and session != epoch_ist_date(stamp):
                    raise ValueError("CROSS_SESSION_SERIES")
            previous = stamp
            session = epoch_ist_date(stamp)
            checked += 1
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            reason = str(exc) or "INVALID_CANDLE"
            errors.append({"index": index, "reason": reason})
            if len(samples) < 5:
                samples.append({"index": index, "reason": reason})
    return {"status": "PASS" if not errors and checked == len(candles or []) and checked else "FAIL",
            "valid": not errors and checked == len(candles or []) and checked > 0,
            "candles_checked": checked, "error_count": len(errors), "errors": samples}


def _reference_ema(values, period):
    if len(values) < period:
        return None
    seed = sum(values[:period], D(0)) / D(period)
    alpha = D(2) / D(period + 1)
    for value in values[period:]:
        seed = value * alpha + seed * (D(1) - alpha)
    return seed


def _reference_atr(candles, period=14):
    if len(candles) < period:
        return None
    ranges = []
    for i, candle in enumerate(candles):
        high, low = _number(candle["high"], "HIGH"), _number(candle["low"], "LOW")
        previous_close = _number(candles[i - 1]["close"], "CLOSE") if i else _number(candle["close"], "CLOSE")
        ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))
    value = sum(ranges[:period], D(0)) / D(period)
    for current in ranges[period:]:
        value = (value * D(period - 1) + current) / D(period)
    return value


def _reference_vwap(candles):
    total_pv = D(0)
    total_volume = D(0)
    active_day = None
    for candle in candles:
        day = epoch_ist_date(candle["timestamp"])
        if active_day is not None and day != active_day:
            total_pv = total_volume = D(0)
        active_day = day
        typical = (_number(candle["high"], "HIGH") +
                   _number(candle["low"], "LOW") +
                   _number(candle["close"], "CLOSE")) / D(3)
        volume = _number(candle["volume"], "VOLUME")
        total_pv += typical * volume
        total_volume += volume
    return total_pv / total_volume if total_volume else None


def _reference_adx(candles, period=14):
    if len(candles) < period * 2 + 1:
        return None
    true_ranges = []
    plus, minus = [], []
    for i, candle in enumerate(candles):
        high, low = _number(candle["high"], "HIGH"), _number(candle["low"], "LOW")
        previous_close = _number(candles[i - 1]["close"], "CLOSE") if i else _number(candle["close"], "CLOSE")
        true_ranges.append(max(high-low, abs(high-previous_close), abs(low-previous_close)))
        if i:
            up = high - _number(candles[i-1]["high"], "HIGH")
            down = _number(candles[i-1]["low"], "LOW") - low
            plus.append(max(up, D(0)) if up > down and up > 0 else D(0))
            minus.append(max(down, D(0)) if down > up and down > 0 else D(0))
    dx = []
    for i in range(period - 1, len(plus)):
        start = i - period + 1
        tr = sum(true_ranges[start + 1:i + 2], D(0))
        p = sum(plus[start:i + 1], D(0))
        m = sum(minus[start:i + 1], D(0))
        dx.append(D(0) if tr == 0 or p + m == 0 else abs(p - m) / (p + m) * D(100))
    if len(dx) < period:
        return None
    value = sum(dx[:period], D(0)) / D(period)
    for current in dx[period:]:
        value = (value * D(period - 1) + current) / D(period)
    return value


def verify_indicators(candles_5m, candles_15m, engine):
    """Compare engine outputs to separately implemented reference formulas."""
    from services.strategy_engine import ema, atr, vwap, adx, dec
    closes = [dec(row["close"]) for row in candles_5m]
    engine_values = {
        "ema20": ema(closes, 20)[-1],
        "atr14": atr(candles_5m, 14)[-1],
        "vwap": vwap(candles_5m)[-1],
        "adx14_15m": adx(candles_15m, 14)[-1],
    }
    reference_values = {
        "ema20": _reference_ema([_number(x["close"], "CLOSE") for x in candles_5m], 20),
        "atr14": _reference_atr(candles_5m, 14),
        "vwap": _reference_vwap(candles_5m),
        "adx14_15m": _reference_adx(candles_15m, 14),
    }
    checks = {}
    for key, expected in reference_values.items():
        actual = engine_values[key]
        if actual is None or expected is None:
            checks[key] = {"status": "UNAVAILABLE"}
            continue
        difference = abs(actual - expected)
        tolerance = max(D("0.00000001"), abs(expected) * D("0.0000000001"))
        checks[key] = {"status": "PASS" if difference <= tolerance else "FAIL",
                       "engine_value": str(actual), "reference_value": str(expected),
                       "absolute_difference": str(difference)}
    required = [checks[k]["status"] for k in checks]
    valid = all(status == "PASS" for status in required)
    return {"status": "PASS" if valid else "FAIL", "valid": valid, "checks": checks,
            "method": "INDEPENDENT_DECIMAL_REFERENCE"}
