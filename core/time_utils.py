"""Canonical UTC/IST timestamp handling for market and ledger data."""
from __future__ import annotations
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
import math

UTC = timezone.utc
IST = ZoneInfo("Asia/Kolkata")
MIN_EPOCH_SECONDS = 946684800
MAX_EPOCH_SECONDS = 4102444800

def require_aware(value: datetime, *, field: str = "datetime") -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must be timezone-aware")
    return value

def utc_now() -> datetime:
    return datetime.now(UTC)

def parse_utc_datetime(value, *, naive_timezone=UTC) -> datetime:
    """Parse ISO strings; legacy naive ledger values are explicitly interpreted as UTC."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("timestamp must be valid ISO-8601") from exc
    else:
        raise ValueError("timestamp must be an ISO-8601 string or datetime")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        if naive_timezone is None:
            raise ValueError("naive timestamp has no declared timezone")
        parsed = parsed.replace(tzinfo=naive_timezone)
    return parsed.astimezone(UTC)

def normalize_epoch_seconds(value) -> int:
    if value is None or isinstance(value, bool):
        raise ValueError("epoch timestamp is missing or invalid")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("epoch timestamp must be numeric") from exc
    if not math.isfinite(number) or number <= 0:
        raise ValueError("epoch timestamp must be finite and positive")
    if number > 10_000_000_000:
        number /= 1000.0
    if not MIN_EPOCH_SECONDS <= number < MAX_EPOCH_SECONDS:
        raise ValueError("epoch timestamp is outside supported 2000–2100 range")
    if not number.is_integer():
        raise ValueError("epoch timestamp must resolve to a whole second")
    return int(number)

def epoch_datetime(value) -> datetime:
    return datetime.fromtimestamp(normalize_epoch_seconds(value), UTC)

def epoch_ist_date(value) -> date:
    return epoch_datetime(value).astimezone(IST).date()

def candle_is_complete(timestamp, interval_seconds: int, *, now: datetime | None = None) -> bool:
    if interval_seconds <= 0:
        raise ValueError("interval_seconds must be positive")
    current = require_aware(now, field="now") if now is not None else utc_now()
    start = epoch_datetime(timestamp)
    return start.timestamp() + interval_seconds <= current.astimezone(UTC).timestamp()
