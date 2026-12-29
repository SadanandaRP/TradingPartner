"""Read-only retrieval of the current FYERS equity MIS margin snapshot.

The public feed is a current snapshot, not a historical date-range API.
Only the date supplied by FYERS is used; the snapshot is never backdated.
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from urllib.error import URLError, HTTPError
from urllib.request import Request, urlopen
import json

FYERS_EQUITY_MARGIN_URL = (
    "https://public.fyers.in/website/margin-calculator/equity/eq_website_upload.json"
)
HISTORICAL_MIS_SNAPSHOT_SOURCE = "FYERS_PUBLIC_EQUITY_MARGIN_FEED"
HISTORICAL_MIS_SNAPSHOT_EXCHANGE = "NSE"
MAX_SUPPORTED_MIS_LEVERAGE = Decimal("5")
REQUEST_TIMEOUT_SECONDS = 20


def _parse_snapshot_date(value):
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError("FYERS_MIS_SNAPSHOT_DATE_MISSING")
    raw = value.strip()
    for pattern in ("%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            parsed = datetime.strptime(raw, pattern).date()
            if parsed > datetime.now(ZoneInfo("Asia/Kolkata")).date():
                raise RuntimeError("FYERS_MIS_SNAPSHOT_DATE_IS_IN_FUTURE")
            return parsed.isoformat()
        except ValueError:
            continue
    raise RuntimeError("FYERS_MIS_SNAPSHOT_DATE_INVALID")


def _parse_multiplier(value):
    try:
        multiplier = Decimal(str(value).strip())
    except (InvalidOperation, TypeError, ValueError, AttributeError) as exc:
        raise RuntimeError("INVALID_FYERS_MIS_MULTIPLIER") from exc
    if (
        not multiplier.is_finite()
        or multiplier != multiplier.to_integral_value()
        or multiplier < 1
        or multiplier > MAX_SUPPORTED_MIS_LEVERAGE
    ):
        raise RuntimeError("INVALID_FYERS_MIS_MULTIPLIER")
    return str(int(multiplier))


def _validated_snapshot(payload):
    if not isinstance(payload, dict):
        raise RuntimeError("FYERS_MIS_RESPONSE_NOT_AN_OBJECT")
    snapshot_date = _parse_snapshot_date(payload.get("date"))
    rows = payload.get("data")
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("FYERS_MIS_RESPONSE_DATA_MISSING")

    result = {}
    for row in rows:
        if not isinstance(row, dict):
            raise RuntimeError("INVALID_FYERS_MIS_ROW")
        exchange = str(row.get("exchange") or "").strip().upper()
        if exchange != HISTORICAL_MIS_SNAPSHOT_EXCHANGE:
            continue
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            raise RuntimeError("FYERS_MIS_SYMBOL_MISSING")
        if symbol in result:
            raise RuntimeError("DUPLICATE_FYERS_MIS_SYMBOL")
        result[symbol] = _parse_multiplier(row.get("intraday_multiplier"))

    if not result:
        raise RuntimeError("FYERS_MIS_NSE_ROWS_MISSING")
    return {
        "date": snapshot_date,
        "exchange": HISTORICAL_MIS_SNAPSHOT_EXCHANGE,
        "source": HISTORICAL_MIS_SNAPSHOT_SOURCE,
        "mapped_symbols": len(result),
        "multipliers_by_session": {snapshot_date: result},
        "historical_backdating": False,
        "missing_snapshot_behavior": "REJECT_ENTRY",
    }


def load_historical_mis_snapshot():
    """Fetch and validate one current FYERS snapshot for the replay run."""
    request = Request(
        FYERS_EQUITY_MARGIN_URL,
        headers={"Accept": "application/json", "User-Agent": "TradingPartner-HistoricalReplay/1.0"},
        method="GET",
    )
    try:
        with urlopen(request, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            if getattr(response, "status", 200) != 200:
                raise RuntimeError("FYERS_MIS_HTTP_STATUS_NOT_OK")
            raw = response.read(5_000_001)
        if len(raw) > 5_000_000:
            raise RuntimeError("FYERS_MIS_RESPONSE_TOO_LARGE")
        payload = json.loads(raw.decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"FYERS_MIS_SNAPSHOT_FETCH_FAILED: {type(exc).__name__}: {str(exc)[:180]}"
        ) from exc
    return _validated_snapshot(payload)


def historical_mis_multipliers_by_session(snapshot=None):
    """Return a defensive copy of the FYERS-date-keyed NSE multiplier mapping."""
    active = snapshot if snapshot is not None else load_historical_mis_snapshot()
    mapping = active.get("multipliers_by_session")
    if not isinstance(mapping, dict):
        raise RuntimeError("FYERS_MIS_SNAPSHOT_MAPPING_INVALID")
    return {
        str(day): dict(rows)
        for day, rows in mapping.items()
        if isinstance(rows, dict)
    }
