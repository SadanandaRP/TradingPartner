"""Live-only FYERS market-data adapter with fail-closed quote quality checks."""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone
from typing import Iterable

from services.fyers_connection import get_fyers_client
from core.time_utils import require_aware

WATCHLIST = {
    "RELIANCE": "NSE:RELIANCE-EQ", "HDFCBANK": "NSE:HDFCBANK-EQ",
    "ICICIBANK": "NSE:ICICIBANK-EQ", "INFY": "NSE:INFY-EQ",
    "LT": "NSE:LT-EQ", "SBIN": "NSE:SBIN-EQ", "TCS": "NSE:TCS-EQ",
    "BHARTIARTL": "NSE:BHARTIARTL-EQ", "AXISBANK": "NSE:AXISBANK-EQ",
    "KOTAKBANK": "NSE:KOTAKBANK-EQ", "INDUSINDBK": "NSE:INDUSINDBK-EQ",
    "BAJFINANCE": "NSE:BAJFINANCE-EQ", "BAJAJFINSV": "NSE:BAJAJFINSV-EQ",
    "SHRIRAMFIN": "NSE:SHRIRAMFIN-EQ", "MARUTI": "NSE:MARUTI-EQ",
    "M&M": "NSE:M&M-EQ", "TATAMOTORS": "NSE:TATAMOTORS-EQ",
    "SUNPHARMA": "NSE:SUNPHARMA-EQ", "DRREDDY": "NSE:DRREDDY-EQ",
    "CIPLA": "NSE:CIPLA-EQ", "HCLTECH": "NSE:HCLTECH-EQ",
    "WIPRO": "NSE:WIPRO-EQ", "BEL": "NSE:BEL-EQ", "HAL": "NSE:HAL-EQ",
    "ITC": "NSE:ITC-EQ",
}
SECTOR_MAP = {
    "RELIANCE":"ENERGY","HDFCBANK":"BANKS","ICICIBANK":"BANKS","SBIN":"BANKS",
    "AXISBANK":"BANKS","KOTAKBANK":"BANKS","INDUSINDBK":"BANKS",
    "BAJFINANCE":"FINANCE","BAJAJFINSV":"FINANCE","SHRIRAMFIN":"FINANCE",
    "LT":"INDUSTRIALS","BEL":"INDUSTRIALS","HAL":"INDUSTRIALS",
    "MARUTI":"AUTOMOBILES","M&M":"AUTOMOBILES","TATAMOTORS":"AUTOMOBILES",
    "SUNPHARMA":"PHARMA","DRREDDY":"PHARMA","CIPLA":"PHARMA",
    "TCS":"IT","INFY":"IT","HCLTECH":"IT","WIPRO":"IT",
    "BHARTIARTL":"TELECOM","ITC":"FMCG",
}

MAX_QUOTE_AGE_SECONDS = 15
MAX_FUTURE_CLOCK_SKEW_SECONDS = 0.0
MAX_ENTRY_SPREAD_PCT = 0.08

class MarketDataUnavailable(RuntimeError):
    pass

def canonical_symbol(symbol: str) -> str:
    import re
    value = str(symbol or "").strip().upper()
    if value in WATCHLIST:return WATCHLIST[value]
    if value in WATCHLIST.values():return value
    if re.fullmatch(r"NSE:[A-Z0-9&_-]+-(?:EQ|INDEX)",value):return value
    if re.fullmatch(r"[A-Z0-9&_-]+",value):return "NSE:"+value+"-EQ"
    raise ValueError(f"Invalid NSE symbol: {value or '(empty)'}")

def display_symbol(fyers_symbol: str) -> str:
    return next((name for name, code in WATCHLIST.items() if code == fyers_symbol), fyers_symbol)

def _epoch_seconds(timestamp) -> float | None:
    try:
        if timestamp is None or isinstance(timestamp, bool):
            return None
        value = float(timestamp)
        if not math.isfinite(value) or value <= 0:
            return None
        # FYERS normally returns epoch seconds; tolerate epoch milliseconds.
        if value > 10_000_000_000:
            value /= 1000
        return value
    except (TypeError, ValueError, OverflowError):
        return None

def quote_age_seconds(timestamp, *, now=None) -> float | None:
    epoch = _epoch_seconds(timestamp)
    if epoch is None:return None
    try:
        if now is None:
            current=datetime.now(timezone.utc).timestamp()
        elif isinstance(now,datetime):
            current=require_aware(now,field="now").astimezone(timezone.utc).timestamp()
        else:
            current=float(now)
    except (TypeError,ValueError,OverflowError):
        return None
    if not math.isfinite(current):return None
    return round(current-epoch,6)

def quote_is_fresh(timestamp, *, max_age_seconds=MAX_QUOTE_AGE_SECONDS, now=None) -> bool:
    age=quote_age_seconds(timestamp,now=now)
    return age is not None and 0<=age<=max_age_seconds

def validate_quote(*, bid, ask, ltp, volume, timestamp, received_at=None,
                   max_age_seconds=MAX_QUOTE_AGE_SECONDS,
                   max_spread_pct=MAX_ENTRY_SPREAD_PCT, now=None) -> dict:
    """Return separate quote usability and new-entry eligibility decisions.

    A wide spread blocks new entries but does not invalidate an otherwise fresh
    two-sided quote needed to monitor or exit an existing paper position.
    """
    reasons = []
    try:
        bid_value, ask_value, ltp_value = float(bid or 0), float(ask or 0), float(ltp or 0)
        volume_value = int(volume or 0)
    except (TypeError, ValueError, OverflowError):
        bid_value = ask_value = ltp_value = 0.0
        volume_value = 0
        reasons.append("NON_NUMERIC_QUOTE_FIELD")
    if not all(math.isfinite(x) for x in (bid_value, ask_value, ltp_value)):
        reasons.append("NON_FINITE_PRICE")
    if bid_value <= 0: reasons.append("MISSING_OR_ZERO_BID")
    if ask_value <= 0: reasons.append("MISSING_OR_ZERO_ASK")
    if ltp_value <= 0: reasons.append("MISSING_OR_ZERO_LTP")
    crossed = bid_value > 0 and ask_value > 0 and ask_value < bid_value
    if crossed: reasons.append("CROSSED_MARKET")
    # FYERS `tt` is the last-traded timestamp. A newly received REST
    # response does NOT prove that its market values are current. Use last-trade
    # age as the conservative market-data freshness proxy and retain response
    # receipt age separately for diagnostics.
    snapshot_time = received_at if received_at is not None else timestamp
    snapshot_age = quote_age_seconds(snapshot_time, now=now)
    last_trade_age = quote_age_seconds(timestamp, now=now)
    age = last_trade_age
    if age is None: reasons.append("MISSING_LAST_TRADE_TIMESTAMP")
    elif age < 0: reasons.append("FUTURE_LAST_TRADE_TIMESTAMP")
    elif age > max_age_seconds: reasons.append("STALE_QUOTE")
    if snapshot_age is None: reasons.append("MISSING_OR_INVALID_SNAPSHOT_TIME")
    elif snapshot_age < 0: reasons.append("FUTURE_SNAPSHOT_TIME")
    elif snapshot_age > max_age_seconds: reasons.append("STALE_RESPONSE_SNAPSHOT")
    if volume_value < 0: reasons.append("INVALID_VOLUME")
    spread_pct = None
    if bid_value > 0 and ask_value > 0 and not crossed:
        midpoint = bid_value + (ask_value - bid_value) / 2
        spread_pct = (ask_value - bid_value) / midpoint * 100 if midpoint else None
    structural_reasons = list(reasons)
    quote_valid = not structural_reasons
    entry_reasons = list(reasons)
    if last_trade_age is None: entry_reasons.append("MISSING_LAST_TRADE_TIMESTAMP")
    elif last_trade_age < 0: entry_reasons.append("FUTURE_LAST_TRADE_TIMESTAMP")
    elif last_trade_age > max_age_seconds: entry_reasons.append("STALE_LAST_TRADE")
    if volume_value <= 0: entry_reasons.append("ZERO_OR_MISSING_VOLUME")
    if spread_pct is None: entry_reasons.append("SPREAD_UNAVAILABLE")
    elif spread_pct > max_spread_pct: entry_reasons.append("SPREAD_ABOVE_ENTRY_LIMIT")
    return {
        "quote_valid": quote_valid,
        "entry_eligible": quote_valid and not entry_reasons,
        "spread_pct": round(spread_pct, 4) if spread_pct is not None else None,
        "quote_age_seconds": age,
        "quote_fresh": age is not None and 0<=age<=max_age_seconds,
        "snapshot_received_at": snapshot_time,
        "snapshot_age_seconds": snapshot_age,
        "last_trade_age_seconds": last_trade_age,
        "last_trade_timestamp": timestamp,
        "quality_reasons": list(dict.fromkeys(reasons)),
        "entry_rejection_reasons": list(dict.fromkeys(entry_reasons)),
    }

def fetch_live_quotes(symbols: Iterable[str] | None = None) -> list[dict]:
    client = get_fyers_client()
    if client is None:
        raise MarketDataUnavailable("FYERS is disconnected. Connect FYERS to load market data.")
    requested = list(dict.fromkeys(canonical_symbol(s) for s in (symbols or WATCHLIST.keys())))
    if not requested:
        return []
    if len(requested) > 25:
        raise ValueError("A maximum of 25 symbols can be requested.")
    request_started_at = datetime.now(timezone.utc).timestamp()
    request_started_monotonic = time.monotonic()
    try:
        response = client.quotes({"symbols": ",".join(requested)})
    except Exception as exc:
        raise MarketDataUnavailable("FYERS quote request failed. Check token validity and Market Data permission.") from exc
    if not isinstance(response, dict) or response.get("s") != "ok":
        raise MarketDataUnavailable("FYERS did not return a successful quote response.")
    received_at = datetime.now(timezone.utc).timestamp()
    request_latency_seconds = max(0.0, time.monotonic() - request_started_monotonic)
    by_symbol = {}
    for item in response.get("d", []):
        if not isinstance(item, dict) or item.get("s") != "ok":
            continue
        values = item.get("v") or {}
        symbol = item.get("n") or values.get("symbol")
        if symbol not in requested:
            continue
        check = validate_quote(bid=values.get("bid"), ask=values.get("ask"),
            ltp=values.get("lp"), volume=values.get("volume"), timestamp=values.get("tt"),
            received_at=received_at)
        try:
            bid, ask, ltp = float(values.get("bid") or 0), float(values.get("ask") or 0), float(values.get("lp") or 0)
            volume = int(values.get("volume") or 0)
        except (TypeError, ValueError, OverflowError):
            bid = ask = ltp = 0.0
            volume = 0
        by_symbol[symbol] = {
            "symbol": display_symbol(symbol), "fyers_symbol": symbol,
            "bid": bid if bid > 0 else None, "ask": ask if ask > 0 else None,
            "ltp": ltp if ltp > 0 else None, "spread_pct": check["spread_pct"],
            "volume": volume, "change": values.get("ch"), "change_pct": values.get("chp"),
            "open": values.get("open_price"), "high": values.get("high_price"),
            "low": values.get("low_price"), "previous_close": values.get("prev_close_price"),
            "timestamp": values.get("tt"), "quote_age_seconds": check["quote_age_seconds"],
            "snapshot_received_at": check["snapshot_received_at"],
            "snapshot_age_seconds": check["snapshot_age_seconds"],
            "request_started_at": request_started_at,
            "response_received_at": received_at,
            "request_latency_seconds": round(request_latency_seconds, 6),
            "last_trade_timestamp": check["last_trade_timestamp"],
            "last_trade_age_seconds": check["last_trade_age_seconds"],
            "quote_fresh": check["quote_fresh"], "quote_valid": check["quote_valid"],
            "entry_eligible": check["entry_eligible"],
            "quality_reasons": check["quality_reasons"],
            "entry_rejection_reasons": check["entry_rejection_reasons"],
            "score": None, "source": "FYERS",
        }
    # Return a row for every requested symbol so missing responses are visible.
    rows = []
    for symbol in requested:
        if symbol in by_symbol:
            rows.append(by_symbol[symbol])
        else:
            rows.append({
                "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                "bid": None, "ask": None, "ltp": None, "spread_pct": None,
                "volume": 0, "timestamp": None, "quote_age_seconds": None,
                "snapshot_received_at": received_at, "snapshot_age_seconds": quote_age_seconds(received_at),
                "request_started_at": request_started_at, "response_received_at": received_at,
                "request_latency_seconds": round(request_latency_seconds, 6),
                "last_trade_timestamp": None, "last_trade_age_seconds": None,
                "quote_fresh": False, "quote_valid": False, "entry_eligible": False,
                "quality_reasons": ["SYMBOL_MISSING_FROM_FYERS_RESPONSE"],
                "entry_rejection_reasons": ["SYMBOL_MISSING_FROM_FYERS_RESPONSE"],
                "score": None, "source": "FYERS",
            })
    return rows

def quality_report(quotes: list[dict] | None = None, *, expected_symbols: Iterable[str] | None = None) -> dict:
    expected = list(dict.fromkeys(canonical_symbol(s) for s in (expected_symbols or WATCHLIST.keys())))
    rows = quotes or []
    valid = sum(1 for row in rows if row.get("quote_valid"))
    entry_eligible = sum(1 for row in rows if row.get("entry_eligible"))
    per_symbol = [{
        "symbol": row.get("symbol"), "fyers_symbol": row.get("fyers_symbol"),
        "status": "VALID" if row.get("quote_valid") else "INVALID",
        "entry_status": "ELIGIBLE" if row.get("entry_eligible") else "BLOCKED",
        "bid": row.get("bid"), "ask": row.get("ask"), "ltp": row.get("ltp"),
        "spread_pct": row.get("spread_pct"), "quote_age_seconds": row.get("quote_age_seconds"),
        "snapshot_received_at": row.get("snapshot_received_at"),
        "last_trade_timestamp": row.get("last_trade_timestamp"),
        "last_trade_age_seconds": row.get("last_trade_age_seconds"),
        "snapshot_age_seconds": row.get("snapshot_age_seconds"),
        "volume": row.get("volume"), "reasons": row.get("quality_reasons", []),
        "entry_rejection_reasons": row.get("entry_rejection_reasons", []),
    } for row in rows]
    received_symbols = {row.get("fyers_symbol") for row in rows}
    missing = [display_symbol(symbol) for symbol in expected if symbol not in received_symbols]
    # A missing response row is already represented as invalid, but report its symbol explicitly.
    missing.extend(row["symbol"] for row in rows if "SYMBOL_MISSING_FROM_FYERS_RESPONSE" in row.get("quality_reasons", []))
    complete = bool(expected) and len(rows) == len(expected) and valid == len(expected) and entry_eligible == len(expected)
    connected = get_fyers_client() is not None
    return {
        "status": "OK" if complete else "DEGRADED",
        "source": "FYERS" if connected else "DISCONNECTED",
        "provider": "FYERS",
        "symbols_expected": len(expected), "symbols_received": len(rows),
        "missing_symbols": list(dict.fromkeys(missing)),
        "valid_two_sided_quotes": valid,
        "entry_eligible_symbols": entry_eligible,
        "invalid_or_stale_symbols": len(rows) - valid,
        "max_quote_age_seconds": MAX_QUOTE_AGE_SECONDS,
        "max_future_clock_skew_seconds": MAX_FUTURE_CLOCK_SKEW_SECONDS,
        "snapshot_timestamp_basis": "FYERS_TT_LAST_TRADE_TIME_USED_AS_CONSERVATIVE_MARKET_FRESHNESS_PROXY; LOCAL_RESPONSE_RECEIPT_TIME_IS_DIAGNOSTIC_ONLY",
        "max_last_trade_age_seconds_for_entry": MAX_QUOTE_AGE_SECONDS,
        "max_entry_spread_pct": MAX_ENTRY_SPREAD_PCT,
        "per_symbol": per_symbol,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False,
        "reason": "All requested symbols have fresh, valid two-sided quotes." if complete else
            "One or more requested symbols are missing, stale, crossed or have invalid prices. New entries remain blocked unless the individual quote passes every entry-quality check.",
    }
