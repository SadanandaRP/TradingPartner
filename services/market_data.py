"""Live-only FYERS market-data adapter. No synthetic/demo fallback is permitted."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from services.fyers_connection import get_fyers_client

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

def quote_is_fresh(timestamp, *, max_age_seconds=15) -> bool:
    try:
        ts=float(timestamp)
        age=datetime.now(timezone.utc).timestamp()-ts
        return -5 <= age <= max_age_seconds
    except (TypeError,ValueError):
        return False

def fetch_live_quotes(symbols: Iterable[str] | None = None) -> list[dict]:
    client = get_fyers_client()
    if client is None:
        raise MarketDataUnavailable("FYERS is disconnected. Connect FYERS to load market data.")
    requested = list(dict.fromkeys(canonical_symbol(s) for s in (symbols or WATCHLIST.keys())))
    if not requested:
        return []
    if len(requested) > 25:
        raise ValueError("A maximum of 25 symbols can be requested.")
    try:
        response = client.quotes({"symbols": ",".join(requested)})
    except Exception as exc:
        raise MarketDataUnavailable("FYERS quote request failed. Check token validity and Market Data permission.") from exc
    if not isinstance(response, dict) or response.get("s") != "ok":
        raise MarketDataUnavailable("FYERS did not return a successful quote response.")
    rows = []
    for item in response.get("d", []):
        if not isinstance(item, dict) or item.get("s") != "ok":
            continue
        values = item.get("v") or {}
        symbol = item.get("n") or values.get("symbol")
        if symbol not in requested:
            continue
        try:
            bid = float(values.get("bid") or 0)
            ask = float(values.get("ask") or 0)
            ltp = float(values.get("lp") or 0)
            volume = int(values.get("volume") or 0)
        except (TypeError, ValueError):
            continue
        spread = ((ask - bid) / ((ask + bid) / 2) * 100) if bid > 0 and ask > 0 and ask >= bid else None
        timestamp = values.get("tt")
        fresh = quote_is_fresh(timestamp)
        rows.append({
            "symbol": display_symbol(symbol),
            "fyers_symbol": symbol,
            "bid": bid if bid > 0 else None,
            "ask": ask if ask > 0 else None,
            "ltp": ltp if ltp > 0 else None,
            "spread_pct": round(spread, 4) if spread is not None else None,
            "volume": volume,
            "change": values.get("ch"),
            "change_pct": values.get("chp"),
            "open": values.get("open_price"),
            "high": values.get("high_price"),
            "low": values.get("low_price"),
            "previous_close": values.get("prev_close_price"),
            "timestamp": timestamp,
            "quote_fresh": fresh,
            "score": None,
            "source": "FYERS",
            "quote_valid": bool(bid > 0 and ask > 0 and ask >= bid and fresh),
        })
    return rows

def quality_report(quotes: list[dict] | None = None) -> dict:
    connected = get_fyers_client() is not None
    rows = quotes or []
    valid = sum(1 for row in rows if row.get("quote_valid"))
    expected = len(WATCHLIST)
    complete = bool(rows) and len(rows) == expected and valid == len(rows)
    return {
        "status": "OK" if complete else "DEGRADED",
        "source": "FYERS" if connected else "DISCONNECTED",
        "provider": "FYERS",
        "symbols_expected": expected,
        "symbols_received": len(rows),
        "missing_symbols": max(0, expected - len(rows)),
        "valid_two_sided_quotes": valid,
        "missing_or_invalid_quotes": len(rows) - valid,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False,
        "reason": "Live FYERS quotes received." if complete else (
            "FYERS is disconnected or one or more symbols have missing/invalid bid-ask data."
        ),
    }
