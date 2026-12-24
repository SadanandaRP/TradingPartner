"""Live-only FYERS market-data adapter with fail-closed quote quality checks."""
from __future__ import annotations

import math
import time
import threading
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Iterable

from services.fyers_connection import run_fyers_rest_call
from core.time_utils import require_aware
from core.config import resolve_stock_universe_size, settings

UNIVERSE_NAME = "NIFTY 50"
UNIVERSE_AS_OF = "2026-12-08"
_AVAILABLE_WATCHLIST = {
    "RELIANCE": "NSE:RELIANCE-EQ",
    "HDFCBANK": "NSE:HDFCBANK-EQ",
    "BHARTIARTL": "NSE:BHARTIARTL-EQ",
    "ICICIBANK": "NSE:ICICIBANK-EQ",
    "SBIN": "NSE:SBIN-EQ",
    "TCS": "NSE:TCS-EQ",
    "BAJFINANCE": "NSE:BAJFINANCE-EQ",
    "LT": "NSE:LT-EQ",
    "HINDUNILVR": "NSE:HINDUNILVR-EQ",
    "KOTAKBANK": "NSE:KOTAKBANK-EQ",
    "INFY": "NSE:INFY-EQ",
    "SUNPHARMA": "NSE:SUNPHARMA-EQ",
    "AXISBANK": "NSE:AXISBANK-EQ",
    "ADANIPORTS": "NSE:ADANIPORTS-EQ",
    "MARUTI": "NSE:MARUTI-EQ",
    "TITAN": "NSE:TITAN-EQ",
    "M&M": "NSE:M&M-EQ",
    "HCLTECH": "NSE:HCLTECH-EQ",
    "ETERNAL": "NSE:ETERNAL-EQ",
    "ITC": "NSE:ITC-EQ",
    "ULTRACEMCO": "NSE:ULTRACEMCO-EQ",
    "ADANIENT": "NSE:ADANIENT-EQ",
    "JSWSTEEL": "NSE:JSWSTEEL-EQ",
    "BEL": "NSE:BEL-EQ",
    "NTPC": "NSE:NTPC-EQ",
    "BAJAJFINSV": "NSE:BAJAJFINSV-EQ",
    "BAJAJ-AUTO": "NSE:BAJAJ-AUTO-EQ",
    "ONGC": "NSE:ONGC-EQ",
    "NESTLEIND": "NSE:NESTLEIND-EQ",
    "ASIANPAINT": "NSE:ASIANPAINT-EQ",
    "POWERGRID": "NSE:POWERGRID-EQ",
    "COALINDIA": "NSE:COALINDIA-EQ",
    "EICHERMOT": "NSE:EICHERMOT-EQ",
    "INDIGO": "NSE:INDIGO-EQ",
    "GRASIM": "NSE:GRASIM-EQ",
    "SHRIRAMFIN": "NSE:SHRIRAMFIN-EQ",
    "HINDALCO": "NSE:HINDALCO-EQ",
    "TATASTEEL": "NSE:TATASTEEL-EQ",
    "TECHM": "NSE:TECHM-EQ",
    "SBILIFE": "NSE:SBILIFE-EQ",
    "TRENT": "NSE:TRENT-EQ",
    "BSE": "NSE:BSE-EQ",
    "JIOFIN": "NSE:JIOFIN-EQ",
    "APOLLOHOSP": "NSE:APOLLOHOSP-EQ",
    "HDFCLIFE": "NSE:HDFCLIFE-EQ",
    "CIPLA": "NSE:CIPLA-EQ",
    "DRREDDY": "NSE:DRREDDY-EQ",
    "TATACONSUM": "NSE:TATACONSUM-EQ",
    "MAXHEALTH": "NSE:MAXHEALTH-EQ",
    "TMPV": "NSE:TMPV-EQ",
}

def _configured_watchlist(available: dict, requested_size: int | str | None = None) -> tuple[int, dict]:
    """Select the configured prefix of the maintained, deterministic roster."""
    raw_size = settings.stock_universe_size if requested_size is None else requested_size
    size = settings.validate_stock_universe_size(len(available)) if requested_size is None else resolve_stock_universe_size(raw_size, available_count=len(available))
    return size, dict(list(available.items())[:size])


# The universe size is parsed once by core.config; this module only applies it
# to the maintained roster. Index instruments are subscribed separately.
STOCK_UNIVERSE_SIZE, WATCHLIST = _configured_watchlist(_AVAILABLE_WATCHLIST)

SECTOR_MAP = {
    "RELIANCE": "ENERGY", "ONGC": "ENERGY", "COALINDIA": "ENERGY", "ADANIENT": "DIVERSIFIED",
    "HDFCBANK": "BANKS", "ICICIBANK": "BANKS", "SBIN": "BANKS", "KOTAKBANK": "BANKS", "AXISBANK": "BANKS",
    "BAJFINANCE": "FINANCE", "BAJAJFINSV": "FINANCE", "SHRIRAMFIN": "FINANCE", "JIOFIN": "FINANCE",
    "SBILIFE": "INSURANCE", "HDFCLIFE": "INSURANCE", "BSE": "FINANCIAL_MARKETS",
    "BHARTIARTL": "TELECOM",
    "TCS": "IT", "INFY": "IT", "HCLTECH": "IT", "TECHM": "IT",
    "SUNPHARMA": "PHARMA", "CIPLA": "PHARMA", "DRREDDY": "PHARMA",
    "APOLLOHOSP": "HEALTHCARE", "MAXHEALTH": "HEALTHCARE",
    "MARUTI": "AUTOMOBILES", "M&M": "AUTOMOBILES", "EICHERMOT": "AUTOMOBILES",
    "BAJAJ-AUTO": "AUTOMOBILES", "TMPV": "AUTOMOBILES",
    "HINDUNILVR": "FMCG", "ITC": "FMCG", "NESTLEIND": "FMCG", "TATACONSUM": "FMCG",
    "TITAN": "CONSUMER", "TRENT": "RETAIL", "ETERNAL": "CONSUMER",
    "LT": "INDUSTRIALS", "BEL": "INDUSTRIALS", "GRASIM": "INDUSTRIALS",
    "ADANIPORTS": "TRANSPORTATION", "INDIGO": "TRANSPORTATION",
    "JSWSTEEL": "METALS", "HINDALCO": "METALS", "TATASTEEL": "METALS",
    "NTPC": "UTILITIES", "POWERGRID": "UTILITIES",
    "ULTRACEMCO": "CEMENT", "ASIANPAINT": "PAINTS",
}
SECTOR_MAP = {symbol: sector for symbol, sector in SECTOR_MAP.items() if symbol in WATCHLIST}

MAX_QUOTE_AGE_SECONDS = 15
MAX_FUTURE_CLOCK_SKEW_SECONDS = 0.0

# Conservative process-wide FYERS Data API budget shared by history, quotes and depth.
# The configured local minute cap intentionally remains below the provider's 50/minute Standard limit.
_DEPTH_RATE_LOCK = threading.Lock()
_DEPTH_REQUEST_TIMES = deque()
_DEPTH_WINDOW_SECONDS = 60.0
_DEPTH_MAX_PER_MINUTE = settings.fyers_rest_max_requests_per_minute
_DEPTH_MAX_PER_SECOND = settings.fyers_rest_max_requests_per_second
_DEPTH_MIN_INTERVAL_SECONDS = 1.0 / _DEPTH_MAX_PER_SECOND
_DEPTH_CACHE = {}
_DEPTH_CACHE_LOCK = threading.Lock()
_DEPTH_CACHE_TTL_SECONDS = 35.0
_DEPTH_RATE_LIMIT_COOLDOWN_SECONDS = 60.0
_DEPTH_ERROR_CACHE_TTL_SECONDS = 5.0

def _wait_for_depth_rate_slot(*, max_wait_seconds: float = 1.5) -> None:
    """Acquire a shared FYERS REST slot without stalling request handlers.

    The previous implementation could sleep for the full 60-second quota
    window. The dashboard browser aborts after 15 seconds, leaving the server
    thread blocked and making every refresh appear broken. Wait briefly for
    normal spacing, then fail closed with a clear rate-budget diagnostic.
    """
    deadline = time.monotonic() + max(0.0, float(max_wait_seconds))
    while True:
        with _DEPTH_RATE_LOCK:
            now = time.monotonic()
            while _DEPTH_REQUEST_TIMES and now - _DEPTH_REQUEST_TIMES[0] >= _DEPTH_WINDOW_SECONDS:
                _DEPTH_REQUEST_TIMES.popleft()
            recent_second = [t for t in _DEPTH_REQUEST_TIMES if now - t < 1.0]
            wait_for = 0.0
            if len(recent_second) >= _DEPTH_MAX_PER_SECOND:
                wait_for = max(wait_for, 1.0 - (now - recent_second[0]) + 0.01)
            if len(_DEPTH_REQUEST_TIMES) >= _DEPTH_MAX_PER_MINUTE:
                wait_for = max(wait_for, _DEPTH_WINDOW_SECONDS - (now - _DEPTH_REQUEST_TIMES[0]) + 0.01)
            if _DEPTH_REQUEST_TIMES:
                wait_for = max(wait_for, _DEPTH_MIN_INTERVAL_SECONDS - (now - _DEPTH_REQUEST_TIMES[-1]))
            if wait_for <= 1e-6:
                _DEPTH_REQUEST_TIMES.append(now)
                return
            remaining = deadline - now
            if remaining <= 0 or wait_for > remaining:
                raise MarketDataUnavailable(
                    "FYERS REST request skipped: the local request budget is occupied. "
                    "The dashboard will retry on its next refresh; entry checks remain blocked."
                )
        time.sleep(min(wait_for, remaining))

class MarketDataUnavailable(RuntimeError):
    pass

_REST_COOLDOWN_LOCK = threading.Lock()
_REST_COOLDOWN_UNTIL = 0.0


def record_fyers_rate_limit(response) -> None:
    """Apply a cooldown that matches the provider's stated rate-limit window.

    FYERS uses -360 for per-second, per-minute and per-day limits. The code
    alone therefore must never be treated as proof of daily quota exhaustion.
    """
    global _REST_COOLDOWN_UNTIL
    if not isinstance(response, dict):
        return
    raw_code = response.get("code")
    try:
        code = int(raw_code)
    except (TypeError, ValueError, OverflowError):
        code = raw_code
    message = str(response.get("message") or response.get("msg") or response.get("error") or "")
    text = message.lower()
    now = time.time()

    # Only an explicit daily-quota message may pause REST until the next IST day.
    daily_limit = any(token in text for token in (
        "requests/day", "requests per day", "per-day limit", "daily api quota",
        "daily quota", "daily limit", "limit for the day", "blocked for the rest of the day",
    ))
    if daily_limit:
        from datetime import datetime, timedelta
        from zoneinfo import ZoneInfo
        ist = ZoneInfo("Asia/Kolkata")
        next_day = datetime.now(ist).date() + timedelta(days=1)
        until = datetime.combine(next_day, datetime.min.time(), tzinfo=ist).timestamp()
    else:
        rate_limited = code in (-360, -429, 429) or any(
            token in text for token in ("rate limit", "too many requests", "requests/second",
                                        "requests per second", "per-second", "requests/minute",
                                        "requests per minute", "per-minute", "429")
        )
        if not rate_limited:
            return

        retry_after = (
            response.get("retry_after") or response.get("Retry-After")
            or response.get("x_retry_after_ms") or response.get("X-Retry-After-Ms")
        )
        try:
            delay = float(retry_after)
            if "x_retry_after_ms" in response or "X-Retry-After-Ms" in response:
                delay /= 1000.0
            delay = max(1.0, min(300.0, delay))
        except (TypeError, ValueError, OverflowError):
            if any(token in text for token in ("per-second", "requests/second", "requests per second")):
                delay = 2.0
            elif any(token in text for token in ("per-minute", "requests/minute", "requests per minute")):
                delay = 60.0
            else:
                # Unknown -360/-429 window: brief conservative backoff, never a
                # fabricated until-midnight block.
                delay = 5.0
        until = now + delay

    with _REST_COOLDOWN_LOCK:
        _REST_COOLDOWN_UNTIL = max(_REST_COOLDOWN_UNTIL, until)


def assert_fyers_rest_available() -> None:
    with _REST_COOLDOWN_LOCK:
        remaining = _REST_COOLDOWN_UNTIL - time.time()
    if remaining > 0:
        raise MarketDataUnavailable(
            "FYERS REST requests are paused by the local rate-limit guard "
            f"for another {int(remaining) + 1} seconds."
        )

def wait_for_fyers_rest_available(*, max_wait_seconds: float = 1.5) -> None:
    """Wait for a short provider-directed cooldown within the caller's budget.

    A temporary -360/-429 backoff must delay the next REST call, not mark every
    remaining preload symbol failed. Daily-quota pauses remain effectively
    non-recoverable within this bounded wait and fail closed.
    """
    deadline = time.monotonic() + max(0.0, float(max_wait_seconds))
    while True:
        with _REST_COOLDOWN_LOCK:
            remaining = _REST_COOLDOWN_UNTIL - time.time()
        if remaining <= 0:
            return
        budget = deadline - time.monotonic()
        # Long cooldowns are daily-quota or extended provider blocks. Do not
        # make every symbol worker sleep for the same long interval.
        if remaining > 300 or budget <= 0 or remaining > budget:
            raise MarketDataUnavailable(
                "FYERS REST request deferred: provider cooldown remains active "
                f"for {int(remaining) + 1} seconds; available wait budget "
                f"{max(0, int(budget))} seconds."
            )
        time.sleep(min(remaining, budget))


def fyers_rest_budget_snapshot() -> dict:
    now_mono = time.monotonic()
    with _DEPTH_RATE_LOCK:
        while _DEPTH_REQUEST_TIMES and now_mono - _DEPTH_REQUEST_TIMES[0] >= _DEPTH_WINDOW_SECONDS:
            _DEPTH_REQUEST_TIMES.popleft()
        recent_second = sum(1 for stamp in _DEPTH_REQUEST_TIMES if now_mono - stamp < 1.0)
        recent_minute = len(_DEPTH_REQUEST_TIMES)
    with _REST_COOLDOWN_LOCK:
        cooldown_seconds = max(0, int(_REST_COOLDOWN_UNTIL - time.time()))
    return {
        "requests_last_minute": recent_minute,
        "requests_last_second": recent_second,
        "max_requests_per_minute": _DEPTH_MAX_PER_MINUTE,
        "max_requests_per_second": _DEPTH_MAX_PER_SECOND,
        "daily_budget_target": 4500,
        "cooldown_seconds": cooldown_seconds,
        "status": "PAUSED" if cooldown_seconds else "WITHIN_LOCAL_BUDGET",
    }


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
                   now=None) -> dict:
    """Return separate quote usability and new-entry eligibility decisions.

    The observed spread is a cost input, not a hard entry-rejection threshold.
    Structural validity, freshness, volume and a usable two-sided market remain
    mandatory for new entries.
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
    # FYERS Quotes API documents `tt` as today's time, not last-trade time.
    # Freshness is verified using Depth API `ltt` when depth is attached.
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

def validate_executable_exit_quote(snapshot: dict, *, symbol: str, side: str,
                                   quantity: int, require_depth: bool = False,
                                   max_age_seconds: float = MAX_QUOTE_AGE_SECONDS,
                                   now=None) -> dict:
    """Validate a fresh quote and, for fills, sweep the available L2 book."""
    reasons = []
    if not isinstance(snapshot, dict):
        return {"valid": False, "reasons": ["EXIT_SNAPSHOT_NOT_OBJECT"]}
    if side not in {"LONG", "SHORT"}:
        reasons.append("EXIT_SIDE_INVALID")
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        reasons.append("EXIT_QUANTITY_INVALID")
    try:
        if snapshot.get("fyers_symbol") != canonical_symbol(symbol):
            reasons.append("EXIT_SYMBOL_MISMATCH")
        if snapshot.get("source") not in {"FYERS", "FYERS_DATA_SOCKET"}:
            reasons.append("EXIT_SOURCE_NOT_FYERS")
        bid = Decimal(str(snapshot.get("bid")))
        ask = Decimal(str(snapshot.get("ask")))
        if not bid.is_finite() or not ask.is_finite() or bid <= 0 or ask <= 0:
            reasons.append("EXIT_BID_ASK_INVALID")
        elif bid > ask:
            reasons.append("EXIT_MARKET_CROSSED")
    except (InvalidOperation, TypeError, ValueError):
        bid = ask = Decimal("0")
        reasons.append("EXIT_BID_ASK_INVALID")

    quote_received = snapshot.get("response_received_at") or snapshot.get("quote_received_at")
    quote_age = quote_age_seconds(quote_received, now=now)
    if quote_age is None:
        reasons.append("EXIT_QUOTE_TIME_INVALID")
    elif quote_age < 0:
        reasons.append("EXIT_QUOTE_FROM_FUTURE")
    elif quote_age > max_age_seconds:
        reasons.append("EXIT_QUOTE_STALE")

    depth_valid = snapshot.get("depth_valid") is True
    depth_source = snapshot.get("depth_source")
    executable_price = None
    filled_quantity = 0
    levels_consumed = 0
    depth_age = None
    top = snapshot.get("bid_top_qty" if side == "LONG" else "ask_top_qty")
    if require_depth and not depth_valid:
        reasons.append("EXIT_VERIFIED_DEPTH_REQUIRED")
    if depth_valid:
        if depth_source not in {"FYERS_DEPTH", "FYERS_DEPTH_SOCKET"}:
            reasons.append("EXIT_DEPTH_SOURCE_INVALID")
        depth_received = snapshot.get("depth_snapshot_received_at") or snapshot.get("snapshot_received_at")
        depth_age = quote_age_seconds(depth_received, now=now)
        if depth_age is None:
            reasons.append("EXIT_DEPTH_TIME_INVALID")
        elif depth_age < 0:
            reasons.append("EXIT_DEPTH_FROM_FUTURE")
        elif depth_age > max_age_seconds:
            reasons.append("EXIT_DEPTH_STALE")
        if require_depth:
            levels = snapshot.get("bid_levels" if side == "LONG" else "ask_levels")
            if not isinstance(levels, list) or not levels:
                reasons.append("EXIT_DEPTH_LEVELS_MISSING")
            else:
                parsed = []
                for level in levels:
                    try:
                        size = int(level.get("size") or 0)
                    except (AttributeError, TypeError, ValueError, OverflowError):
                        reasons.append("EXIT_DEPTH_LEVEL_INVALID")
                        continue
                    if size < 0:
                        reasons.append("EXIT_DEPTH_LEVEL_INVALID")
                        continue
                    if size == 0:
                        continue
                    try:
                        price = Decimal(str(level.get("price")))
                    except (InvalidOperation, TypeError, ValueError):
                        reasons.append("EXIT_DEPTH_LEVEL_INVALID")
                        continue
                    if not price.is_finite() or price <= 0:
                        reasons.append("EXIT_DEPTH_LEVEL_INVALID")
                        continue
                    parsed.append((price, size))
                if not parsed:
                    reasons.append("EXIT_DEPTH_LEVELS_EMPTY_OR_ZERO")
                if parsed:
                    expected_order = sorted(parsed, key=lambda x: x[0], reverse=(side == "LONG"))
                    if parsed != expected_order:
                        reasons.append("EXIT_DEPTH_LEVEL_ORDER_INVALID")
                    best = parsed[0][0]
                    if best != (bid if side == "LONG" else ask):
                        reasons.append("EXIT_DEPTH_BEST_PRICE_MISMATCH")
                    remaining = quantity
                    notional = Decimal("0")
                    for price, size in parsed:
                        if remaining <= 0:
                            break
                        take = min(remaining, size)
                        notional += price * take
                        remaining -= take
                        filled_quantity += take
                        levels_consumed += 1
                    if remaining > 0:
                        reasons.append("EXIT_TOTAL_DEPTH_INSUFFICIENT")
                    else:
                        executable_price = notional / Decimal(quantity)

    return {
        "valid": not reasons, "reasons": list(dict.fromkeys(reasons)),
        "bid": bid, "ask": ask, "quote_age_seconds": quote_age,
        "snapshot_age_seconds": depth_age if depth_valid else quote_age,
        "depth_valid": depth_valid, "top_quantity": top,
        "executable_price": executable_price,
        "filled_quantity": filled_quantity, "levels_consumed": levels_consumed,
    }



def attach_quote_store_depth_snapshot(quote: dict, depth: dict | None) -> dict:
    """Compose detached Quote Snapshot Store L1 and socket L2 observations for exits."""
    if not isinstance(quote, dict):
        raise MarketDataUnavailable("QUOTE_SNAPSHOT_STORE_OBSERVATION_UNAVAILABLE")
    symbol = canonical_symbol(quote.get("symbol") or quote.get("fyers_symbol"))
    if quote.get("source") != "FYERS_DATA_SOCKET" or quote.get("fyers_symbol") != symbol:
        raise MarketDataUnavailable("QUOTE_SNAPSHOT_STORE_PROVENANCE_INVALID")
    received = quote.get("received_at")
    result = {
        "symbol": display_symbol(symbol), "fyers_symbol": symbol,
        "source": "FYERS_DATA_SOCKET",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": quote.get("bid"), "ask": quote.get("ask"), "ltp": quote.get("ltp"),
        "volume": quote.get("volume"),
        "last_trade_timestamp": quote.get("last_trade_timestamp"),
        "timestamp": quote.get("last_trade_timestamp"),
        "response_received_at": received, "quote_received_at": received,
        "received_at": received, "quote_valid": True,
        "depth_valid": False, "depth_source": None,
        "bid_levels": [], "ask_levels": [],
    }
    if isinstance(depth, dict) and depth.get("valid") is True and depth.get("source") == "FYERS_DEPTH_SOCKET":
        bids = [dict(level) for level in depth.get("bids", []) if isinstance(level, dict)]
        asks = [dict(level) for level in depth.get("asks", []) if isinstance(level, dict)]
        result.update({
            "source": "FYERS", "bid": depth.get("bid"), "ask": depth.get("ask"),
            "bid_top_qty": depth.get("bid_size"), "ask_top_qty": depth.get("ask_size"),
            "bid_depth_qty": sum(max(0, int(x.get("size") or 0)) for x in bids),
            "ask_depth_qty": sum(max(0, int(x.get("size") or 0)) for x in asks),
            "bid_levels": bids, "ask_levels": asks,
            "depth_snapshot_received_at": depth.get("received_at"),
            "depth_source": "FYERS_DEPTH_SOCKET", "depth_valid": True,
        })
    return result


def fetch_live_quotes_with_depth(symbols: Iterable[str] | None = None, *, include_depth: bool = True, allow_rest_fallback: bool = True) -> list[dict]:
    """Prefer fresh stream quotes; optionally recover missing symbols through REST.

    Paper entries use a fresh, valid two-sided FYERS quote for that symbol.
    L2 depth is optional and is not part of the paper-entry authorization path.
    """
    requested = list(dict.fromkeys(canonical_symbol(s) for s in (symbols or WATCHLIST.keys())))
    stream_rows = {}
    try:
        # Consumers read the detached quote store; only its background publisher
        # polls the socket's existing read-only quote accessor.
        from services.quote_snapshot_store import read_quotes
        quote_rows = read_quotes(requested)
        for symbol in requested:
            item = quote_rows.get(symbol)
            if not item:
                continue
            check = validate_quote(
                bid=item.get("bid"), ask=item.get("ask"), ltp=item.get("ltp"),
                volume=item.get("volume"), timestamp=item.get("last_trade_timestamp"),
                received_at=item.get("received_at"),
            )
            # Breadth needs a fresh traded price, not a two-sided executable
            # quote. Keep these quality dimensions separate: missing bid/ask
            # must not erase a valid live LTP observation or trigger per-symbol REST
            # depth fallbacks during every strategy scan.
            ltp_value = float(item.get("ltp") or 0)
            if not check["quote_fresh"] or not math.isfinite(ltp_value) or ltp_value <= 0:
                continue
            reasons = list(check["entry_rejection_reasons"])
            stream_rows[symbol] = {
                "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                "bid": item.get("bid"), "ask": item.get("ask"), "ltp": item.get("ltp"),
                "spread_pct": check["spread_pct"], "volume": item.get("volume", 0),
                "open": item.get("open"), "high": item.get("high"), "low": item.get("low"),
                "previous_close": item.get("previous_close"),
                "timestamp": item.get("last_trade_timestamp"),
                "last_trade_timestamp": item.get("last_trade_timestamp"),
                "last_trade_age_seconds": check["last_trade_age_seconds"],
                "quote_age_seconds": check["last_trade_age_seconds"],
                "snapshot_received_at": item.get("received_at"),
                "snapshot_age_seconds": check["snapshot_age_seconds"],
                "quote_fresh": check["quote_fresh"], "quote_valid": check["quote_valid"],
                # Quote Snapshot Store has already enforced a <=15s receive age.
                # Breadth uses the freshness of the received LTP update, while
                # trade-time freshness remains separately visible for entries.
                "breadth_valid": True, "breadth_fresh": True,
                "entry_eligible": bool(check["entry_eligible"]), "depth_valid": False, "depth_fresh": False,
                "depth_source": None, "source": "FYERS_QUOTE_SNAPSHOT_STORE",
                "upstream_source": "FYERS_DATA_SOCKET",
                "quality_reasons": check["quality_reasons"],
                "entry_rejection_reasons": list(dict.fromkeys(reasons)),
                "score": None,
            }
    except Exception:
        # Preserve stream rows already collected. A single symbol/cache
        # exception must not erase clean observations for other symbols;
        # only symbols without a usable stream row enter REST fallback.
        pass

    # Avoid spending REST quota on symbols that already have a fresh,
    # structurally valid stream observation.
    # REST recovery is reserved for symbols without a fresh LTP tick. A
    # missing order book is not a reason to consume REST quota for breadth.
    fallback_symbols = [symbol for symbol in requested if symbol not in stream_rows]
    recovered_rows = {}
    if fallback_symbols and not allow_rest_fallback:
        for symbol in fallback_symbols:
            recovered_rows[symbol] = {
                "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                "bid": None, "ask": None, "ltp": None, "spread_pct": None,
                "volume": 0, "timestamp": None, "last_trade_timestamp": None,
                "quote_age_seconds": None, "last_trade_age_seconds": None,
                "snapshot_received_at": None, "snapshot_age_seconds": None,
                "quote_fresh": False, "quote_valid": False,
                "breadth_valid": False, "breadth_fresh": False,
                "entry_eligible": False, "depth_valid": False, "depth_fresh": False,
                "depth_source": None, "source": "FYERS_SOCKET_QUOTE_UNAVAILABLE",
                "quality_reasons": ["NO_FRESH_WEBSOCKET_QUOTE"],
                "entry_rejection_reasons": ["NO_FRESH_WEBSOCKET_QUOTE"],
                "score": None,
            }
        fallback_symbols = []
    if fallback_symbols:
        try:
            rows = fetch_live_quotes(fallback_symbols)
        except Exception as exc:
            # A failed batched REST fallback must not abort clean socket symbols.
            rows = []
            for symbol in fallback_symbols:
                recovered_rows[symbol] = {
                    "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                    "bid": None, "ask": None, "ltp": None, "spread_pct": None,
                    "volume": 0, "timestamp": None, "last_trade_timestamp": None,
                    "quote_age_seconds": None, "last_trade_age_seconds": None,
                    "snapshot_received_at": None, "snapshot_age_seconds": None,
                    "quote_fresh": False, "quote_valid": False,
                    "breadth_valid": False, "breadth_fresh": False,
                    "entry_eligible": False, "depth_valid": False, "depth_fresh": False,
                    "depth_source": None, "source": "FYERS_REST_FALLBACK_UNAVAILABLE",
                    "quality_reasons": ["FYERS_REST_QUOTE_FALLBACK_FAILED"],
                    "entry_rejection_reasons": ["FYERS_REST_QUOTE_FALLBACK_FAILED"],
                    "depth_error": type(exc).__name__, "score": None,
                }
        for quote in rows:
            symbol = quote["fyers_symbol"]
            if not include_depth:
                recovered_rows[symbol] = {
                    **quote, "depth_valid": False, "depth_fresh": False,
                    "depth_source": None,
                }
                continue
            try:
                depth = fetch_live_depth(symbol)
                recovered_rows[symbol] = attach_market_depth(quote, depth)
            except Exception as exc:
                reasons = list(quote.get("entry_rejection_reasons", []))
                reasons.append("FYERS_DEPTH_VALIDATION_FAILED")
                recovered_rows[symbol] = {
                    **quote, "entry_eligible": False, "depth_valid": False, "depth_source": None,
                    "depth_error": type(exc).__name__,
                    "quality_reasons": list(dict.fromkeys(
                        list(quote.get("quality_reasons", [])) + ["FYERS_DEPTH_VALIDATION_FAILED"]
                    )),
                    "entry_rejection_reasons": list(dict.fromkeys(reasons)),
                }
    for symbol in fallback_symbols:
        recovered_rows.setdefault(symbol, {
            "symbol": display_symbol(symbol), "fyers_symbol": symbol,
            "bid": None, "ask": None, "ltp": None, "spread_pct": None,
            "volume": 0, "timestamp": None, "last_trade_timestamp": None,
            "quote_age_seconds": None, "last_trade_age_seconds": None,
            "snapshot_received_at": None, "snapshot_age_seconds": None,
            "quote_fresh": False, "quote_valid": False,
            "breadth_valid": False, "breadth_fresh": False,
            "entry_eligible": False, "depth_valid": False, "depth_fresh": False,
            "depth_source": None, "source": "FYERS_REST_FALLBACK_UNAVAILABLE",
            "quality_reasons": ["FYERS_REST_QUOTE_MISSING"],
            "entry_rejection_reasons": ["FYERS_REST_QUOTE_MISSING"], "score": None,
        })
    return [stream_rows.get(symbol) or recovered_rows.get(symbol) for symbol in requested]

def quality_report(quotes: list[dict] | None = None, *, expected_symbols: Iterable[str] | None = None) -> dict:
    expected = list(dict.fromkeys(canonical_symbol(s) for s in (expected_symbols or WATCHLIST.keys())))
    rows = quotes or []
    valid = sum(1 for row in rows if row.get("quote_valid"))
    entry_eligible = sum(1 for row in rows if row.get("entry_eligible"))
    # Separate a returned LTP snapshot from full trade-grade quote/depth validation.
    def positive_price(value):
        try:
            number = float(value)
            return math.isfinite(number) and number > 0
        except (TypeError, ValueError, OverflowError):
            return False

    quote_snapshot_rows = sum(1 for row in rows if positive_price(row.get("ltp")))
    quotes_api_two_sided = sum(
        1 for row in rows
        if positive_price(row.get("bid")) and positive_price(row.get("ask"))
        and float(row.get("ask")) >= float(row.get("bid"))
    )
    depth_valid = sum(1 for row in rows if row.get("depth_valid"))
    depth_fresh = sum(1 for row in rows if row.get("depth_fresh"))
    depth_status_counts = {
        status: sum(1 for row in rows if str(row.get("depth_status", "")).upper() == status)
        for status in ("NOT_CHECKED", "UNAVAILABLE", "STALE", "VALID")
    }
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
        "depth_valid": row.get("depth_valid", False),
        "depth_timestamp_status": row.get("depth_timestamp_status"),
        "depth_error": row.get("depth_error"),
    } for row in rows]
    received_symbols = {row.get("fyers_symbol") for row in rows}
    missing = [display_symbol(symbol) for symbol in expected if symbol not in received_symbols]
    # A missing response row is already represented as invalid, but report its symbol explicitly.
    missing.extend(row["symbol"] for row in rows if "SYMBOL_MISSING_FROM_FYERS_RESPONSE" in row.get("quality_reasons", []))
    complete = bool(expected) and len(rows) == len(expected) and valid == len(expected) and entry_eligible == len(expected)
    from services.fyers_connection import is_fyers_authenticated
    connected = is_fyers_authenticated()
    return {
        "status": "OK" if complete else "DEGRADED",
        "source": "FYERS" if connected else "DISCONNECTED",
        "provider": "FYERS",
        "symbols_expected": len(expected), "symbols_received": len(rows),
        "missing_symbols": list(dict.fromkeys(missing)),
        "valid_two_sided_quotes": valid,
        "quote_snapshot_rows_with_ltp": quote_snapshot_rows,
        "quotes_api_two_sided_rows": quotes_api_two_sided,
        "depth_valid_symbols": depth_valid,
        "depth_fresh_symbols": depth_fresh,
        "depth_pending_symbols": depth_status_counts["NOT_CHECKED"],
        "depth_unavailable_symbols": depth_status_counts["UNAVAILABLE"],
        "depth_stale_symbols": depth_status_counts["STALE"],
        "entry_eligible_symbols": entry_eligible,
        "invalid_or_stale_symbols": len(rows) - valid,
        "max_quote_age_seconds": MAX_QUOTE_AGE_SECONDS,
        "max_future_clock_skew_seconds": MAX_FUTURE_CLOCK_SKEW_SECONDS,
        "snapshot_timestamp_basis": "FYERS_QUOTES_TT_IS_TODAYS_TIME_NOT_LTT; DEPTH_API_LTT_REQUIRED_FOR_MARKET_FRESHNESS; LOCAL_RESPONSE_RECEIPT_TIME_IS_DIAGNOSTIC_ONLY",
        "quotes_api_last_trade_timestamp_available": False,
        "depth_api_ltt_required_for_freshness": True,
        "max_last_trade_age_seconds_for_entry": MAX_QUOTE_AGE_SECONDS,
        "max_entry_spread_pct": None,
        "spread_rejection_limit_enabled": False,
        "per_symbol": per_symbol,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "entry_authorized": False,
        "reason": "All requested symbols have fresh, valid two-sided quotes." if complete else
            "Each paper candidate needs its own fresh socket trade timestamp and valid two-sided quote. Missing quotes or depth for unrelated symbols do not block other candidates.",
    }
