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
        raw_values = (bid, ask, ltp, volume)
        if any(isinstance(value, bool) for value in raw_values):
            raise ValueError("boolean quote field")
        bid_value, ask_value, ltp_value = float(bid or 0), float(ask or 0), float(ltp or 0)
        volume_decimal = Decimal(str(volume if volume is not None and volume != "" else 0))
        if not volume_decimal.is_finite() or volume_decimal != volume_decimal.to_integral_value():
            raise ValueError("volume must be a finite integer")
        volume_value = int(volume_decimal)
    except (InvalidOperation, TypeError, ValueError, OverflowError):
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

    quote_received = (snapshot.get("response_received_at") or snapshot.get("quote_received_at")
                      or snapshot.get("snapshot_received_at") or snapshot.get("received_at"))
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
                        raw_size = level.get("size")
                        if raw_size is None:
                            raw_size = level.get("volume")
                        if isinstance(raw_size, bool):
                            raise ValueError("boolean depth size")
                        size_decimal = Decimal(str(raw_size if raw_size is not None else 0))
                        if (not size_decimal.is_finite() or size_decimal < 0
                                or size_decimal != size_decimal.to_integral_value()):
                            raise ValueError("depth size must be a non-negative whole number")
                        size = int(size_decimal)
                    except (AttributeError, InvalidOperation, TypeError, ValueError, OverflowError):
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



def validate_l1_executable_exit_quote(snapshot: dict, *, symbol: str, side: str,
                                      quantity: int,
                                      max_age_seconds: float = MAX_QUOTE_AGE_SECONDS,
                                      now=None) -> dict:
    """Validate the original fresh L1 quote without allowing attached L2 to veto it."""
    if not isinstance(snapshot, dict):
        return {"valid": False, "reasons": ["EXIT_SNAPSHOT_NOT_OBJECT"]}
    # The composed exit snapshot may expose L2 prices as bid/ask. Always
    # restore the original socket L1 prices before validating the L1 fallback.
    l1_bid = snapshot.get("l1_bid", snapshot.get("bid"))
    l1_ask = snapshot.get("l1_ask", snapshot.get("ask"))
    l1_snapshot = dict(snapshot)
    # Quote Snapshot Store observations expose their authoritative receive time
    # as received_at. The generic exit validator accepts the older REST aliases,
    # so normalize the detached-store timestamp before validating L1; otherwise
    # genuine socket-store observations are rejected as missing their quote time.
    quote_received_at = (snapshot.get("response_received_at")
                         or snapshot.get("quote_received_at")
                         or snapshot.get("received_at"))
    l1_snapshot.update({
        "response_received_at": quote_received_at,
        "quote_received_at": quote_received_at,
        "bid": l1_bid, "ask": l1_ask, "source": "FYERS_DATA_SOCKET",
        "depth_valid": False,
        "depth_source": None,
        "depth_snapshot_received_at": None,
        "bid_levels": [],
        "ask_levels": [],
        "bid_top_qty": None,
        "ask_top_qty": None,
    })
    return validate_executable_exit_quote(
        l1_snapshot, symbol=symbol, side=side, quantity=quantity,
        require_depth=False, max_age_seconds=max_age_seconds, now=now,
    )



def validate_rest_entry_depth(snapshot: dict, *, symbol: str, side: str,
                              quantity: int, max_age_seconds: float = MAX_QUOTE_AGE_SECONDS,
                              now=None) -> dict:
    """Validate the detached REST L2 snapshot used only by the manual paper-entry path."""
    reasons = []
    if not isinstance(snapshot, dict):
        return {"valid": False, "reasons": ["ENTRY_REST_DEPTH_SNAPSHOT_INVALID"]}
    if side not in {"LONG", "SHORT"} or not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        return {"valid": False, "reasons": ["ENTRY_DEPTH_INPUT_INVALID"]}
    if snapshot.get("source") != "FYERS" or snapshot.get("depth_source") != "FYERS_DEPTH" or snapshot.get("depth_valid") is not True:
        reasons.append("ENTRY_REST_DEPTH_PROVENANCE_INVALID")
    try:
        if snapshot.get("fyers_symbol") != canonical_symbol(symbol):
            reasons.append("ENTRY_DEPTH_SYMBOL_MISMATCH")
        bid = Decimal(str(snapshot.get("bid")))
        ask = Decimal(str(snapshot.get("ask")))
        if not bid.is_finite() or not ask.is_finite() or bid <= 0 or ask <= 0 or bid > ask:
            reasons.append("ENTRY_DEPTH_BID_ASK_INVALID")
    except (InvalidOperation, TypeError, ValueError):
        bid = ask = Decimal("0")
        reasons.append("ENTRY_DEPTH_BID_ASK_INVALID")
    quote_received = snapshot.get("response_received_at") or snapshot.get("quote_received_at")
    quote_age = quote_age_seconds(quote_received, now=now)
    if quote_age is None or quote_age < 0 or quote_age > max_age_seconds:
        reasons.append("ENTRY_REST_QUOTE_STALE_OR_INVALID")
    depth_received = snapshot.get("depth_snapshot_received_at") or snapshot.get("snapshot_received_at")
    depth_age = quote_age_seconds(depth_received, now=now)
    if depth_age is None or depth_age < 0 or depth_age > max_age_seconds:
        reasons.append("ENTRY_REST_DEPTH_STALE_OR_INVALID")
    levels = snapshot.get("ask_levels" if side == "LONG" else "bid_levels")
    expected_price = ask if side == "LONG" else bid
    parsed = []
    if not isinstance(levels, list) or not levels:
        reasons.append("ENTRY_REST_DEPTH_LEVELS_MISSING")
    else:
        for level in levels:
            if not isinstance(level, dict):
                reasons.append("ENTRY_REST_DEPTH_LEVEL_INVALID")
                continue
            raw_size = level.get("size")
            if raw_size is None:
                raw_size = level.get("volume")
            try:
                if isinstance(raw_size, bool):
                    raise ValueError("boolean depth quantity")
                size_decimal = Decimal(str(raw_size if raw_size is not None else 0))
                price = Decimal(str(level.get("price")))
                if (not size_decimal.is_finite() or size_decimal < 0
                        or size_decimal != size_decimal.to_integral_value()
                        or not price.is_finite() or price <= 0):
                    raise ValueError("invalid depth level")
                parsed.append((price, int(size_decimal)))
            except (InvalidOperation, TypeError, ValueError, OverflowError):
                reasons.append("ENTRY_REST_DEPTH_LEVEL_INVALID")
    if parsed:
        expected_order = sorted(parsed, key=lambda item: item[0], reverse=(side == "SHORT"))
        if parsed != expected_order:
            reasons.append("ENTRY_REST_DEPTH_ORDER_INVALID")
        if parsed[0][0] != expected_price:
            reasons.append("ENTRY_REST_DEPTH_EXECUTABLE_PRICE_MISMATCH")
        if parsed[0][1] < quantity:
            reasons.append("ENTRY_REST_DEPTH_TOP_SIZE_INSUFFICIENT")
    else:
        reasons.append("ENTRY_REST_DEPTH_LEVELS_EMPTY")
    return {
        "valid": not reasons,
        "reasons": list(dict.fromkeys(reasons)),
        "quote_age_seconds": quote_age,
        "depth_age_seconds": depth_age,
        "top_price": str(parsed[0][0]) if parsed else None,
        "top_size": parsed[0][1] if parsed else 0,
        "required_quantity": quantity,
    }


def validate_entry_top_of_book_depth(quote: dict, depth: dict | None, *, side: str,
                                     quantity: int, max_age_seconds: float = 15) -> dict:
    """Require fresh socket L2 at the L1 executable price with enough top-level size."""
    reasons = []
    if side not in {"LONG", "SHORT"} or not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        return {"valid": False, "reasons": ["ENTRY_DEPTH_INPUT_INVALID"]}
    if not isinstance(quote, dict) or quote.get("source") not in {"FYERS_QUOTE_SNAPSHOT_STORE", "FYERS_DATA_SOCKET"}:
        return {"valid": False, "reasons": ["ENTRY_QUOTE_SNAPSHOT_PROVENANCE_INVALID"]}
    if not isinstance(depth, dict) or depth.get("valid") is not True or depth.get("source") != "FYERS_DEPTH_SOCKET":
        return {"valid": False, "reasons": ["ENTRY_SOCKET_DEPTH_UNAVAILABLE"]}
    quote_generation = quote.get("feed_generation")
    depth_generation = depth.get("feed_generation")
    if (not isinstance(quote_generation, int) or isinstance(quote_generation, bool)
            or quote_generation <= 0
            or not isinstance(depth_generation, int) or isinstance(depth_generation, bool)
            or depth_generation <= 0):
        reasons.append("ENTRY_FEED_GENERATION_INVALID")
    elif quote_generation != depth_generation:
        reasons.append("ENTRY_FEED_GENERATION_MISMATCH")
    age = quote_age_seconds(depth.get("received_at"))
    if age is None or age < 0 or age > max_age_seconds:
        reasons.append("ENTRY_SOCKET_DEPTH_STALE")
    try:
        bid, ask = Decimal(str(quote.get("bid"))), Decimal(str(quote.get("ask")))
        depth_bid, depth_ask = Decimal(str(depth.get("bid"))), Decimal(str(depth.get("ask")))
        if not all(v.is_finite() and v > 0 for v in (bid, ask, depth_bid, depth_ask)) or bid > ask:
            reasons.append("ENTRY_DEPTH_PRICES_INVALID")
        elif bid != depth_bid or ask != depth_ask:
            reasons.append("ENTRY_DEPTH_BEST_PRICE_MISMATCH")
        levels = depth.get("asks" if side == "LONG" else "bids")
        if not isinstance(levels, list) or not levels:
            reasons.append("ENTRY_DEPTH_LEVELS_MISSING")
            top_price, top_size = None, 0
        else:
            if not isinstance(levels[0], dict):
                raise ValueError("top depth level must be an object")
            top_price = Decimal(str(levels[0].get("price")))
            raw_top_size = levels[0].get("size")
            if isinstance(raw_top_size, bool):
                raise ValueError("top depth size must not be boolean")
            top_size_decimal = Decimal(str(raw_top_size))
            if (not top_size_decimal.is_finite()
                    or top_size_decimal < 0
                    or top_size_decimal != top_size_decimal.to_integral_value()):
                raise ValueError("top depth size must be a finite non-negative integer")
            top_size = int(top_size_decimal)
            expected = ask if side == "LONG" else bid
            if not top_price.is_finite() or top_price != expected:
                reasons.append("ENTRY_DEPTH_EXECUTABLE_PRICE_MISMATCH")
            if top_size < quantity:
                reasons.append("ENTRY_TOP_OF_BOOK_SIZE_INSUFFICIENT")
    except (InvalidOperation, TypeError, ValueError, AttributeError, OverflowError):
        top_price, top_size = None, 0
        reasons.append("ENTRY_DEPTH_LEVEL_INVALID")
    return {"valid": not reasons, "reasons": list(dict.fromkeys(reasons)),
            "depth_age_seconds": age, "top_price": str(top_price) if top_price is not None else None,
            "top_size": top_size, "required_quantity": quantity}


def fetch_live_quotes(symbols: Iterable[str] | None = None) -> list[dict]:
    requested = list(dict.fromkeys(canonical_symbol(s) for s in (symbols or WATCHLIST.keys())))
    if not requested:
        return []
    if len(requested) > 50:
        raise ValueError("A maximum of 50 symbols can be requested by the FYERS Standard Quotes API.")
    request_started_at = datetime.now(timezone.utc).timestamp()
    request_started_monotonic = time.monotonic()
    request_event_id = None
    try:
        from services.fyers_rest_telemetry import record_request, record_outcome
        request_event_id = record_request("quotes")
        response = run_fyers_rest_call("quotes", {"symbols": ",".join(requested)})
    except Exception as exc:
        try:
            from services.fyers_rest_telemetry import record_outcome
            record_outcome(request_event_id, "RATE_LIMITED" if any(x in str(exc).lower() for x in ("429", "-360", "rate limit", "too many")) else "ERROR")
        except Exception:
            pass
        record_fyers_rate_limit({"message": str(exc)})
        # Surface only the exception class; SDK exception text can contain request details.
        raise MarketDataUnavailable(
            f"FYERS quote request failed ({type(exc).__name__}). Check token validity and Market Data permission."
        ) from exc
    if not isinstance(response, dict):
        from services.fyers_rest_telemetry import record_outcome
        record_outcome(request_event_id, "ERROR")
        raise MarketDataUnavailable("FYERS quote response was not a JSON object.")
    if response.get("s") != "ok":
        from services.fyers_rest_telemetry import record_outcome
        code = response.get("code")
        record_outcome(request_event_id, "RATE_LIMITED" if code in (-360, -429, 429) else "FAILED")
        record_fyers_rate_limit(response)
        # Provider diagnostics are useful here, but never include request headers or tokens.
        code = response.get("code")
        message = response.get("message") or response.get("msg") or response.get("error") or "No provider message"
        safe_message = " ".join(str(message).split())[:200]
        raise MarketDataUnavailable(
            f"FYERS Quotes API rejected the request: status={response.get('s')!r}, "
            f"code={code!r}, message={safe_message}"
        )
    data = response.get("d")
    if not isinstance(data, list):
        from services.fyers_rest_telemetry import record_outcome
        record_outcome(request_event_id, "ERROR")
        raise MarketDataUnavailable(
            f"FYERS Quotes API returned an invalid data collection (d_type={type(data).__name__})."
        )
    from services.fyers_rest_telemetry import record_outcome
    record_outcome(request_event_id, "SUCCESS")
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
        # Quotes API `tt` is not a last-traded timestamp.
        check = validate_quote(bid=values.get("bid"), ask=values.get("ask"),
            ltp=values.get("lp"), volume=values.get("volume"), timestamp=None,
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
            "timestamp": None, "provider_time": values.get("tt"),
            "quote_age_seconds": None, "snapshot_received_at": check["snapshot_received_at"],
            "snapshot_age_seconds": check["snapshot_age_seconds"],
            "request_started_at": request_started_at,
            "response_received_at": received_at,
            "request_latency_seconds": round(request_latency_seconds, 6),
            "last_trade_timestamp": None, "last_trade_age_seconds": None,
            "quote_timestamp_semantics": "FYERS_TT_IS_TODAYS_TIME_NOT_LAST_TRADE_TIME",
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

def _fetch_live_depth_uncached(symbol: str) -> dict:
    """Fetch genuine FYERS five-level market depth for exactly one NSE symbol.

    Every dispatched request gets exactly one terminal telemetry outcome.
    Validation failures are recorded as failed responses; no synthetic fallback
    or quote substitution is permitted.
    """
    requested = canonical_symbol(symbol)
    started = time.monotonic()
    from services.fyers_rest_telemetry import record_request, record_outcome
    request_id = record_request("depth")
    try:
        response = run_fyers_rest_call("depth", data={"symbol": requested, "ohlcv_flag": "1"})
        received_at = datetime.now(timezone.utc).timestamp()
        if not isinstance(response, dict):
            raise MarketDataUnavailable("FYERS depth response was not a JSON object.")
        if response.get("s") != "ok":
            record_fyers_rate_limit(response)
            code = response.get("code")
            message = response.get("message") or response.get("msg") or "No provider message"
            raise MarketDataUnavailable(
                f"FYERS depth API rejected {requested}: status={response.get('s')!r}, "
                f"code={code!r}, message={str(message)[:240]}"
            )
        payload = response.get("d")
        if not isinstance(payload, dict):
            raise MarketDataUnavailable(
                f"FYERS depth response for {requested} has no symbol map "
                f"(d_type={type(payload).__name__}, code={response.get('code')!r})."
            )
        book = payload.get(requested)
        if not isinstance(book, dict):
            returned_symbols = list(payload.keys())[:10]
            raise MarketDataUnavailable(
                f"FYERS depth response omitted {requested}; returned_symbols={returned_symbols!r}."
            )
        bids, asks = book.get("bids"), book.get("ask")
        if not isinstance(bids, list) or not isinstance(asks, list) or not bids or not asks:
            raise MarketDataUnavailable("FYERS returned an incomplete five-level order book.")

        def levels(raw, name):
            parsed = []
            for level in raw:
                if not isinstance(level, dict):
                    raise MarketDataUnavailable("FYERS depth contains a malformed " + name + " level.")
                try:
                    price = Decimal(str(level.get("price")))
                    qty = level.get("volume")
                    if isinstance(qty, bool):
                        raise ValueError()
                    qty_decimal = Decimal(str(qty))
                    if (not price.is_finite() or price < 0 or not qty_decimal.is_finite()
                            or qty_decimal < 0 or qty_decimal != qty_decimal.to_integral_value()):
                        raise ValueError()
                    quantity = int(qty_decimal)
                except (InvalidOperation, TypeError, ValueError, OverflowError):
                    raise MarketDataUnavailable("FYERS depth contains invalid " + name + " price or quantity.")
                if price <= 0 or quantity <= 0:
                    continue
                parsed.append({"price": price, "volume": quantity})
            if not parsed:
                raise MarketDataUnavailable("FYERS depth has no positive-price, positive-quantity " + name + " levels.")
            return parsed

        bid_levels = levels(bids, "bid")
        ask_levels = levels(asks, "ask")
        bid_levels.sort(key=lambda x: x["price"], reverse=True)
        ask_levels.sort(key=lambda x: x["price"])
        best_bid = max(x["price"] for x in bid_levels)
        best_ask = min(x["price"] for x in ask_levels)
        bid_qty = sum(x["volume"] for x in bid_levels)
        ask_qty = sum(x["volume"] for x in ask_levels)
        if best_bid >= best_ask or bid_qty <= 0 or ask_qty <= 0:
            raise MarketDataUnavailable("FYERS depth is crossed or has no executable displayed quantity.")
        last_trade = book.get("ltt")
        last_trade_age = quote_age_seconds(last_trade, now=received_at)
        last_trade_fresh = last_trade_age is not None and 0 <= last_trade_age <= MAX_QUOTE_AGE_SECONDS
        timestamp_status = ("FRESH" if last_trade_fresh else
                            "MISSING" if last_trade_age is None else
                            "FUTURE" if last_trade_age < 0 else "STALE")
        result = {
            "symbol": display_symbol(requested), "fyers_symbol": requested,
            "bid": format(best_bid, ".2f"), "ask": format(best_ask, ".2f"),
            "bid_depth_qty": bid_qty, "ask_depth_qty": ask_qty,
            "bid_top_qty": next(x["volume"] for x in bid_levels if x["price"] == best_bid),
            "ask_top_qty": next(x["volume"] for x in ask_levels if x["price"] == best_ask),
            "bid_levels": [{"price": format(x["price"], ".2f"), "volume": x["volume"]} for x in bid_levels],
            "ask_levels": [{"price": format(x["price"], ".2f"), "volume": x["volume"]} for x in ask_levels],
            "last_trade_timestamp": last_trade, "last_trade_age_seconds": last_trade_age,
            "last_trade_fresh": last_trade_fresh, "depth_timestamp_status": timestamp_status,
            "ltp": book.get("ltp"),
            "volume": book.get("vol_traded_today", book.get("volume", book.get("v"))),
            "snapshot_received_at": received_at,
            "request_latency_seconds": round(max(0.0, time.monotonic() - started), 6),
            "source": "FYERS_DEPTH", "depth_valid": True, "depth_fresh": last_trade_fresh,
        }
        record_outcome(request_id, "SUCCESS")
        return result
    except Exception as exc:
        message = str(exc).lower()
        outcome = "RATE_LIMITED" if any(token in message for token in ("429", "-360", "rate limit", "too many")) else "ERROR"
        record_outcome(request_id, outcome)
        if not isinstance(exc, MarketDataUnavailable):
            record_fyers_rate_limit({"message": str(exc)})
            raise MarketDataUnavailable("FYERS market-depth request failed.") from exc
        raise


def fetch_live_depth(symbol: str, *, force_refresh: bool = False) -> dict:
    """Reuse short-lived provider snapshots unless an exit requires a fresh book.

    Successful books are reused for 35 seconds. Their original timestamps remain
    authoritative, so they become display-only/stale when the 15-second entry
    freshness window expires. FYERS -360 errors are cached
    for 60 seconds. Original receipt timestamps are retained, so cache hits
    never make old market data appear fresh.
    """
    requested = canonical_symbol(symbol)
    now = time.monotonic()
    with _DEPTH_CACHE_LOCK:
        cached = None if force_refresh else _DEPTH_CACHE.get(requested)
        if cached is not None:
            cached_at, value, error = cached
            ttl = (_DEPTH_RATE_LIMIT_COOLDOWN_SECONDS if error and ("code=-360" in error or "code=-429" in error or "429" in error.lower())
                   else _DEPTH_ERROR_CACHE_TTL_SECONDS if error
                   else _DEPTH_CACHE_TTL_SECONDS)
            if now - cached_at < ttl:
                if error:
                    raise MarketDataUnavailable(error)
                return dict(value)
            _DEPTH_CACHE.pop(requested, None)
    try:
        result = _fetch_live_depth_uncached(requested)
    except (MarketDataUnavailable, ValueError) as exc:
        message = str(exc)
        with _DEPTH_CACHE_LOCK:
            _DEPTH_CACHE[requested] = (time.monotonic(), None, message)
        raise
    with _DEPTH_CACHE_LOCK:
        _DEPTH_CACHE[requested] = (time.monotonic(), dict(result), None)
    return result


def attach_market_depth(quote: dict, depth: dict) -> dict:
    """Enrich a quote from the matching FYERS L2 book.

    Depth is authoritative for best bid/ask and its ltt is authoritative for
    last-trade freshness. Quotes and depth are separate requests, so a price
    change between them is diagnostic rather than grounds to discard depth.
    """
    if not isinstance(quote, dict) or not isinstance(depth, dict):
        raise ValueError("Quote and FYERS depth must be dictionaries")
    if not (depth.get("depth_valid") and quote.get("fyers_symbol") == depth.get("fyers_symbol")):
        raise MarketDataUnavailable("FYERS depth does not match the requested quote symbol.")
    try:
        depth_bid, depth_ask = Decimal(str(depth.get("bid"))), Decimal(str(depth.get("ask")))
        if not depth_bid.is_finite() or not depth_ask.is_finite() or depth_bid <= 0 or depth_ask <= depth_bid:
            raise InvalidOperation()
    except (InvalidOperation, TypeError, ValueError):
        raise MarketDataUnavailable("FYERS depth best bid/ask are invalid or crossed.")

    def positive_number(value):
        try:
            number = Decimal(str(value))
            return number if number.is_finite() and number > 0 else None
        except (InvalidOperation, TypeError, ValueError):
            return None

    quote_bid, quote_ask = positive_number(quote.get("bid")), positive_number(quote.get("ask"))
    price_changed = ((quote_bid is not None and quote_bid != depth_bid)
                     or (quote_ask is not None and quote_ask != depth_ask))
    ltp = positive_number(quote.get("ltp")) or positive_number(depth.get("ltp"))
    def whole_positive_volume(value):
        if isinstance(value, bool) or value is None:
            return None
        try:
            parsed = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            return None
        if (not parsed.is_finite() or parsed <= 0
                or parsed != parsed.to_integral_value()):
            return None
        return int(parsed)

    volume = whole_positive_volume(quote.get("volume"))
    if volume is None:
        volume = whole_positive_volume(depth.get("volume")) or 0

    now = datetime.now(timezone.utc)
    check = validate_quote(
        bid=depth_bid, ask=depth_ask, ltp=ltp, volume=volume,
        timestamp=depth.get("last_trade_timestamp"),
        received_at=depth.get("snapshot_received_at"), now=now,
    )
    quote_received = quote.get("response_received_at", quote.get("snapshot_received_at"))
    quote_age = quote_age_seconds(quote_received, now=now)
    response_fresh = quote_age is not None and 0 <= quote_age <= MAX_QUOTE_AGE_SECONDS
    rejection_reasons = list(check["entry_rejection_reasons"])
    if not response_fresh:
        rejection_reasons.append("STALE_OR_INVALID_QUOTES_RESPONSE")
    quote_valid = bool(check["quote_valid"] and response_fresh)
    return {
        **quote,
        # The composite snapshot is FYERS-sourced only after matching, valid
        # FYERS depth has been attached. Preserve the quote-feed provenance
        # separately so the final paper broker gate can verify both sources.
        "source": "FYERS",
        "quote_source": quote.get("source") or "FYERS",
        "response_received_at": quote_received,
        "bid": float(depth_bid), "ask": float(depth_ask),
        "ltp": float(ltp) if ltp is not None else None, "volume": volume,
        "timestamp": depth.get("last_trade_timestamp"),
        "last_trade_timestamp": depth.get("last_trade_timestamp"),
        "last_trade_age_seconds": check["last_trade_age_seconds"],
        "quote_age_seconds": check["last_trade_age_seconds"],
        "quote_fresh": check["quote_fresh"], "quote_valid": quote_valid,
        "spread_pct": check["spread_pct"],
        "snapshot_received_at": depth.get("snapshot_received_at"),
        "snapshot_age_seconds": check["snapshot_age_seconds"],
        "bid_depth_qty": depth.get("bid_depth_qty"),
        "ask_depth_qty": depth.get("ask_depth_qty"),
        "bid_top_qty": depth.get("bid_top_qty"),
        "ask_top_qty": depth.get("ask_top_qty"),
        "bid_levels": depth.get("bid_levels", []), "ask_levels": depth.get("ask_levels", []),
        "depth_snapshot_received_at": depth.get("snapshot_received_at"),
        "depth_request_latency_seconds": depth.get("request_latency_seconds"),
        "depth_source": "FYERS_DEPTH", "depth_valid": True,
        "depth_fresh": bool(depth.get("last_trade_fresh")),
        "depth_timestamp_status": depth.get("depth_timestamp_status", "UNKNOWN"),
        "quote_depth_price_changed": price_changed,
        "diagnostic_reasons": (["QUOTE_DEPTH_PRICE_CHANGED_BETWEEN_REQUESTS"] if price_changed else []),
        "entry_eligible": bool(quote_valid and check["entry_eligible"]),
        "quality_reasons": list(check["quality_reasons"]),
        "entry_rejection_reasons": list(dict.fromkeys(rejection_reasons)),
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
        "l1_bid": quote.get("bid"), "l1_ask": quote.get("ask"),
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
    This function does not attach L2 to existing stream rows; the final
    strategy-managed broker gate independently verifies fresh socket L2 size.
    """
    requested = list(dict.fromkeys(canonical_symbol(s) for s in (symbols or WATCHLIST.keys())))
    stream_rows = {}
    try:
        # Consumers read the detached quote store; only its background publisher
        # polls the socket's existing read-only quote accessor.
        from services.quote_snapshot_store import read_quotes
        quote_rows = read_quotes(requested)
    except Exception:
        # A store/import failure leaves every requested symbol eligible for the
        # existing optional REST fallback; it does not abort fallback processing.
        quote_rows = {}

    for symbol in requested:
        item = quote_rows.get(symbol)
        if not item:
            continue
        try:
            check = validate_quote(
                bid=item.get("bid"), ask=item.get("ask"), ltp=item.get("ltp"),
                volume=item.get("volume"), timestamp=item.get("last_trade_timestamp"),
                received_at=item.get("received_at"),
            )
            ltp_value = float(item.get("ltp") or 0)
            if not math.isfinite(ltp_value) or ltp_value <= 0:
                continue

            is_index = symbol.endswith("-INDEX")
            if is_index:
                # Index feeds have no executable quote or last-trade contract.
                # Their exchange observation and receive timestamps govern
                # context/breadth only; index rows can never authorize entries.
                observation_age = quote_age_seconds(
                    item.get("observation_timestamp") or item.get("exchange_feed_time")
                )
                snapshot_age = quote_age_seconds(item.get("received_at"))
                index_fresh = (
                    observation_age is not None and 0 <= observation_age <= MAX_QUOTE_AGE_SECONDS
                    and snapshot_age is not None and 0 <= snapshot_age <= MAX_QUOTE_AGE_SECONDS
                )
                if not index_fresh:
                    continue
                stream_rows[symbol] = {
                    "symbol": display_symbol(symbol), "fyers_symbol": symbol,
                    "bid": None, "ask": None, "ltp": item.get("ltp"),
                    "spread_pct": None, "volume": 0,
                    "timestamp": item.get("observation_timestamp") or item.get("exchange_feed_time"),
                    "last_trade_timestamp": None,
                    "last_trade_age_seconds": observation_age,
                    "quote_age_seconds": observation_age,
                    "snapshot_received_at": item.get("received_at"),
                    "snapshot_age_seconds": snapshot_age,
                    "quote_fresh": True, "quote_valid": False,
                    "breadth_valid": True, "breadth_fresh": True,
                    "entry_eligible": False, "depth_valid": False, "depth_fresh": False,
                    "depth_source": None, "source": "FYERS_QUOTE_SNAPSHOT_STORE",
                    "upstream_source": "FYERS_DATA_SOCKET",
                    "quality_reasons": ["INDEX_LTP_ONLY_NO_EXECUTABLE_BOOK"],
                    "entry_rejection_reasons": ["INDEX_NOT_EXECUTABLE"], "score": None,
                }
                continue

            # Breadth is based on a positive LTP in a recently received
            # snapshot. Last-trade freshness and two-sided quote validity remain
            # independent, stricter requirements for paper-entry eligibility.
            snapshot_age = check["snapshot_age_seconds"]
            breadth_fresh = (
                snapshot_age is not None
                and 0 <= snapshot_age <= MAX_QUOTE_AGE_SECONDS
            )
            if not breadth_fresh:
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
                "snapshot_age_seconds": snapshot_age,
                "quote_fresh": check["quote_fresh"], "quote_valid": check["quote_valid"],
                "breadth_valid": True, "breadth_fresh": True,
                "entry_eligible": bool(check["entry_eligible"]),
                "depth_valid": False, "depth_fresh": False,
                "depth_source": None, "source": "FYERS_QUOTE_SNAPSHOT_STORE",
                "upstream_source": "FYERS_DATA_SOCKET",
                "quality_reasons": check["quality_reasons"],
                "entry_rejection_reasons": list(dict.fromkeys(reasons)),
                "score": None,
            }
        except Exception:
            # Bad data or conversion failure is isolated to this symbol. The
            # symbol remains eligible for the unchanged optional REST fallback,
            # and later symbols are still evaluated.
            continue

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
