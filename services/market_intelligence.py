"""FYERS-only market-regime snapshot for the NSE cash-equity dashboard."""
from __future__ import annotations

import threading
import time
from datetime import datetime, time as dt_time, timedelta, timezone
from zoneinfo import ZoneInfo

from services.exchange_calendar import load_nse_holidays
from services.fyers_history import fetch_history
from services.market_context import market_regime
from services.market_data import WATCHLIST, MarketDataUnavailable, fetch_live_quotes
from services.market_session import IST, market_session_status
from core.time_utils import epoch_datetime

_CACHE_LOCK = threading.RLock()
_CACHE = {"at": 0.0, "value": None}
_CACHE_TTL_SECONDS = 60


def _completed_intraday(candles, minutes: int, now: datetime):
    result = []
    for candle in candles:
        end = epoch_datetime(candle["timestamp"]) + timedelta(minutes=minutes)
        if end <= now:
            result.append(candle)
    return result


def _completed_daily(candles, local_date, include_today: bool):
    result = []
    for candle in candles:
        candle_date = epoch_datetime(candle["timestamp"]).astimezone(IST).date()
        if candle_date < local_date or (include_today and candle_date == local_date):
            result.append(candle)
    return result


def _unknown(reason: str, session: dict, *, detail: str | None = None):
    return {
        "market_session": session,
        "regime": {
            "regime": "UNKNOWN",
            "entries_allowed": False,
            "reason": reason,
            "detail": detail,
            "is_current": False,
            "as_of": None,
        },
        "source": "FYERS_HISTORICAL",
        "data_access": "READ_ONLY",
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def market_intelligence_snapshot(moment: datetime | None = None, *, use_cache: bool = True) -> dict:
    now = moment or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("moment must be timezone-aware")
    now = now.astimezone(timezone.utc)
    local = now.astimezone(IST)
    session = market_session_status(local)

    if use_cache and moment is None:
        with _CACHE_LOCK:
            cached = _CACHE["value"]
            if cached is not None and time.monotonic() - _CACHE["at"] < _CACHE_TTL_SECONDS:
                # Cached indicators may be reused briefly, but session state is
                # time-sensitive and must always reflect this request's clock.
                refreshed={**cached,"market_session":session}
                regime={**cached.get("regime",{})}
                if not session.get("market_open") or not session.get("calendar_verified"):
                    regime["entries_allowed"]=False
                    regime["is_current"]=False
                refreshed["regime"]=regime
                refreshed["entry_authorized"]=False
                return refreshed

    if session["status"] == "CALENDAR_UNVERIFIED":
        result = _unknown("NSE_HOLIDAY_CALENDAR_UNVERIFIED", session)
    else:
        try:
            index5 = _completed_intraday(fetch_history("NSE:NIFTY50-INDEX", "5", 20), 5, now)
            index15 = _completed_intraday(fetch_history("NSE:NIFTY50-INDEX", "15", 30), 15, now)
            if len(index5) < 60 or len(index15) < 60:
                raise ValueError("At least 60 completed NIFTY 5-minute and 15-minute candles are required.")

            # During regular trading, require a recent completed index candle and
            # a fresh live India VIX quote. Outside the session, use the last
            # broker-provided daily India VIX close and label the regime historical.
            is_current = bool(session["market_open"])
            if is_current:
                age5 = (now - (epoch_datetime(index5[-1]["timestamp"]) + timedelta(minutes=5))).total_seconds()
                age15 = (now - (epoch_datetime(index15[-1]["timestamp"]) + timedelta(minutes=15))).total_seconds()
                if age5 < 0 or age5 > 90 or age15 < 0 or age15 > 180:
                    raise ValueError("NIFTY completed candle feed is stale during the regular session.")
                vix_rows = fetch_live_quotes(["NSE:INDIAVIX-INDEX"])
                vix_value = vix_rows[0].get("ltp") if vix_rows else None
                if not vix_rows or not vix_rows[0].get("quote_fresh") or not vix_value:
                    raise ValueError("Live FYERS India VIX quote is unavailable or stale.")
                vix_source = "FYERS_LIVE_QUOTE"
            else:
                vix_daily = _completed_daily(fetch_history("NSE:INDIAVIX-INDEX", "D", 15), local.date(), True)
                if not vix_daily:
                    raise ValueError("No completed FYERS India VIX daily candle is available.")
                vix_value = vix_daily[-1]["close"]
                vix_source = "FYERS_LAST_COMPLETED_DAILY_CLOSE"

            include_today = not session["market_open"] and local.time().replace(tzinfo=None) >= dt_time(15, 30)
            breadth_up = breadth_down = 0
            breadth_dates = []
            symbols_with_data = 0
            for symbol in WATCHLIST.values():
                try:
                    daily = _completed_daily(fetch_history(symbol, "D", 45), local.date(), include_today)
                    if len(daily) < 2:
                        continue
                    previous, latest = daily[-2], daily[-1]
                    prev_close, last_close = float(previous["close"]), float(latest["close"])
                    if prev_close <= 0 or last_close <= 0:
                        continue
                    symbols_with_data += 1
                    breadth_dates.append(epoch_datetime(latest["timestamp"]).astimezone(IST).date().isoformat())
                    if last_close > prev_close:
                        breadth_up += 1
                    elif last_close < prev_close:
                        breadth_down += 1
                except (MarketDataUnavailable, ValueError, KeyError, TypeError):
                    continue

            if symbols_with_data < 20:
                raise ValueError(f"Insufficient breadth coverage: {symbols_with_data}/25 symbols; at least 20 are required.")

            regime = market_regime(index5, index15, vix_value, breadth_up, breadth_down)
            as_of_epoch = int(index5[-1]["timestamp"]) + 5 * 60
            as_of = epoch_datetime(as_of_epoch).astimezone(IST).isoformat()
            regime.update({
                "is_current": is_current,
                "as_of": as_of,
                "data_basis": "LIVE_COMPLETED_CANDLES" if is_current else "LAST_COMPLETED_SESSION_CANDLES",
                "vix_source": vix_source,
                "breadth": {
                    "advancers": breadth_up,
                    "decliners": breadth_down,
                    "unchanged_or_missing": 25 - breadth_up - breadth_down,
                    "symbols_with_data": symbols_with_data,
                    "session_dates": sorted(set(breadth_dates)),
                },
            })
            # A historical last-session regime is informative, never permission
            # to enter outside a verified, open NSE session.
            if not is_current or not session["calendar_verified"]:
                regime["entries_allowed"] = False
            result = {
                "market_session": session,
                "regime": regime,
                "source": "FYERS_HISTORICAL_AND_QUOTES",
                "data_access": "READ_ONLY",
                "entry_authorized": False,
                "live_orders_enabled": False,
            }
        except (MarketDataUnavailable, ValueError, KeyError, TypeError, OverflowError) as exc:
            result = _unknown("MARKET_CONTEXT_UNAVAILABLE", session, detail=str(exc))

    if use_cache and moment is None:
        with _CACHE_LOCK:
            _CACHE.update({"at": time.monotonic(), "value": result})
    return result
