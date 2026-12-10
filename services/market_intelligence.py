"""FYERS-only market-regime snapshot for the NSE cash-equity dashboard."""
from __future__ import annotations
import threading
import time
from datetime import datetime,time as dt_time,timedelta,timezone
from zoneinfo import ZoneInfo
from services.fyers_history import fetch_history
from services.market_context import market_regime
from services.market_data import WATCHLIST,MarketDataUnavailable,fetch_live_quotes
from services.market_session import IST,market_session_status
from core.time_utils import epoch_datetime,require_aware

_CACHE_LOCK=threading.RLock()
_CACHE={"at":0.0,"value":None}
_CACHE_TTL_SECONDS=60
_CURRENT_SNAPSHOT_CACHE_TTL_SECONDS=5


def _minimum_breadth_coverage(universe_size: int) -> int:
    """Require up to 20 observations, or all stocks in a smaller configured universe."""
    return min(20, max(0, int(universe_size)))

def _completed_intraday(candles,minutes:int,now:datetime):
    result=[]
    for candle in candles:
        end=epoch_datetime(candle["timestamp"])+timedelta(minutes=minutes)
        if end<=now:result.append(candle)
    return result

def _completed_daily(candles,local_date,include_today:bool):
    result=[]
    for candle in candles:
        candle_date=epoch_datetime(candle["timestamp"]).astimezone(IST).date()
        if candle_date<local_date or (include_today and candle_date==local_date):
            result.append(candle)
    return result

def _unknown(reason:str,session:dict,*,detail:str|None=None):
    return {"market_session":session,"regime":{"regime":"UNKNOWN","entries_allowed":False,
      "reason":reason,"detail":detail,"is_current":False,"as_of":None},
      "source":"FYERS_HISTORICAL","data_access":"READ_ONLY","entry_authorized":False,
      "live_orders_enabled":False}

def market_intelligence_snapshot(moment:datetime|None=None,*,use_cache:bool=True)->dict:
    now=require_aware(moment if moment is not None else datetime.now(timezone.utc),field="moment").astimezone(timezone.utc)
    local=now.astimezone(IST)
    session=market_session_status(local)
    if use_cache and moment is None:
        with _CACHE_LOCK:
            cached=_CACHE["value"]
            cache_age=time.monotonic()-_CACHE["at"]
            cache_ttl=(_CURRENT_SNAPSHOT_CACHE_TTL_SECONDS
                if cached and cached.get("regime",{}).get("is_current") else _CACHE_TTL_SECONDS)
            if cached is not None and cache_age<cache_ttl:
                # Reuse indicator calculations briefly, but never reuse an old
                # session/calendar state across an entry-window boundary.
                refreshed={**cached,"market_session":session,"entry_authorized":False}
                regime={**cached.get("regime",{})}
                if (not session.get("market_open") or not session.get("calendar_verified")
                        or not session.get("entry_window_allowed_by_clock")):
                    regime["entries_allowed"]=False
                    regime["is_current"]=False
                refreshed["regime"]=regime
                return refreshed
    if session["status"]=="CALENDAR_UNVERIFIED":
        result=_unknown("NSE_HOLIDAY_CALENDAR_UNVERIFIED",session)
    else:
        try:
            index5=_completed_intraday(fetch_history("NSE:NIFTY50-INDEX","5",20),5,now)
            index15=_completed_intraday(fetch_history("NSE:NIFTY50-INDEX","15",30),15,now)
            if len(index5)<60 or len(index15)<60:
                raise ValueError("At least 60 completed NIFTY 5-minute and 15-minute candles are required.")
            is_current=bool(session["market_open"])
            live_quote_map={}
            if is_current:
                age5=(now-(epoch_datetime(index5[-1]["timestamp"])+timedelta(minutes=5))).total_seconds()
                age15=(now-(epoch_datetime(index15[-1]["timestamp"])+timedelta(minutes=15))).total_seconds()
                if age5<0 or age5>90 or age15<0 or age15>180:
                    raise ValueError("NIFTY completed candle feed is stale during the regular session.")
                vix_rows=fetch_live_quotes(["NSE:INDIAVIX-INDEX"])
                vix_value=vix_rows[0].get("ltp") if vix_rows else None
                if not vix_rows or not vix_rows[0].get("quote_fresh") or not vix_value:
                    raise ValueError("Live FYERS India VIX quote is unavailable or stale.")
                vix_source="FYERS_LIVE_QUOTE"
                live_rows=fetch_live_quotes(list(WATCHLIST.values()))
                live_quote_map={q["fyers_symbol"]:q for q in live_rows if q.get("quote_valid") and q.get("ltp")}
            else:
                vix_daily=_completed_daily(fetch_history("NSE:INDIAVIX-INDEX","D",15),local.date(),
                    local.time().replace(tzinfo=None)>=dt_time(15,30))
                if not vix_daily:raise ValueError("No completed FYERS India VIX daily candle is available.")
                vix_value=vix_daily[-1]["close"]
                vix_source="FYERS_LAST_COMPLETED_DAILY_CLOSE"
            include_today=not is_current and local.time().replace(tzinfo=None)>=dt_time(15,30)
            breadth_up=breadth_down=0;breadth_dates=[];symbols_with_data=0
            for symbol in WATCHLIST.values():
                try:
                    daily=_completed_daily(fetch_history(symbol,"D",45),local.date(),
                        False if is_current else include_today)
                    if is_current:
                        if not daily:continue
                        quote=live_quote_map.get(symbol)
                        if not quote:continue
                        prev_close=float(daily[-1]["close"]);last_close=float(quote["ltp"])
                        breadth_dates.append(local.date().isoformat())
                    else:
                        if len(daily)<2:continue
                        previous,latest=daily[-2],daily[-1]
                        prev_close=float(previous["close"]);last_close=float(latest["close"])
                        breadth_dates.append(epoch_datetime(latest["timestamp"]).astimezone(IST).date().isoformat())
                    if prev_close<=0 or last_close<=0:continue
                    symbols_with_data+=1
                    if last_close>prev_close:breadth_up+=1
                    elif last_close<prev_close:breadth_down+=1
                except (MarketDataUnavailable,ValueError,KeyError,TypeError,OverflowError):
                    continue
            breadth_minimum = _minimum_breadth_coverage(len(WATCHLIST))
            if symbols_with_data < breadth_minimum:
                raise ValueError(f"Insufficient {'live ' if is_current else ''}breadth coverage: {symbols_with_data}/{len(WATCHLIST)} symbols; at least {breadth_minimum} are required.")
            regime=market_regime(index5,index15,vix_value,breadth_up,breadth_down,symbols_with_data)
            as_of=epoch_datetime(int(index5[-1]["timestamp"])+300).astimezone(IST).isoformat()
            regime.update({"is_current":is_current,"as_of":as_of,
              "data_basis":"LIVE_COMPLETED_CANDLES" if is_current else "LAST_COMPLETED_SESSION_CANDLES",
              "vix_source":vix_source,"breadth":{"advancers":breadth_up,"decliners":breadth_down,
              "unchanged_or_missing":len(WATCHLIST)-breadth_up-breadth_down,"symbols_with_data":symbols_with_data,
              "session_dates":sorted(set(breadth_dates))}})
            if (not is_current or not session["calendar_verified"]
                    or not session["entry_window_allowed_by_clock"]):regime["entries_allowed"]=False
            result={"market_session":session,"regime":regime,
              "source":"FYERS_HISTORICAL_AND_QUOTES","data_access":"READ_ONLY",
              "entry_authorized":False,"live_orders_enabled":False}
        except (MarketDataUnavailable,ValueError,KeyError,TypeError,OverflowError) as exc:
            result=_unknown("MARKET_CONTEXT_UNAVAILABLE",session,detail=str(exc))
    if use_cache and moment is None:
        with _CACHE_LOCK:_CACHE.update({"at":time.monotonic(),"value":result})
    return result
