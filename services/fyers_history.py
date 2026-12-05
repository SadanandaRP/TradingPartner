"""Read-only FYERS historical candle adapter; returns only broker-provided candles."""
from __future__ import annotations
from datetime import date,datetime,timedelta
from zoneinfo import ZoneInfo
import threading,time
from services.fyers_connection import get_fyers_client
from services.market_data import MarketDataUnavailable,canonical_symbol

_CACHE={}
_CACHE_LOCK=threading.RLock()
_CACHE_TTL={"5":45,"15":90,"D":1800}

def fetch_history(symbol: str, resolution: str="5", days: int=20, end_date: date|None=None):
    client=get_fyers_client()
    if client is None:raise MarketDataUnavailable("FYERS disconnected; historical candles unavailable.")
    if resolution not in {"5","15","D"}:raise ValueError("resolution must be 5, 15 or D")
    if not 1<=days<=365:raise ValueError("days must be 1..365")
    end=end_date or datetime.now(ZoneInfo("Asia/Kolkata")).date();start=end-timedelta(days=days*2)
    key=(canonical_symbol(symbol),resolution,days,end.isoformat())
    now=time.monotonic()
    with _CACHE_LOCK:
        cached=_CACHE.get(key)
        if cached and now-cached[0]<_CACHE_TTL[resolution]:
            return [dict(x) for x in cached[1]]
    payload={"symbol":canonical_symbol(symbol),"resolution":resolution,"date_format":"1",
      "range_from":start.isoformat(),"range_to":end.isoformat(),"cont_flag":"1"}
    try:response=client.history(payload)
    except Exception as exc:raise MarketDataUnavailable("FYERS historical candle request failed.") from exc
    if not isinstance(response,dict) or response.get("s")!="ok":raise MarketDataUnavailable("FYERS returned no successful historical candle response.")
    candles=[]
    for row in response.get("candles",[]):
        if not isinstance(row,list) or len(row)<6:continue
        ts,o,h,l,c,v=row[:6]
        if min(float(o),float(h),float(l),float(c))<=0 or float(h)<max(float(o),float(c)) or float(l)>min(float(o),float(c)) or float(v)<0:continue
        candles.append({"timestamp":int(ts),"open":str(o),"high":str(h),"low":str(l),"close":str(c),"volume":str(v)})
    candles.sort(key=lambda x:x["timestamp"])
    # Duplicate timestamps or malformed bars fail closed; no synthetic repair.
    if len({x["timestamp"] for x in candles})!=len(candles):raise MarketDataUnavailable("Duplicate FYERS candle timestamps.")
    with _CACHE_LOCK:
        _CACHE[key]=(time.monotonic(),candles)
    return [dict(x) for x in candles]
