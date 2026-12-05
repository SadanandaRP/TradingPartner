"""Local-only research endpoints for FYERS-backed strategy evaluation."""
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from fastapi import APIRouter, HTTPException, Query
from services.fyers_history import fetch_history
from services.strategy_engine import evaluate_setup
from services.market_data import MarketDataUnavailable, WATCHLIST
from services.session_guard import session_policy, is_nse_trading_day

router=APIRouter()
IST=ZoneInfo("Asia/Kolkata")

def _completed(candles, minutes, now):
    result=[]
    for c in candles:
        close_at=datetime.fromtimestamp(int(c["timestamp"]),timezone.utc)+timedelta(minutes=minutes)
        if close_at<=now:result.append(c)
    return result

def _daily_context(daily):
    if len(daily)<15:raise ValueError("At least 15 daily FYERS candles are required for ADR and obstacle context.")
    recent=daily[-15:-1]
    adr=sum(float(x["high"])-float(x["low"]) for x in recent)/len(recent)
    previous=daily[-2]
    return adr,[previous["high"],previous["low"]]

@router.get("/scan")
def scan(symbols:str=Query(default=",".join(WATCHLIST.keys()),max_length=1200)):
    requested=list(dict.fromkeys(x.strip().upper() for x in symbols.split(",") if x.strip()))
    if not requested or len(requested)>25:raise HTTPException(400,"Provide 1–25 comma-separated NSE symbols.")
    now=datetime.now(timezone.utc);local=now.astimezone(IST)
    policy=session_policy(now)
    if not is_nse_trading_day(local.date()):
        return {"status":"BLOCKED","reason":"NOT_A_TRADING_DAY","source":"FYERS","signals":[]}
    if not policy["new_entries_allowed_by_clock"]:
        return {"status":"OBSERVE_ONLY","reason":policy["activity"],"source":"FYERS","signals":[]}
    results=[]
    for symbol in requested:
        try:
            m5=_completed(fetch_history(symbol,"5",20),5,now)
            m15=_completed(fetch_history(symbol,"15",30),"15",now)
            daily=fetch_history(symbol,"D",30)
            adr,obstacles=_daily_context(daily)
            today=[x for x in m5 if datetime.fromtimestamp(int(x["timestamp"]),timezone.utc).astimezone(IST).date()==local.date()]
            if not today:
                results.append({"symbol":symbol,"status":"REJECTED","reason":"NO_COMPLETED_TODAY_CANDLES"});continue
            day_range=max(float(x["high"]) for x in today)-min(float(x["low"]) for x in today)
            # Add prior intraday swing obstacles from completed 5m bars.
            obstacles.extend([max(float(x["high"]) for x in m5[-20:-1]),min(float(x["low"]) for x in m5[-20:-1])])
            result=evaluate_setup(symbol,m5,m15,tick_size="0.05",obstacles=obstacles,
                adr_abs=str(adr),day_range=str(day_range),relative_strength=50,liquidity=50)
            result["source"]="FYERS_HISTORICAL"
            result["context_quality"]="PARTIAL_NEUTRAL_INPUTS"
            results.append(result)
        except (MarketDataUnavailable,ValueError) as exc:
            results.append({"symbol":symbol,"status":"REJECTED","reason":str(exc),"source":"FYERS"})
    return {"status":"RESEARCH_ONLY","source":"FYERS_HISTORICAL","session":policy,
      "entry_authorized":False,"live_orders_enabled":False,"signals":results,
      "warning":"Neutral placeholders for relative strength and liquidity are not production-quality. No signal is eligible for automatic entry."}
