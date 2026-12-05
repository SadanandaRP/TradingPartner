"""Point-in-time market context calculations; no external or synthetic data."""
from decimal import Decimal
from services.strategy_engine import ema,dec,atr,adx

def daily_return(candles,lookback=20):
    if len(candles)<=lookback:return None
    old=dec(candles[-lookback-1]["close"]);new=dec(candles[-1]["close"])
    return (new/old-1)*100 if old>0 else None

def relative_strength_score(stock_daily,index_daily,lookback=20):
    sr,ir=daily_return(stock_daily,lookback),daily_return(index_daily,lookback)
    if sr is None or ir is None:return None
    excess=sr-ir
    return max(Decimal(0),min(Decimal(100),Decimal(50)+excess*Decimal(8)))

def liquidity_score(daily,quote,lookback=20):
    if len(daily)<lookback or not quote.get("quote_valid"):return None
    turnovers=[dec(x["close"])*dec(x["volume"]) for x in daily[-lookback:]]
    avg=sum(turnovers,Decimal(0))/len(turnovers)
    spread=dec(quote["spread_pct"]) if quote.get("spread_pct") is not None else Decimal(100)
    turnover_component=min(Decimal(100),avg/Decimal("50000000")*100)
    spread_component=max(Decimal(0),Decimal(100)-spread/Decimal(".08")*100)
    return turnover_component*Decimal(".70")+spread_component*Decimal(".30")

def adr_score(daily,lookback=14):
    if len(daily)<lookback:return None
    vals=[]
    for x in daily[-lookback:]:
        close=dec(x["close"])
        if close<=0:return None
        vals.append((dec(x["high"])-dec(x["low"]))/close*100)
    avg=sum(vals,Decimal(0))/len(vals)
    return max(Decimal(0),min(Decimal(100),(avg-Decimal("1"))*Decimal(40)))

def market_regime(index_5m,index_15m,vix_value,breadth_advancers,breadth_decliners):
    if len(index_5m)<60 or len(index_15m)<60 or vix_value is None:
        return {"regime":"UNKNOWN","entries_allowed":False,"reason":"INSUFFICIENT_INDEX_OR_VIX_DATA"}
    closes5=[dec(x["close"]) for x in index_5m];closes15=[dec(x["close"]) for x in index_15m]
    e20=ema(closes5,20);e50=ema(closes15,50);a=atr(index_5m,14);adx_values=adx(index_5m,14)
    if e20[-1] is None or e50[-1] is None or a[-1] is None or a[-1]<=0 or adx_values[-1] is None:
        return {"regime":"UNKNOWN","entries_allowed":False,"reason":"INDICATOR_WARMUP"}
    vix=dec(vix_value);total=breadth_advancers+breadth_decliners
    breadth=Decimal(breadth_advancers)/total*100 if total else None
    if breadth is None:return {"regime":"UNKNOWN","entries_allowed":False,"reason":"BREADTH_UNAVAILABLE"}
    px=closes5[-1]
    if vix>=Decimal(25):return {"regime":"HIGH_VOLATILITY","entries_allowed":False,"breadth_pct":str(breadth),"india_vix":str(vix)}
    if vix>=Decimal(20):risk="REDUCED"
    else:risk="NORMAL"
    if adx_values[-1]>=Decimal(18) and px>e20[-1] and closes15[-1]>e50[-1] and breadth>=60:
        regime="BULL_TREND"
    elif adx_values[-1]>=Decimal(18) and px<e20[-1] and closes15[-1]<e50[-1] and breadth<=40:
        regime="BEAR_TREND"
    elif breadth>=45 and breadth<=55:
        regime="RANGE"
    else:regime="MIXED"
    return {"regime":regime,"entries_allowed":regime in {"BULL_TREND","BEAR_TREND"} and risk!="REDUCED",
      "volatility_risk":risk,"breadth_pct":str(breadth),"india_vix":str(vix),
      "index_ema20":str(e20[-1]),"index_ema50":str(e50[-1]),"index_atr14":str(a[-1]),"index_adx14":str(adx_values[-1]),
      "reason":"Point-in-time index trend, breadth and India VIX filter."}
