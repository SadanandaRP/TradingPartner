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
    """Classify the seven required NSE regimes from completed FYERS data."""
    def blocked(reason):
        return {"regime":"ABNORMAL_MARKET","entries_allowed":False,"reason":reason}
    if len(index_5m)<60 or len(index_15m)<60 or vix_value is None:
        return blocked("INSUFFICIENT_INDEX_OR_VIX_DATA")
    closes5=[dec(x["close"]) for x in index_5m]
    closes15=[dec(x["close"]) for x in index_15m]
    e20=ema(closes5,20);e50=ema(closes15,50);a=atr(index_5m,14);adx_values=adx(index_5m,14)
    if e20[-1] is None or e50[-1] is None or a[-1] is None or a[-1]<=0 or adx_values[-1] is None:
        return blocked("INDICATOR_WARMUP")
    vix=dec(vix_value)
    total=breadth_advancers+breadth_decliners
    if total<=0:return blocked("BREADTH_UNAVAILABLE")
    breadth=Decimal(breadth_advancers)/Decimal(total)*100
    px=closes5[-1];adx_now=adx_values[-1]
    common={"breadth_pct":str(breadth),"india_vix":str(vix),
      "index_ema20":str(e20[-1]),"index_ema50":str(e50[-1]),
      "index_atr14":str(a[-1]),"index_adx14":str(adx_now)}
    if vix>=Decimal("25"):
        return common|{"regime":"HIGH_VOLATILITY","entries_allowed":False,"reason":"INDIA_VIX_AT_OR_ABOVE_25"}
    bull=px>e20[-1] and closes15[-1]>e50[-1]
    bear=px<e20[-1] and closes15[-1]<e50[-1]
    if bull and adx_now>=Decimal("22") and breadth>=Decimal("53"):
        regime="STRONG_BULLISH"
    elif bull and adx_now>=Decimal("18") and breadth>=Decimal("50"):
        regime="WEAK_BULLISH"
    elif bear and adx_now>=Decimal("22") and breadth<=Decimal("47"):
        regime="STRONG_BEARISH"
    elif bear and adx_now>=Decimal("18") and breadth<=Decimal("50"):
        regime="WEAK_BEARISH"
    else:
        regime="SIDEWAYS"
    # Elevated VIX permits observation only; it does not relax the entry gate.
    entries=regime in {"STRONG_BULLISH","WEAK_BULLISH","STRONG_BEARISH","WEAK_BEARISH"} and vix<Decimal("20")
    return common|{"regime":regime,"entries_allowed":entries,
      "volatility_risk":"NORMAL" if vix<Decimal("20") else "REDUCED",
      "reason":"Seven-state regime from completed NIFTY candles, ADX, breadth and FYERS India VIX."}
