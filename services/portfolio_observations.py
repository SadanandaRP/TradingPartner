"""Observed FYERS depth, active-bar volume and aligned pairwise correlations.

This module deliberately fails closed when a current bar, a quote/depth match,
or enough aligned historical observations are unavailable.
"""
from __future__ import annotations
from datetime import datetime,timezone,time
from decimal import Decimal,InvalidOperation
from math import sqrt
from zoneinfo import ZoneInfo
from core.time_utils import require_aware,normalize_epoch_seconds,epoch_ist_date,epoch_datetime
from services.fyers_history import fetch_history
from services.market_data import (
    MarketDataUnavailable,canonical_symbol,fetch_live_quotes_with_depth,fetch_live_depth,attach_market_depth
)

IST=ZoneInfo("Asia/Kolkata")

def current_5m_bar_observation(symbol, *, now=None):
    """Return the actual current, still-forming FYERS 5m bar's cumulative volume."""
    moment=datetime.now(timezone.utc) if now is None else require_aware(now,field="now")
    epoch=moment.timestamp()
    local=moment.astimezone(IST)
    if not (time(9,15)<=local.time().replace(tzinfo=None)<time(15,30)):
        raise MarketDataUnavailable("Current active 5m volume is available only during the NSE regular session.")
    bar_start=(int(epoch)//300)*300
    bar_local=epoch_datetime(bar_start).astimezone(IST)
    if bar_local.date()!=local.date() or not (time(9,15)<=bar_local.time().replace(tzinfo=None)<time(15,30)):
        raise MarketDataUnavailable("Current 5m interval is outside the NSE regular session.")
    # Prefer the active local 5m candle when its cumulative-volume baseline
    # is known and the socket has no unresolved reconnect gap. Otherwise retain
    # the existing broker-history observation as the recovery path.
    try:
        from services.fyers_data_socket import snapshot as socket_snapshot, candle_snapshot
        feed=socket_snapshot()
        if (feed.get("connected") and not feed.get("recovery_required")
                and not feed.get("reconnect_gap_detected")):
            local_bars=candle_snapshot(canonical_symbol(symbol),5,completed_only=False)
            local_active=[x for x in local_bars if x["timestamp"]==bar_start]
            if len(local_active)==1:
                bar=local_active[0]
                if bar.get("volume_baseline_valid") and bar.get("ticks",0)>0:
                    volume=Decimal(str(bar["volume"]))
                    if volume>0:
                        return {"symbol":canonical_symbol(symbol),"bar_start":bar_start,
                            "bar_end":bar_start+300,"observed_at_utc":moment.astimezone(timezone.utc).isoformat(),
                            "volume":format(volume,"f"),"source":"FYERS_DATA_SOCKET_ACTIVE_5M_BAR"}
    except (ImportError,ValueError,TypeError,KeyError,InvalidOperation):
        pass
    rows=fetch_history(symbol,"5",1,use_cache=False)
    active=[x for x in rows if normalize_epoch_seconds(x["timestamp"])==bar_start]
    if len(active)!=1:
        raise MarketDataUnavailable("FYERS has not supplied the current active 5m candle; participation is unknown.")
    try:volume=Decimal(str(active[0]["volume"]))
    except (InvalidOperation,TypeError,ValueError) as exc:
        raise MarketDataUnavailable("Current FYERS 5m volume is invalid.") from exc
    if not volume.is_finite() or volume<=0:
        raise MarketDataUnavailable("Current FYERS 5m cumulative volume is zero or invalid.")
    return {"symbol":canonical_symbol(symbol),"bar_start":bar_start,
        "bar_end":bar_start+300,"observed_at_utc":moment.astimezone(timezone.utc).isoformat(),
        "volume":format(volume,"f"),"source":"FYERS_CURRENT_5M_BAR"}

def build_portfolio_liquidity_book(open_positions, candidate):
    """Build observed exit depth and active 5m volume for every open/proposed position."""
    rows=[]
    existing=[p for p in open_positions if p.get("status")=="OPEN"]
    if existing:
        symbols=list(dict.fromkeys(canonical_symbol(p["symbol"]) for p in existing))
        quotes=fetch_live_quotes_with_depth(symbols)
        quote_map={q.get("fyers_symbol"):q for q in quotes}
        for p in existing:
            symbol=canonical_symbol(p["symbol"])
            quote=quote_map.get(symbol)
            if not quote or not quote.get("quote_valid"):
                raise MarketDataUnavailable("A fresh FYERS quote is required for existing portfolio position "+symbol)
            merged=(quote if quote.get("depth_valid") else
                     attach_market_depth(quote,fetch_live_depth(symbol)))
            if not merged.get("depth_valid"):
                raise MarketDataUnavailable("Matched FYERS depth is unavailable for existing position "+symbol)
            active=current_5m_bar_observation(symbol)
            side=p["side"]
            exit_depth=merged["bid_depth_qty"] if side=="LONG" else merged["ask_depth_qty"]
            rows.append({"symbol":symbol,"side":side,"quantity":int(p["quantity"]),
                "exit_depth_quantity":exit_depth,"observed_5m_volume":active["volume"],
                "observed_spread_bps":format(Decimal(str(merged["spread_pct"]))*Decimal("100"),"f"),
                "depth_source":"FYERS_DEPTH","volume_source":active["source"]})
    quote=candidate["quote"]
    if not quote.get("depth_valid") or not quote.get("quote_valid"):
        raise MarketDataUnavailable("Candidate lacks a matched fresh FYERS quote and depth snapshot.")
    active=candidate["active_bar"]
    side=candidate["side"]
    exit_depth=quote["bid_depth_qty"] if side=="LONG" else quote["ask_depth_qty"]
    rows.append({"symbol":canonical_symbol(candidate["symbol"]),"side":side,
        "quantity":int(candidate["quantity"]),"exit_depth_quantity":exit_depth,
        "observed_5m_volume":active["volume"],
        "observed_spread_bps":format(Decimal(str(quote["spread_pct"]))*Decimal("100"),"f"),
        "depth_source":"FYERS_DEPTH","volume_source":active["source"]})
    return rows

def _pearson(xs,ys):
    if len(xs)!=len(ys) or len(xs)<40:return None
    mx=sum(xs)/len(xs);my=sum(ys)/len(ys)
    dx=[x-mx for x in xs];dy=[y-my for y in ys]
    vx=sum(x*x for x in dx);vy=sum(y*y for y in dy)
    if vx<=0 or vy<=0:return None
    value=sum(x*y for x,y in zip(dx,dy))/sqrt(vx*vy)
    return max(-1.0,min(1.0,value))

def _returns_on_common_keys(a,b,*,interval_seconds=None,limit=60):
    common=sorted(set(a).intersection(b))
    pairs=[]
    for previous,current in zip(common,common[1:]):
        if interval_seconds is not None and current-previous!=interval_seconds:
            continue
        pa,pb=a[previous],a[current]
        qa,qb=b[previous],b[current]
        if min(pa,pb,qa,qb)<=0:continue
        pairs.append((pb/pa-1.0,qb/qa-1.0))
    pairs=pairs[-limit:]
    if len(pairs)<40:return None
    return _pearson([x for x,_ in pairs],[y for _,y in pairs])

def build_pairwise_correlation_matrix(symbols, *, now=None):
    """Calculate aligned 60-session and consecutive 15m correlations from FYERS candles."""
    unique=list(dict.fromkeys(canonical_symbol(x) for x in symbols))
    if len(unique)<2:return {}
    moment=datetime.now(timezone.utc) if now is None else require_aware(now,field="now")
    now_epoch=moment.timestamp();today=moment.astimezone(IST).date()
    daily={};intraday={}
    for symbol in unique:
        drows=fetch_history(symbol,"D",60)
        mrows=fetch_history(symbol,"15",20)
        daily[symbol]={}
        for row in drows:
            stamp=normalize_epoch_seconds(row["timestamp"]);day=epoch_ist_date(stamp)
            if day<today:daily[symbol][day.isoformat()]=float(row["close"])
        intraday[symbol]={}
        for row in mrows:
            stamp=normalize_epoch_seconds(row["timestamp"])
            local=epoch_datetime(stamp).astimezone(IST)
            clock=local.time().replace(tzinfo=None)
            if (stamp%900==0 and time(9,15)<=clock<time(15,30)
                    and stamp+900<=now_epoch):
                intraday[symbol][stamp]=float(row["close"])
    matrix={}
    for i,a in enumerate(unique):
        for b in unique[i+1:]:
            corr60=_returns_on_common_keys(daily[a],daily[b],limit=60)
            corr15=_returns_on_common_keys(intraday[a],intraday[b],interval_seconds=900,limit=60)
            if corr60 is None or corr15 is None:continue
            value={"corr_60d":format(Decimal(str(round(corr60,6))),"f"),
                   "corr_15m":format(Decimal(str(round(corr15,6))),"f")}
            matrix.setdefault(a,{})[b]=value
            matrix.setdefault(b,{})[a]=value
    return matrix
