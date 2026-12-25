"""Observed FYERS depth, completed Candle Store volume and pairwise correlations.

This module deliberately fails closed when the latest completed live candle,
a quote/depth match, or enough aligned historical observations are unavailable.
"""
from __future__ import annotations
from datetime import datetime,timezone,time,timedelta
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
    """Return the latest completed, socket-built 5m Candle Store bar for participation sizing."""
    moment = datetime.now(timezone.utc) if now is None else require_aware(now, field="now")
    local = moment.astimezone(IST)
    if not (time(9, 15) <= local.time().replace(tzinfo=None) < time(15, 30)):
        raise MarketDataUnavailable("Current 5m participation evidence is available only during the NSE regular session.")
    bar_start = (int(moment.timestamp()) // 300) * 300
    bar_local = epoch_datetime(bar_start).astimezone(IST)
    if bar_local.date() != local.date() or not (time(9, 15) <= bar_local.time().replace(tzinfo=None) < time(15, 30)):
        raise MarketDataUnavailable("Current 5m interval is outside the NSE regular session.")
    try:
        from services.candle_store import read_bundle
        canonical = canonical_symbol(symbol)
        bundle = read_bundle(canonical, now_epoch=moment.timestamp(), timeframes=(1, 5))
        if bundle.get("store_status") != "RUNNING" or bundle.get("store_worker_alive") is not True:
            raise MarketDataUnavailable("CANDLE_STORE_NOT_RUNNING_FOR_PARTICIPATION")
        if bundle.get("overflow_latched") is True or bundle.get("store_last_error"):
            raise MarketDataUnavailable("CANDLE_STORE_DEGRADED_FOR_PARTICIPATION")
        if int(bundle.get("store_queue_depth") or 0) > 1024:
            raise MarketDataUnavailable("CANDLE_STORE_BACKLOG_EXCESSIVE_FOR_PARTICIPATION")
        rows = [
            row for row in (bundle.get("5m") or [])
            if int(row.get("timestamp", -1)) == bar_start - 300
        ]
        if len(rows) != 1:
            raise MarketDataUnavailable("CANDLE_STORE_LATEST_COMPLETED_5M_BAR_UNAVAILABLE")
        bar = rows[0]
        active_generation = int(bundle.get("active_feed_generation") or 0)
        if active_generation <= 0 or int(bar.get("feed_generation") or 0) != active_generation:
            raise MarketDataUnavailable("CANDLE_STORE_5M_ACTIVE_FEED_GENERATION_MISMATCH")
        one_by_stamp = {
            int(row.get("timestamp") or 0): row for row in (bundle.get("1m") or [])
        }
        constituents = [one_by_stamp.get(bar_start - 300 + offset * 60) for offset in range(5)]
        if any(
            row is None or row.get("complete") is not True
            or row.get("source") != "FYERS_SOCKET_1M"
            or row.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
            or int(row.get("feed_generation") or 0) != active_generation
            for row in constituents
        ):
            raise MarketDataUnavailable("CANDLE_STORE_1M_CONSTITUENTS_GENERATION_OR_PROVENANCE_INVALID")
        if (
            bar.get("complete") is not True
            or bar.get("source") != "LOCAL_1M_AGGREGATION"
            or bar.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
            or bar.get("constituent_count") != 5
            or bar.get("expected_constituent_count") != 5
            or bar.get("all_constituents_socket_observed") is not True
            or bar.get("volume_baseline_valid") is not True
            or bar.get("volume_integrity_invalidated") is True
        ):
            raise MarketDataUnavailable("CANDLE_STORE_LATEST_COMPLETED_5M_BAR_INVALID")
        volume = Decimal(str(bar.get("volume")))
        if (not volume.is_finite() or volume <= 0
                or volume != volume.to_integral_value()):
            raise MarketDataUnavailable("CANDLE_STORE_LATEST_COMPLETED_5M_VOLUME_INVALID")
        return {
            "symbol": canonical,
            "bar_start": bar_start,
            "bar_end": bar_start + 300,
            "latest_completed_timestamp": int(bar["timestamp"]),
            "observed_at_utc": moment.astimezone(timezone.utc).isoformat(),
            "volume": format(volume, "f"),
            "complete": True,
            "feed_generation": active_generation,
            "source": "CANDLE_STORE_COMPLETED_5M",
        }
    except MarketDataUnavailable:
        raise
    except (ImportError, ValueError, TypeError, KeyError, InvalidOperation) as exc:
        raise MarketDataUnavailable(
            "CANDLE_STORE_CURRENT_5M_VOLUME_UNAVAILABLE:" + type(exc).__name__
        ) from exc

def build_portfolio_liquidity_book(open_positions, candidate):
    """Build observed exit depth and active 5m volume for every open/proposed position."""
    def strict_quantity(value, field):
        if isinstance(value, bool):
            raise MarketDataUnavailable(field + "_INVALID")
        try:
            parsed = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise MarketDataUnavailable(field + "_INVALID") from exc
        if (not parsed.is_finite() or parsed < 1
                or parsed != parsed.to_integral_value()):
            raise MarketDataUnavailable(field + "_INVALID")
        return int(parsed)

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
            rows.append({"symbol":symbol,"side":side,"quantity":strict_quantity(p.get("quantity"), "OPEN_POSITION_QUANTITY"),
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
        "quantity":strict_quantity(candidate.get("quantity"), "CANDIDATE_QUANTITY"),"exit_depth_quantity":exit_depth,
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
    from services.exchange_calendar import load_nse_holidays,is_nse_trading_day
    calendar=load_nse_holidays()
    if not calendar.get("available"):
        raise MarketDataUnavailable("VERIFIED_NSE_CALENDAR_REQUIRED_FOR_60_SESSION_CORRELATION")
    holidays=calendar.get("holidays") or set()
    candidate_days=[
        today-timedelta(days=offset)
        for offset in range(1,151)
        if is_nse_trading_day(today-timedelta(days=offset),holidays)
    ]
    candidate_days.sort()
    if len(candidate_days)<61:
        raise MarketDataUnavailable("INSUFFICIENT_EXPECTED_NSE_SESSIONS_FOR_60_SESSION_CORRELATION")
    required_daily_days=candidate_days[-61:]
    required_daily_keys=[day.isoformat() for day in required_daily_days]
    daily={};intraday={}
    for symbol in unique:
        drows=fetch_history(symbol,"D",150)
        mrows=fetch_history(symbol,"15",20)
        daily_values={}
        daily_invalid=False
        for row in drows:
            stamp=normalize_epoch_seconds(row["timestamp"]);day=epoch_ist_date(stamp)
            key=day.isoformat()
            if key not in required_daily_keys:
                continue
            try:
                close=Decimal(str(row["close"]))
                if not close.is_finite() or close<=0 or key in daily_values:
                    daily_invalid=True
                    break
                daily_values[key]=float(close)
            except (InvalidOperation,TypeError,ValueError,OverflowError):
                daily_invalid=True
                break
        # Do not silently bridge a missing expected trading session. A
        # multi-session return is not comparable to a one-session return.
        daily[symbol]=(
            daily_values if not daily_invalid
            and all(key in daily_values for key in required_daily_keys) else {}
        )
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
            corr60=None
            if daily[a] and daily[b]:
                returns_a=[];returns_b=[]
                for previous,current in zip(required_daily_keys,required_daily_keys[1:]):
                    pa,pb=daily[a][previous],daily[a][current]
                    qa,qb=daily[b][previous],daily[b][current]
                    if min(pa,pb,qa,qb)<=0:
                        returns_a=[];returns_b=[]
                        break
                    returns_a.append(pb/pa-1.0)
                    returns_b.append(qb/qa-1.0)
                if len(returns_a)==60 and len(returns_b)==60:
                    corr60=_pearson(returns_a,returns_b)
            corr15=_returns_on_common_keys(intraday[a],intraday[b],interval_seconds=900,limit=60)
            if corr60 is None or corr15 is None:continue
            value={"corr_60d":format(Decimal(str(round(corr60,6))),"f"),
                   "corr_15m":format(Decimal(str(round(corr15,6))),"f")}
            matrix.setdefault(a,{})[b]=value
            matrix.setdefault(b,{})[a]=value
    return matrix
