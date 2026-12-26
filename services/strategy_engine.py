"""Deterministic FYERS-candle strategy research engine.

Pure calculations only: no broker order submission, no synthetic candles.
Signals are proposals and remain PAPER/RESEARCH until independently validated.
"""
from __future__ import annotations
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from statistics import mean
from typing import Iterable
from core.time_utils import IST, normalize_epoch_seconds, epoch_ist_date

D=Decimal
def dec(x):
    if isinstance(x,bool):raise ValueError("Boolean is not a valid numeric market value")
    try:value=D(str(x))
    except (InvalidOperation,TypeError,ValueError) as exc:raise ValueError("Invalid decimal market value") from exc
    if not value.is_finite():raise ValueError("Market values must be finite decimals")
    return value

def ema(values: list[Decimal], period: int) -> list[Decimal|None]:
    # Candle Store and validation adapters may supply canonical numeric strings.
    # Normalize at this pure-calculation boundary so Decimal arithmetic is stable.
    values = [dec(value) for value in values]
    out=[None]*len(values)
    if period<1 or len(values)<period:return out
    seed=sum(values[:period],D(0))/period;out[period-1]=seed
    alpha=D(2)/D(period+1);prev=seed
    for i in range(period,len(values)):
        prev=values[i]*alpha+prev*(1-alpha);out[i]=prev
    return out

def true_ranges(candles):
    out=[]
    for i,c in enumerate(candles):
        h,l=dec(c["high"]),dec(c["low"])
        prev=dec(candles[i-1]["close"]) if i else dec(c["close"])
        out.append(max(h-l,abs(h-prev),abs(l-prev)))
    return out

def atr(candles,period=14):
    tr=true_ranges(candles);out=[None]*len(tr)
    if len(tr)<period:return out
    value=sum(tr[:period],D(0))/period;out[period-1]=value
    for i in range(period,len(tr)):
        value=(value*(period-1)+tr[i])/period;out[i]=value
    return out

def rsi(values,period=14):
    out=[None]*len(values)
    if len(values)<=period:return out
    gains=[];losses=[]
    for i in range(1,period+1):
        delta=values[i]-values[i-1];gains.append(max(delta,D(0)));losses.append(max(-delta,D(0)))
    avg_g=sum(gains,D(0))/period;avg_l=sum(losses,D(0))/period
    def calc(g,l): return D(100) if l==0 else D(100)-D(100)/(1+g/l)
    out[period]=calc(avg_g,avg_l)
    for i in range(period+1,len(values)):
        delta=values[i]-values[i-1];avg_g=(avg_g*(period-1)+max(delta,D(0)))/period;avg_l=(avg_l*(period-1)+max(-delta,D(0)))/period;out[i]=calc(avg_g,avg_l)
    return out

def adx_wilder_state(candles, period=14):
    """Calculate conventional Wilder ADX and return its recursive state."""
    out = [None] * len(candles)
    empty_state = {
        "smoothed_plus_dm": None, "smoothed_minus_dm": None,
        "smoothed_true_range": None, "dx_seed": [],
        "plus_seed": [], "minus_seed": [], "tr_seed": [],
    }
    if period < 1 or len(candles) < 2:
        return out, empty_state
    plus_values, minus_values = [], []
    tr_values = true_ranges(candles)[1:]
    for index in range(1, len(candles)):
        up = dec(candles[index]["high"]) - dec(candles[index - 1]["high"])
        down = dec(candles[index - 1]["low"]) - dec(candles[index]["low"])
        plus_values.append(max(up, D(0)) if up > down and up > 0 else D(0))
        minus_values.append(max(down, D(0)) if down > up and down > 0 else D(0))
    plus_seed, minus_seed, tr_seed, dx_seed = [], [], [], []
    smoothed_plus = smoothed_minus = smoothed_tr = adx_value = None
    for offset, (plus, minus, tr) in enumerate(zip(plus_values, minus_values, tr_values), start=1):
        if smoothed_plus is None:
            plus_seed.append(plus)
            minus_seed.append(minus)
            tr_seed.append(tr)
            if len(plus_seed) < period:
                continue
            smoothed_plus = sum(plus_seed, D(0))
            smoothed_minus = sum(minus_seed, D(0))
            smoothed_tr = sum(tr_seed, D(0))
            plus_seed.clear()
            minus_seed.clear()
            tr_seed.clear()
        else:
            smoothed_plus = smoothed_plus - smoothed_plus / period + plus
            smoothed_minus = smoothed_minus - smoothed_minus / period + minus
            smoothed_tr = smoothed_tr - smoothed_tr / period + tr
        denominator = smoothed_plus + smoothed_minus
        dx = D(0) if smoothed_tr == 0 or denominator == 0 else (
            abs(smoothed_plus - smoothed_minus) / denominator * D(100)
        )
        if adx_value is None:
            dx_seed.append(dx)
            if len(dx_seed) == period:
                adx_value = sum(dx_seed, D(0)) / period
                out[offset] = adx_value
        else:
            adx_value = (adx_value * (period - 1) + dx) / period
            out[offset] = adx_value
    return out, {
        "smoothed_plus_dm": smoothed_plus,
        "smoothed_minus_dm": smoothed_minus,
        "smoothed_true_range": smoothed_tr,
        "adx": adx_value,
        "dx_seed": list(dx_seed),
        "plus_seed": list(plus_seed),
        "minus_seed": list(minus_seed),
        "tr_seed": list(tr_seed),
    }


def adx(candles, period=14):
    """Conventional Wilder ADX series aligned to completed candle timestamps."""
    values, _ = adx_wilder_state(candles, period)
    return values

def vwap(candles):
    pv=vol=D(0);out=[];session=None
    for c in candles:
        ts=c.get("timestamp")
        day=epoch_ist_date(ts) if ts is not None else session
        if session is not None and day!=session:pv=vol=D(0)
        session=day
        typical=(dec(c["high"])+dec(c["low"])+dec(c["close"]))/3
        volume=dec(c["volume"]);pv+=typical*volume;vol+=volume
        out.append(pv/vol if vol else None)
    return out

def relative_volume(candles,lookback=20):
    out=[None]*len(candles)
    for i in range(lookback,len(candles)):
        avg=sum((dec(x["volume"]) for x in candles[i-lookback:i]),D(0))/lookback
        out[i]=dec(candles[i]["volume"])/avg if avg else None
    return out

def aggregate_15m(candles):
    """Aggregate only complete, contiguous triples within the same IST session bucket."""
    buckets={}
    for candle in candles:
        ts=normalize_epoch_seconds(candle["timestamp"])
        if ts%300:raise ValueError("5-minute candle timestamp is not aligned to its interval")
        bucket=ts-(ts%900)
        buckets.setdefault(bucket,[]).append((ts,candle))
    result=[]
    for bucket,items in sorted(buckets.items()):
        items.sort(key=lambda x:x[0])
        if len(items)!=3 or [x[0] for x in items]!=[bucket,bucket+300,bucket+600]:
            continue
        group=[x[1] for x in items]
        if len({epoch_ist_date(x[0]) for x in items})!=1:continue
        result.append({"timestamp":bucket,"open":group[0]["open"],
          "high":max(dec(x["high"]) for x in group),"low":min(dec(x["low"]) for x in group),
          "close":group[-1]["close"],"volume":sum(dec(x["volume"]) for x in group)})
    return result

def trigger_diagnostic(side,c,previous,atr14,vwap_value):
    """Expose the exact existing trigger comparisons for audit without changing thresholds."""
    o,h,l,cl=[dec(c[k]) for k in ("open","high","low","close")]
    valid=h>l; body=abs(cl-o)/(h-l) if valid else None
    location=(cl-l)/(h-l) if valid else None
    distance=abs(cl-dec(vwap_value)) if vwap_value is not None else None
    limit=D("2.20")*dec(atr14) if atr14 is not None and dec(atr14)>0 else None
    checks={"candle_range_valid":valid,"atr_available":atr14 is not None and dec(atr14)>0,
        "vwap_available":vwap_value is not None,
        "previous_bar_break":cl>dec(previous["high"]) if side=="LONG" else cl<dec(previous["low"]),
        "body_at_least_50pct":body is not None and body>=D(".50"),
        "close_location":location is not None and (location>=D(".70") if side=="LONG" else location<=D(".30")),
        "vwap_distance_within_2_2_atr":distance is not None and limit is not None and distance<=limit}
    return {"side":side,"latest_candle":{k:str(c[k]) for k in ("open","high","low","close")},
        "previous_candle":{k:str(previous[k]) for k in ("open","high","low","close")},
        "latest_candle_direction":"BULLISH" if cl>o else ("BEARISH" if cl<o else "DOJI"),
        "body_fraction":str(body) if body is not None else None,
        "close_location_fraction":str(location) if location is not None else None,
        "vwap":str(vwap_value) if vwap_value is not None else None,"atr14":str(atr14) if atr14 is not None else None,
        "vwap_distance":str(distance) if distance is not None else None,"vwap_distance_limit":str(limit) if limit is not None else None,
        "checks":checks,"passed":all(checks.values()),"failed_checks":[k for k,v in checks.items() if not v]}

def trigger_ok(side,c,previous,atr14,vwap_value):
    return trigger_diagnostic(side,c,previous,atr14,vwap_value)["passed"]

def round_target_to_tick(price, tick_size, side):
    """Round a target conservatively to the instrument tick."""
    if side not in {"LONG","SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    value,tick=dec(price),dec(tick_size)
    if value<=0 or tick<=0:raise ValueError("target and tick_size must be positive")
    rounding=ROUND_FLOOR if side=="LONG" else ROUND_CEILING
    rounded=(value/tick).to_integral_value(rounding=rounding)*tick
    if rounded<=0:raise ValueError("rounded target must remain positive")
    return rounded

def confirmed_intraday_structure(candles_5m, candles_15m, *, five_minute_lookback=78, fifteen_minute_lookback=32, pivot_width=2):
    """Return confirmed intraday swing levels from completed Candle Store bars only.

    A pivot is admitted only after two completed bars to its right. The caller
    supplies the scanner's already-prepared completed 5m/15m candle snapshots;
    this function performs no socket, REST, history, or store access.
    """
    evidence = []
    specifications = (
        ("5m", candles_5m, 300, five_minute_lookback),
        ("15m", candles_15m, 900, fifteen_minute_lookback),
    )
    for timeframe, source_rows, interval_seconds, lookback in specifications:
        rows = list(source_rows or [])[-lookback:]
        if len(rows) < pivot_width * 2 + 1:
            continue
        try:
            stamps = [normalize_epoch_seconds(row["timestamp"]) for row in rows]
            if (any(stamp % interval_seconds for stamp in stamps)
                    or any(right <= left for left, right in zip(stamps, stamps[1:]))):
                continue
            bars = []
            for row in rows:
                opening, high, low, closing = (
                    dec(row[key]) for key in ("open", "high", "low", "close")
                )
                if (min(opening, high, low, closing) <= 0
                        or high < max(opening, closing)
                        or low > min(opening, closing)
                        or high < low):
                    raise ValueError("INVALID_COMPLETED_CANDLE_OHLC")
                bars.append({"high": high, "low": low})
        except (KeyError, TypeError, ValueError, ArithmeticError):
            # Invalid or misaligned input cannot create a structural obstacle.
            continue

        for index in range(pivot_width, len(bars) - pivot_width):
            current = bars[index]
            left = bars[index - pivot_width:index]
            right = bars[index + 1:index + pivot_width + 1]
            if (all(current["high"] > item["high"] for item in left)
                    and all(current["high"] >= item["high"] for item in right)):
                evidence.append({
                    "timeframe": timeframe, "kind": "CONFIRMED_SWING_HIGH",
                    "timestamp": stamps[index], "price": str(current["high"]),
                    "confirmation_bars": pivot_width,
                    "source": "CANDLE_STORE_COMPLETED_CANDLES",
                })
            if (all(current["low"] < item["low"] for item in left)
                    and all(current["low"] <= item["low"] for item in right)):
                evidence.append({
                    "timeframe": timeframe, "kind": "CONFIRMED_SWING_LOW",
                    "timestamp": stamps[index], "price": str(current["low"]),
                    "confirmation_bars": pivot_width,
                    "source": "CANDLE_STORE_COMPLETED_CANDLES",
                })
        # Provisional recent extremes supplement confirmed pivots. For 5m,
        # exclude the latest trigger candle so its own wick is not treated as
        # forward resistance/support. All inputs are completed Candle Store bars.
        provisional_end = len(bars) - 1
        provisional_start = max(0, provisional_end - 5)
        if provisional_end > provisional_start:
            window = range(provisional_start, provisional_end)
            high_index = max(window, key=lambda item: bars[item]["high"])
            low_index = min(window, key=lambda item: bars[item]["low"])
            evidence.append({
                "timeframe": timeframe, "kind": "PROVISIONAL_RECENT_HIGH",
                "timestamp": stamps[high_index], "price": str(bars[high_index]["high"]),
                "confirmation_bars": 0, "source": "CANDLE_STORE_COMPLETED_CANDLES",
            })
            evidence.append({
                "timeframe": timeframe, "kind": "PROVISIONAL_RECENT_LOW",
                "timestamp": stamps[low_index], "price": str(bars[low_index]["low"]),
                "confirmation_bars": 0, "source": "CANDLE_STORE_COMPLETED_CANDLES",
            })

    # Stable de-duplication avoids counting the same level repeatedly while
    # retaining timeframe provenance when a 5m and 15m pivot coincide.
    unique = {}
    for item in evidence:
        key = (item["timeframe"], item["kind"], item["timestamp"], item["price"])
        unique.setdefault(key, item)
    return list(unique.values())


def stop_and_runway_diagnostic(side,entry,pullback,atr14,tick,obstacles,adr_abs,session_range_consumed,spread_pct=None,*,session_consumed_override=None,adr_boundary_override=None):
    """Calculate structural stop and runway after session-range exhaustion and execution buffer."""
    e,a=dec(entry),dec(atr14);ts=dec(tick)
    if a<=0 or ts<=0:return None,"STOP_DISTANCE_INPUT_INVALID"
    if side not in {"LONG","SHORT"}:return None,"INVALID_SETUP_DIRECTION"
    consumed=dec(session_range_consumed if session_consumed_override is None else session_consumed_override)
    spread=D(0) if spread_pct is None else dec(spread_pct)
    adr=dec(adr_abs)
    if consumed<0 or spread<0 or adr<=0:return None,"RUNWAY_CONSUMPTION_OR_SPREAD_INVALID"
    raw=dec(pullback["low"])-D("0.5")*a if side=="LONG" else dec(pullback["high"])+D("0.5")*a
    mode=ROUND_FLOOR if side=="LONG" else ROUND_CEILING
    sl=(raw/ts).to_integral_value(rounding=mode)*ts
    if (side=="LONG" and sl>=e) or (side=="SHORT" and sl<=e) or sl<=0:
        return None,"STOP_NOT_BEYOND_SETUP_INVALIDATION"
    from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
    minimum_distance=max(a,e*MINIMUM_STOP_DISTANCE_PCT/D(100))
    maximum_distance=e*MAX_STOP_DISTANCE_PCT/D(100)
    if minimum_distance>maximum_distance:
        return None,"STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"
    if abs(e-sl)<minimum_distance:
        min_stop=e-minimum_distance if side=="LONG" else e+minimum_distance
        sl=(min_stop/ts).to_integral_value(rounding=ROUND_FLOOR if side=="LONG" else ROUND_CEILING)*ts
    one_r=abs(e-sl)
    if one_r<=0:return None,"STOP_DISTANCE_INPUT_INVALID"
    if one_r>maximum_distance:
        return None,"STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM"
    levels=[dec(x) for x in obstacles]
    # The ADR boundary override is the historical-only path: historical
    # bid/ask and spread are unavailable, so enforce exactly one tick even
    # if a caller accidentally supplies spread_pct.
    obstacle_buffer=(
        ts if adr_boundary_override is not None
        else max(ts,e*spread/D(100))
    )
    forward=[max(D(0),x-e-obstacle_buffer) for x in levels if x>e] if side=="LONG" else [max(D(0),e-x-obstacle_buffer) for x in levels if x<e]
    adr_capacity=D("0.85")*adr
    adr_budget_exhausted=(
        adr_boundary_override is not None and consumed>=adr_capacity
    )
    if adr_boundary_override is not None:
        if adr_budget_exhausted:
            adr_runway=D(0)
        else:
            boundary=dec(adr_boundary_override)
            raw_adr_runway=(
                max(D(0),boundary-e) if side=="LONG"
                else max(D(0),e-boundary)
            )
            # Historical ADR-boundary runway uses the enforced one-tick
            # buffer, matching the obstacle calculation above.
            adr_runway=max(D(0),raw_adr_runway-obstacle_buffer)
    else:
        # The remaining ADR budget is also an executable runway constraint;
        # reserve the same spread/tick buffer used for structural obstacles.
        adr_runway=max(D(0),adr_capacity-consumed-obstacle_buffer)
    runway=min(min(forward),adr_runway) if forward else adr_runway
    if runway<=0 or runway/one_r<D("2.0"):return None,"MINIMUM_2R_RUNWAY_NOT_AVAILABLE"
    # The signal target is the maximum conservatively available runway; 2R is
    # the minimum acceptance threshold, not a separate competing target.
    target_raw=e+(runway if side=="LONG" else -runway)
    target=round_target_to_tick(target_raw,ts,side)
    if abs(target-e)/one_r<D("2.0"):return None,"MINIMUM_2R_RUNWAY_NOT_AVAILABLE"
    return {"stop":sl,"one_r":one_r,"runway":runway,"r_available":runway/one_r,
            "target":target,"adr_capacity":adr_capacity,"adr_runway":adr_runway,
            "adr_budget_exhausted":adr_budget_exhausted,
            "obstacle_buffer":obstacle_buffer,
            "nearest_buffered_obstacle_distance":min(forward) if forward else None},None


def stop_and_runway(side,entry,pullback,atr14,tick,obstacles,adr_abs,travelled):
    """Backward-compatible levels-only wrapper; strategy thresholds are unchanged."""
    levels,_reason=stop_and_runway_diagnostic(
        side,entry,pullback,atr14,tick,obstacles,adr_abs,travelled)
    return levels


def setup_no_signal_reason(diagnostics):
    """Return the most advanced concrete rejection observed across tested setup windows."""
    if diagnostics.get("score_passes", 0) <= 0 and diagnostics.get("valid_triggers", 0) > 0:
        return "TRIGGER_SCORE_BELOW_MINIMUM"
    if diagnostics.get("score_passes", 0) > 0:
        stop_failures = diagnostics.get("stop_distance_failures", 0)
        runway_failures = diagnostics.get("runway_failures", 0)
        other_failures = diagnostics.get("level_validation_failures", 0)
        if stop_failures and runway_failures:
            return "STOP_DISTANCE_AND_2R_RUNWAY_FAILED"
        if stop_failures:
            return "STOP_DISTANCE_OUT_OF_RANGE"
        if runway_failures:
            return "MINIMUM_2R_RUNWAY_NOT_AVAILABLE"
        if other_failures:
            return "STOP_OR_RUNWAY_VALIDATION_FAILED"

    # Rank concrete setup-stage failures by how far the candidate progressed.
    stage_priority = {
        "TRIGGER_CONFIRMATION": 5,
        "DIRECTION_CONFIRMATION": 4,
        "PULLBACK_RETRACEMENT": 3,
        "IMPULSE": 2,
        "SETUP_WINDOW": 1,
    }
    observed = {}
    for window in diagnostics.get("window_records", []):
        reason = window.get("rejection_reason")
        stage = window.get("rejection_stage", "SETUP_WINDOW")
        if reason:
            observed.setdefault((stage, reason), 0)
            observed[(stage, reason)] += 1
        for attempt in window.get("attempts", []):
            reason = attempt.get("rejection_reason")
            stage = attempt.get("rejection_stage")
            if reason and stage:
                observed.setdefault((stage, reason), 0)
                observed[(stage, reason)] += 1
    if observed:
        (stage, reason), _count = max(
            observed.items(),
            key=lambda item: (stage_priority.get(item[0][0], 0), item[1], item[0][1]),
        )
        return reason
    if diagnostics.get("windows_tested", 0) == 0:
        return "NO_COMPLETE_IMPULSE_PULLBACK_TRIGGER_WINDOW"
    return "INSUFFICIENT_SETUP_DIAGNOSTICS"

def target_stop_r(peak_r, entry, one_r, side, friction_per_share=0, peak_cap_r=None):
    """Cost-aware profit lock; optionally cap the peak-R input for live management."""
    if side not in {"LONG","SHORT"}:raise ValueError("side must be LONG or SHORT")
    peak=dec(peak_r);e=dec(entry);r=dec(one_r);f=dec(friction_per_share)
    cap=dec(peak_cap_r) if peak_cap_r is not None else None
    if peak<0 or e<=0 or r<=0 or f<0 or (cap is not None and cap<=0):
        raise ValueError("invalid peak, entry, R distance, friction or peak cap")
    if peak<D("1.55"):return None
    lock_peak=min(peak,cap) if cap is not None else peak
    if lock_peak<D(2):locked=D(0)
    elif lock_peak<D("2.5"):locked=D("1.80")
    elif lock_peak<D(3):locked=D("2.15")
    else:locked=max(D("2.15"),lock_peak-D(".45"))
    px=e+(locked*r+f if side=="LONG" else -(locked*r+f))
    if px<=0:raise ValueError("Cost-adjusted protective stop must remain positive")
    return {"locked_r":locked,"stop_price":px,"peak_r":peak,"lock_peak_r":lock_peak}

def size_position(equity,entry,stop,risk_pct=.5,available_funds=None,margin_per_share=None,
                  participation_cap=None,volume=None,fee_rate=None,fixed_cost="0"):
    eq,e,s=dec(equity),dec(entry),dec(stop)
    risk=eq*dec(risk_pct)/100;per_share=abs(e-s)
    fee=dec(fee_rate) if fee_rate is not None else D(0);fixed=dec(fixed_cost)
    if min(eq,e,per_share)<=0 or fee<0 or fixed<0:
        return {"quantity":0,"reason":"INVALID_EQUITY_PRICES_OR_COSTS"}
    cost_inclusive_per_share=per_share+(e+s)*fee
    available_risk=max(D(0),risk-fixed)
    if available_risk<=0:
        return {"quantity":0,"risk_budget":str(risk),"estimated_stop_risk":"0",
            "reason":"FIXED_COST_EXCEEDS_RISK_BUDGET"}
    if cost_inclusive_per_share<=0:return {"quantity":0,"reason":"INVALID_COST_INCLUSIVE_RISK"}
    qty=int((available_risk/cost_inclusive_per_share).to_integral_value(rounding=ROUND_FLOOR))
    caps=[]
    if available_funds is not None and margin_per_share is not None:
        m=dec(margin_per_share)
        if m<=0:return {"quantity":0,"reason":"INVALID_MARGIN"}
        caps.append(int((dec(available_funds)*D(".98")/m).to_integral_value(rounding=ROUND_FLOOR)))
    if participation_cap is not None and volume is not None:
        caps.append(int((dec(volume)*dec(participation_cap)/100).to_integral_value(rounding=ROUND_FLOOR)))
    if caps:qty=min([qty]+caps)
    qty=max(0,qty)
    estimated=cost_inclusive_per_share*qty+(fixed if qty else D(0))
    return {"quantity":qty,"risk_budget":str(risk),"estimated_stop_risk":str(estimated),
      "estimated_costs":str((e+s)*fee*qty+(fixed if qty else D(0))),
      "reason":None if qty else "QUANTITY_ZERO_AFTER_COST_AND_CAPS"}

def score_signal(parts):
    weights={"adx_momentum":25,"dual_relative_strength":25,"time_of_day_rvol":20,"golden_retracement":15,"candle_conviction_spread":15}
    if set(parts)!=set(weights):raise ValueError("all five v21.9 score components are required")
    total=D(0)
    for k,w in weights.items():
        v=dec(parts[k])
        if not D(0)<=v<=D(100):raise ValueError(f"{k} score must be 0..100")
        total+=v*D(w)/100
    return total

def directional_relative_strength_score(relative_strength, side):
    """Reward NIFTY-relative outperformance for longs and underperformance for shorts."""
    value=dec(relative_strength)
    if not D(0) <= value <= D(100):
        raise ValueError("relative_strength must be between 0 and 100")
    normalized_side=str(side).upper()
    if normalized_side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    return value if normalized_side == "LONG" else D(100)-value


def adx_momentum_score(adx_value):
    """Map directional ADX strength to a bounded 0–100 score component."""
    value=dec(adx_value)
    return max(D(0),min(D(100),D(60)+(value-D(18))*D(5)))

def candle_conviction_spread_score(side,candle,spread_pct):
    """Score candle body, close location and executable bid/ask spread."""
    if side not in {"LONG","SHORT"}:raise ValueError("side must be LONG or SHORT")
    o,h,l,cl=[dec(candle[k]) for k in ("open","high","low","close")]
    spread=None if spread_pct is None else dec(spread_pct)
    if h<=l or (spread is not None and spread<0):raise ValueError("invalid trigger candle or spread")
    body=min(D(100),abs(cl-o)/(h-l)/D(".75")*100)
    location=(cl-l)/(h-l)
    close_score=((location-D(".70"))/D(".30")*100 if side=="LONG"
                 else (D(".30")-location)/D(".30")*100)
    close_score=max(D(0),min(D(100),close_score))
    # Missing spread is unknown; use neutral scoring, not a fabricated quote.
    # Penalize observed spread smoothly with no arbitrary upper cutoff.
    spread_score=D(50) if spread is None else D(100)/(D(1)+spread)
    return body*D(".40")+close_score*D(".30")+spread_score*D(".30")

def directional_session_travel(side, entry, day_open):
    """Directional distance already travelled from the regular-session open."""
    if side not in {"LONG","SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    current, opening = dec(entry), dec(day_open)
    return max(D(0), current-opening) if side=="LONG" else max(D(0), opening-current)

def disjoint_impulse_pullback_windows(session_rows):
    """Yield every allowed k=3..5 impulse and m=1..4 pullback before one trigger bar."""
    n=len(session_rows)
    for impulse_len in range(3,6):
        for pullback_len in range(1,5):
            start=n-(impulse_len+pullback_len+1)
            if start<0:continue
            impulse=session_rows[start:start+impulse_len]
            pullback=session_rows[start+impulse_len:n-1]
            if len(impulse)==impulse_len and len(pullback)==pullback_len:
                yield impulse_len,pullback_len,impulse,pullback

def pullback_retracement(side,impulse_high,impulse_low,pullback):
    """Measure retracement to the deepest pullback extreme, not its shallowest bar."""
    high,low=dec(impulse_high),dec(impulse_low)
    impulse_range=high-low
    if impulse_range<=0 or side not in {"LONG","SHORT"}:return None
    if side=="LONG":
        deepest=min(dec(x["low"]) for x in pullback)
        return (high-deepest)/impulse_range
    deepest=max(dec(x["high"]) for x in pullback)
    return (deepest-low)/impulse_range

def _setup_diagnostic_timestamp(row):
    try:
        return normalize_epoch_seconds(row["timestamp"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _setup_input_diagnostics(candles_5m, candles_15m, session_rows=None, *,
                            indicators=None, failed_stage=None, reason=None,
                            minimum_score=None):
    """Build compact, factual setup evidence for every early and completed decision."""
    session = list(session_rows or [])
    stamps = [_setup_diagnostic_timestamp(row) for row in session]
    valid_stamps = [value for value in stamps if value is not None]
    gaps = [
        {"from": left, "to": right, "minutes": int((right-left)/60)}
        for left, right in zip(valid_stamps, valid_stamps[1:])
        if right-left != 300
    ]
    try:
        session_dates = {epoch_ist_date(value) for value in valid_stamps}
    except (TypeError, ValueError, OverflowError):
        session_dates = set()
    return {
        "failed_stage": failed_stage,
        "failure_reason": reason,
        "input_bars": {
            "historical_5m_available": len(candles_5m),
            "historical_5m_required": 40,
            "historical_15m_available": len(candles_15m),
            "historical_15m_required": 30,
            "same_session_5m_available": len(session),
            "same_session_5m_required": 5,
            "first_same_session_timestamp": session[0].get("timestamp") if session else None,
            "latest_same_session_timestamp": session[-1].get("timestamp") if session else None,
            "same_session_timestamp_gaps": gaps,
            "invalid_timestamp_count": len(session) - len(valid_stamps),
            "timestamps_in_order": len(valid_stamps) == len(session) and valid_stamps == sorted(valid_stamps),
            "timestamps_unique": len(valid_stamps) == len(set(valid_stamps)),
            "single_exchange_session": len(session_dates) == 1,
            "five_minute_sequence_contiguous": (
                len(valid_stamps) == len(session) and len(valid_stamps) > 0
                and valid_stamps == sorted(valid_stamps)
                and len(valid_stamps) == len(set(valid_stamps))
                and len(session_dates) == 1
                and all(right-left == 300 for left, right in zip(valid_stamps, valid_stamps[1:]))
            ),
        },
        "indicator_values": dict(indicators or {}),
        "thresholds": {
            "minimum_adx_15m": "18",
            "minimum_setup_score": str(minimum_score) if minimum_score is not None else None,
            "pullback_retracement_minimum": "0.25",
            "pullback_retracement_maximum": "0.60",
            "minimum_runway_r": "2.0",
        },
    }


def evaluate_setup(symbol,candles_5m,candles_15m,*,tick_size,obstacles,adr_abs,day_range,
                   day_open=None,relative_strength=50,liquidity=50,spread_pct=None,minimum_score=75,
                   session_candles=None,time_of_day_rvol=None,indicator_snapshot=None,feed_generation=None,
                   require_indicator_snapshot=False,obstacle_evidence=None,
                   runway_session_consumed_by_side=None,
                   runway_adr_boundary_by_side=None):
    if len(candles_5m)<40 or len(candles_15m)<30:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="HISTORICAL_INPUT",
            reason="INSUFFICIENT_HISTORICAL_BARS", minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INSUFFICIENT_HISTORICAL_BARS",
                "setup_diagnostics":diagnostic}
    closes=[dec(c["close"]) for c in candles_5m]
    i=len(candles_5m)-1
    snapshot_matches = bool(
        isinstance(indicator_snapshot, dict)
        and indicator_snapshot.get("status") == "READY"
        # A timestamp match is insufficient after a same-timestamp correction.
        # Only consume a rolling snapshot after the builder generation is processed.
        and indicator_snapshot.get("rolling_sync_status") == "SYNCED"
        and indicator_snapshot.get("indicator_source") == "CANDLE_STORE_COMPLETED_CANDLES"
        and int(indicator_snapshot.get("indicator_source_generation") or 0)
            == int(indicator_snapshot.get("generation") or -1)
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("5m") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("15m") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_5m_timestamp") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_15m_timestamp") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and (
            feed_generation is None
            or int(indicator_snapshot.get("feed_generation") or 0) == int(feed_generation)
        )
    )
    if require_indicator_snapshot and not snapshot_matches:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="INDICATOR_SNAPSHOT",
            reason="ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
            minimum_score=minimum_score,
        )
        return {"symbol": symbol, "status": "REJECTED",
                "reason": "ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
                "setup_diagnostics": diagnostic}
    if snapshot_matches:
        e20_value=dec(indicator_snapshot["ema20"]) if indicator_snapshot.get("ema20") is not None else None
        a14_value=dec(indicator_snapshot["atr14"]) if indicator_snapshot.get("atr14") is not None else None
        vw_value=dec(indicator_snapshot["vwap"]) if indicator_snapshot.get("vwap") is not None else None
        rv_value=dec(indicator_snapshot["relative_volume20"]) if indicator_snapshot.get("relative_volume20") is not None else None
        adx_value=dec(indicator_snapshot["adx14"]) if indicator_snapshot.get("adx14") is not None else None
    else:
        e20=ema(closes,20);a14=atr(candles_5m,14);vw=vwap(candles_5m);rv=relative_volume(candles_5m,20)
        adx15=adx(candles_15m,14)
        e20_value=e20[i];a14_value=a14[i];vw_value=vw[i];rv_value=rv[i]
        adx_value=adx15[-1] if adx15 else None
    indicator_values = {
        "ema20_5m": str(e20_value) if e20_value is not None else None,
        "atr14_5m": str(a14_value) if a14_value is not None else None,
        "vwap_5m": str(vw_value) if vw_value is not None else None,
        "relative_volume20_5m": str(rv_value) if rv_value is not None else None,
        "adx14_15m": str(adx_value) if adx_value is not None else None,
        "time_of_day_rvol": str(time_of_day_rvol) if time_of_day_rvol is not None else None,
    }
    session_rows=list(session_candles) if session_candles is not None else list(candles_5m)
    # EMA20 and per-bar RVOL are readiness prerequisites, not directional
    # entry filters. Every scanner candidate must have all five published values.
    if None in (e20_value,a14_value,vw_value,rv_value,adx_value):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="INDICATOR_VALIDATION", reason="INDICATOR_WARMUP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INDICATOR_WARMUP",
                "setup_diagnostics":diagnostic}
    if adx_value<D(18):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="TREND_STRENGTH", reason="ADX_BELOW_18",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"ADX_BELOW_18",
                "setup_diagnostics":diagnostic}
    tod_rvol=dec(time_of_day_rvol) if time_of_day_rvol is not None else rv_value
    indicator_values["time_of_day_rvol"] = str(tod_rvol) if tod_rvol is not None else None
    if tod_rvol is None or tod_rvol<=0:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="RELATIVE_VOLUME", reason="TIME_OF_DAY_RVOL_UNAVAILABLE",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"TIME_OF_DAY_RVOL_UNAVAILABLE",
                "setup_diagnostics":diagnostic}
    if not session_rows:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="NO_CURRENT_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"NO_CURRENT_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    try:
        session_dates={epoch_ist_date(x["timestamp"]) for x in session_rows}
        stamps=[normalize_epoch_seconds(x["timestamp"]) for x in session_rows]
    except (KeyError,ValueError,TypeError,OverflowError):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="INVALID_SESSION_CANDLE_TIMESTAMP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INVALID_SESSION_CANDLE_TIMESTAMP",
                "setup_diagnostics":diagnostic}
    if len(session_dates)!=1:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="CROSS_SESSION_SETUP_WINDOW",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"CROSS_SESSION_SETUP_WINDOW",
                "setup_diagnostics":diagnostic}
    if stamps!=sorted(stamps) or len(set(stamps))!=len(stamps):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    if len(session_rows)<5:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_SETUP", reason="INSUFFICIENT_SAME_SESSION_SETUP_BARS",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"INSUFFICIENT_SAME_SESSION_SETUP_BARS",
                "setup_diagnostics":diagnostic}
    c=session_rows[-1];prev=session_rows[-2]
    diagnostics = {
        **_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            minimum_score=minimum_score,
        ),
        "failed_stage": None,
        "failure_reason": None,
        "windows_tested": 0, "directional_impulses": 0,
        "pullbacks_in_range": 0, "directional_trigger_bars": 0,
        "valid_triggers": 0, "score_passes": 0, "runway_passes": 0,
        "stop_distance_failures": 0, "runway_failures": 0,
        "level_validation_failures": 0,
        "latest_5m_timestamp": c.get("timestamp"),
        "latest_5m_candle": {k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "previous_5m_candle": {k:prev.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "session_bars": len(session_rows), "window_records": [],
    }
    results=[]
    for impulse_len,pull_len,impulse,pull in disjoint_impulse_pullback_windows(session_rows):
        diagnostics["windows_tested"] += 1
        imp_high=max(dec(x["high"]) for x in impulse)
        imp_low=min(dec(x["low"]) for x in impulse)
        imp_open=dec(impulse[0]["open"])
        imp_close=dec(impulse[-1]["close"])
        bullish=imp_close>imp_open
        bearish=imp_close<imp_open
        sides=[]
        window_record={"impulse_bars":impulse_len,"pullback_bars":pull_len,
            "impulse_direction":"LONG" if bullish else ("SHORT" if bearish else "NON_DIRECTIONAL"),
            "impulse_open":str(imp_open),"impulse_close":str(imp_close),
            "impulse_high":str(imp_high),"impulse_low":str(imp_low),
            "impulse_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in impulse],
            "pullback_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in pull],
            "trigger_candle_timestamp":c.get("timestamp"),
            "trigger_candle":{k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},"attempts":[]}
        window_stamps=[normalize_epoch_seconds(x["timestamp"]) for x in impulse+pull+[c]]
        if any(b-a!=300 for a,b in zip(window_stamps,window_stamps[1:])):
            window_record["rejection_stage"]="SETUP_WINDOW"
            window_record["rejection_reason"]="GAP_IN_SETUP_WINDOW"
            diagnostics["window_records"].append(window_record)
            continue
        if not bullish and not bearish:
            window_record["rejection_stage"]="IMPULSE"
            window_record["rejection_reason"]="IMPULSE_NOT_DIRECTIONAL"
            diagnostics["window_records"].append(window_record)
            continue
        diagnostics["directional_impulses"] += 1
        if bullish:
            retrace=pullback_retracement("LONG",imp_high,imp_low,pull)
            in_band=retrace is not None and D(".25")<=retrace<=D(".60")
            long_attempt={"side":"LONG","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(long_attempt)
            if not in_band:
                long_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                long_attempt["rejection_reason"]="PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                long_attempt["trigger_candle_direction_match"]=dec(c["close"])>dec(c["open"])
                if long_attempt["trigger_candle_direction_match"]:
                    diagnostics["directional_trigger_bars"] += 1
                    sides.append(("LONG",retrace,long_attempt))
                else:
                    long_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    long_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BULLISH"
        if bearish:
            retrace=pullback_retracement("SHORT",imp_high,imp_low,pull)
            in_band=retrace is not None and D(".25")<=retrace<=D(".60")
            short_attempt={"side":"SHORT","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(short_attempt)
            if not in_band:
                short_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                short_attempt["rejection_reason"]="PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                short_attempt["trigger_candle_direction_match"]=dec(c["close"])<dec(c["open"])
                if short_attempt["trigger_candle_direction_match"]:
                    diagnostics["directional_trigger_bars"] += 1
                    sides.append(("SHORT",retrace,short_attempt))
                else:
                    short_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    short_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BEARISH"
        for side,retrace,attempt in sides:
            trigger_eval=trigger_diagnostic(side,c,prev,a14_value,vw_value)
            attempt["trigger_evaluation"]=trigger_eval
            if not trigger_eval["passed"]:
                attempt["rejection_stage"]="TRIGGER_CONFIRMATION"
                attempt["rejection_reason"]=",".join(trigger_eval["failed_checks"])
                continue
            attempt["trigger_valid"]=True
            diagnostics["valid_triggers"] += 1
            adx_score=adx_momentum_score(adx_value)
            # Relative strength is directional: reward outperformance for longs
            # and underperformance versus NIFTY for shorts on the same 0..100 scale.
            dual_rs_score=directional_relative_strength_score(relative_strength,side)
            rvol_score=min(D(100),tod_rvol/D("1.3")*100)
            pull_score=max(D(0),100-abs(retrace-D(".425"))*400)
            candle_score=candle_conviction_spread_score(side,c,spread_pct)
            score=score_signal({"adx_momentum":adx_score,
                "dual_relative_strength":dual_rs_score,"time_of_day_rvol":rvol_score,
                "golden_retracement":pull_score,"candle_conviction_spread":candle_score})
            attempt["score"]=str(score); attempt["minimum_score"]=str(dec(minimum_score))
            attempt["module_scores"]={"adx_momentum":str(adx_score),"dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),"golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
            if score<D(minimum_score):
                attempt["rejection_stage"]="SCORE"; attempt["rejection_reason"]="TRIGGER_SCORE_BELOW_MINIMUM"; continue
            diagnostics["score_passes"] += 1
            pb={"low":min(dec(x["low"]) for x in pull),
                "high":max(dec(x["high"]) for x in pull)}
            entry=dec(c["close"])
            travelled=directional_session_travel(side,entry,day_open) if day_open is not None else D(0)
            session_rows=list(session_candles or [])
            session_high=max((dec(x["high"]) for x in session_rows),default=entry)
            session_low=min((dec(x["low"]) for x in session_rows),default=entry)
            session_range_consumed=session_high-session_low
            session_consumed_override = None
            if isinstance(runway_session_consumed_by_side, dict):
                session_consumed_override = runway_session_consumed_by_side.get(side)
            adr_boundary_override = (
                runway_adr_boundary_by_side.get(side)
                if isinstance(runway_adr_boundary_by_side, dict) else None
            )
            consumed = dec(
                session_consumed_override
                if session_consumed_override is not None else session_range_consumed
            )
            levels,level_failure=stop_and_runway_diagnostic(
                side,entry,pb,a14_value,tick_size,obstacles,adr_abs,
                session_range_consumed,spread_pct,
                session_consumed_override=session_consumed_override,
                adr_boundary_override=adr_boundary_override)
            adr_capacity_for_attempt = D("0.85") * dec(adr_abs)
            adr_budget_exhausted = (
                adr_boundary_override is not None
                and consumed >= adr_capacity_for_attempt
            )
            # Keep diagnostic ADR runway arithmetic identical to the helper:
            # historical boundary overrides use one tick; ordinary mode uses
            # the greater of one tick and the observed spread buffer.
            adr_execution_buffer = (
                dec(tick_size) if adr_boundary_override is not None
                else max(
                    dec(tick_size),
                    entry * (D(0) if spread_pct is None else dec(spread_pct)) / D(100),
                )
            )
            if adr_boundary_override is not None:
                raw_boundary_runway = (
                    max(D(0), dec(adr_boundary_override) - entry)
                    if side == "LONG" else
                    max(D(0), entry - dec(adr_boundary_override))
                )
                adr_runway_before_obstacles = (
                    D(0) if adr_budget_exhausted else
                    max(D(0), raw_boundary_runway - adr_execution_buffer)
                )
            else:
                adr_runway_before_obstacles = max(
                    D(0), adr_capacity_for_attempt - consumed - adr_execution_buffer
                )
            if levels is not None and adr_runway_before_obstacles != levels["adr_runway"]:
                raise ArithmeticError("ADR_RUNWAY_DIAGNOSTIC_DOES_NOT_MATCH_HELPER")
            attempt["risk_inputs"]={"entry":str(entry),"pullback_low":str(pb["low"]),"pullback_high":str(pb["high"]),"atr14":str(a14_value),
                "stop_distance_policy":"STRUCTURAL_STOP_ATR_FLOOR_0_45_PERCENT_MINIMUM_1_50_PERCENT_MAXIMUM",
                "day_range":str(day_range),"day_open":str(day_open) if day_open is not None else None,
                "directional_travel_to_entry":str(travelled),
                "session_range_consumed_full":str(session_range_consumed),
                "adr_consumed_range":str(consumed),
                "adr_consumption_basis":"ENTRY_TO_DIRECTIONAL_ADR_BOUNDARY" if adr_boundary_override is not None else ("DIRECTIONAL_SESSION_EXTREME_FROM_OPEN" if session_consumed_override is not None else "FULL_SESSION_HIGH_LOW_RANGE"),
                "adr_capacity":str(adr_capacity_for_attempt),
                "adr_budget_exhausted":adr_budget_exhausted,
                "adr_boundary_price":str(adr_boundary_override) if adr_boundary_override is not None else None,
                "adr_runway_before_obstacles":str(adr_runway_before_obstacles),
                "adr_execution_buffer":str(adr_execution_buffer),
                "adr_abs":str(adr_abs),"obstacles":[str(x) for x in obstacles]}
            if not levels:
                attempt["rejection_stage"]="STOP_RUNWAY"; attempt["rejection_reason"]=level_failure
                if level_failure and level_failure.startswith("STOP_DISTANCE_"):
                    diagnostics["stop_distance_failures"] += 1
                elif level_failure in {"MINIMUM_2R_RUNWAY_NOT_AVAILABLE","RUNWAY_OBSTACLE_UNAVAILABLE"}:
                    diagnostics["runway_failures"] += 1
                else:
                    diagnostics["level_validation_failures"] += 1
                continue
            diagnostics["runway_passes"] += 1
            attempt["risk_result"]={"stop":str(levels["stop"]),"one_r":str(levels["one_r"]),"runway":str(levels["runway"]),"available_r":str(levels["r_available"]),"target":str(levels["target"])}
            attempt["decision"]="SIGNAL"
            module_scores={"adx_momentum":str(adx_score),
                "dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),
                "golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
            results.append({"symbol":symbol,"side":side,"status":"SIGNAL","score":str(score),
                # Execution contract needs the same tick size used by strategy level construction.
                "tick_size":str(dec(tick_size)),
                "time_of_day_rvol":str(tod_rvol),"trigger_bar_volume":str(dec(c.get("volume",0))),
                "trigger_bar_timestamp":c.get("timestamp"),"module_scores":module_scores,
                "setup_window":{"impulse_bars":impulse_len,"pullback_bars":pull_len},
                "context_scores":{"liquidity":str(dec(liquidity))},
                "entry_reference":str(entry),"stop_loss":str(levels["stop"]),
                "target_price":str(round_target_to_tick(
                    entry+(levels["one_r"]*levels["r_available"]
                    if side=="LONG" else -levels["one_r"]*levels["r_available"]),
                    tick_size,side)),
                "one_r":str(levels["one_r"]),"runway_r":str(levels["r_available"]),
                "indicators":{"ema20":str(e20_value),"atr14":str(a14_value),"vwap":str(vw_value),
                    "rvol":str(tod_rvol),"rvol_per_bar":str(rv_value),
                    "adx15":str(adx_value)},
                "risk_checks":{"minimum_score":str(dec(minimum_score)),
                    "minimum_runway_r":2.0,"trigger_valid":True},
                "runway_constraints":{
                    "pullback_low":str(pb["low"]),"pullback_high":str(pb["high"]),
                    "atr14":str(a14_value),"adr_abs":str(dec(adr_abs)),
                    "day_open":str(dec(day_open)) if day_open is not None else None,
                    "session_high":str(session_high),"session_low":str(session_low),
                    "session_range_consumed":str(session_range_consumed),
                    "adr_consumed_range":str(session_range_consumed if session_consumed_override is None else dec(session_consumed_override)),
                    "adr_boundary_price":str(adr_boundary_override) if adr_boundary_override is not None else None,
                    "adr_runway_from_entry":str(levels["adr_runway"]),
                    "adr_execution_buffer":str(levels["obstacle_buffer"]),
                    "adr_budget_exhausted":levels["adr_budget_exhausted"],
                    "adr_consumption_basis":"ENTRY_TO_DIRECTIONAL_ADR_BOUNDARY" if adr_boundary_override is not None else ("FULL_SESSION_HIGH_LOW_RANGE" if session_consumed_override is None else "DIRECTIONAL_SESSION_EXTREME_FROM_OPEN"),
                    "spread_pct":str(dec(spread_pct)) if spread_pct is not None else None,
                    "obstacles":[str(x) for x in obstacles],
                    "intraday_obstacle_evidence":list(obstacle_evidence or []),
                    "travel_basis":"DIRECTIONAL_FROM_SESSION_OPEN_DIAGNOSTIC_ONLY",
                    "adr_basis":"14_COMPLETED_SESSION_AVERAGE_HIGH_LOW_RANGE_AS_TOTAL_SESSION_RANGE_BUDGET",
                    "obstacle_buffer_basis":"MAX_ONE_TICK_OR_OBSERVED_FULL_SPREAD",
                }})
        diagnostics["window_records"].append(window_record)
    results.sort(key=lambda x:(-D(x["score"]),-D(x["runway_r"]),
        x["setup_window"]["pullback_bars"],x["setup_window"]["impulse_bars"]))

    if results:
        results[0]["setup_diagnostics"] = diagnostics
        return results[0]
    return {"symbol":symbol,"status":"NO_SIGNAL","reason":setup_no_signal_reason(diagnostics),
        "setup_diagnostics":diagnostics}
