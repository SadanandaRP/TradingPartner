from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from core.spec_controls import parse_canonical_decimal

def candle_window_indices(t: int, k: int, m: int) -> dict:
    if not 3 <= k <= 5 or not 1 <= m <= 4: raise ValueError("k must be 3..5 and m must be 1..4")
    if t < k + m: raise ValueError("insufficient completed bars")
    return {"impulse": list(range(t-m-k, t-m)), "pullback": list(range(t-m, t)), "trigger": [t]}

def trigger_valid(*, side, open_price, high, low, close, previous_high, previous_low, atr14, vwap) -> bool:
    o,h,l,c,ph,pl,atr,vw = [parse_canonical_decimal(x) for x in (open_price,high,low,close,previous_high,previous_low,atr14,vwap)]
    if h <= l or atr <= 0: return False
    body = abs(c-o)/(h-l); location = (c-l)/(h-l); extension = abs(c-vw)
    if side == "LONG": return c > ph and body >= Decimal(".50") and location >= Decimal(".70") and extension <= Decimal("2.20")*atr
    if side == "SHORT": return c < pl and body >= Decimal(".50") and location <= Decimal(".30") and extension <= Decimal("2.20")*atr
    raise ValueError("side must be LONG or SHORT")

def round_to_tick(price, tick, rounding):
    p = parse_canonical_decimal(price); ts = parse_canonical_decimal(tick)
    if ts <= 0: raise ValueError("tick must be positive")
    mode = ROUND_FLOOR if rounding == "FLOOR" else ROUND_CEILING if rounding == "CEILING" else None
    if mode is None: raise ValueError("rounding must be FLOOR or CEILING")
    return format((p/ts).to_integral_value(rounding=mode)*ts, "f")

def structural_stop(*, side, entry, pullback_low, pullback_high, atr14, tick):
    e = parse_canonical_decimal(entry); atr = parse_canonical_decimal(atr14)
    if atr <= 0: raise ValueError("atr14 must be positive")
    min_dist = max(atr, Decimal(".0045")*e); max_dist = min(Decimal("2.50")*atr, Decimal(".0150")*e)
    if min_dist > max_dist: return {"valid":False,"reason":"MIN_STOP_EXCEEDS_MAX"}
    if side == "LONG" and pullback_low is not None:
        raw = parse_canonical_decimal(pullback_low)-Decimal(".50")*atr
        stop = Decimal(round_to_tick(format(raw,"f"),tick,"FLOOR"))
    elif side == "SHORT" and pullback_high is not None:
        raw = parse_canonical_decimal(pullback_high)+Decimal(".50")*atr
        stop = Decimal(round_to_tick(format(raw,"f"),tick,"CEILING"))
    else: raise ValueError("side and matching pullback extreme are required")
    actual = abs(e-stop); valid = min_dist <= actual <= max_dist
    return {"valid":valid,"stop":format(stop,"f"),"actual_1r":format(actual,"f"),
            "min_stop_dist":format(min_dist,"f"),"max_stop_dist":format(max_dist,"f"),
            "reason":None if valid else "ROUNDED_STOP_OUTSIDE_BOUNDS"}

def obstacle_runway(*, side, entry, obstacles, adr14_abs, directional_range_from_open, actual_1r):
    e=parse_canonical_decimal(entry); adr=parse_canonical_decimal(adr14_abs)
    travelled=parse_canonical_decimal(directional_range_from_open); one_r=parse_canonical_decimal(actual_1r)
    if one_r <= 0: return {"valid":False,"reason":"INVALID_1R"}
    levels=[parse_canonical_decimal(x) for x in obstacles]
    forward=[x-e for x in levels if x>e] if side=="LONG" else [e-x for x in levels if x<e]
    if not forward: return {"valid":False,"reason":"NO_FORWARD_OBSTACLE"}
    runway=min(min(forward),max(Decimal("0"),Decimal(".85")*adr-travelled)); r=runway/one_r
    valid=runway>0 and r>=2
    return {"valid":valid,"distance":format(runway,"f"),"r_available":format(r,"f"),
            "reason":None if valid else "INSUFFICIENT_RUNWAY"}
