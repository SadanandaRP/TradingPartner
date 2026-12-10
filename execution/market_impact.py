"""Conservative depth-aware impact proxy for PAPER/RESEARCH; not exchange-calibrated."""
from decimal import Decimal

def D(x):
    if isinstance(x,float): raise ValueError("Use decimal strings, not floats")
    return Decimal(str(x))

def estimate_market_impact(*, order_qty, visible_depth, spread_bps, volatility_bps,
                           depth_available=True):
    qty=int(order_qty); depth=int(visible_depth) if visible_depth is not None else 0
    spread=D(spread_bps); vol=D(volatility_bps)
    if qty<=0 or spread<0 or vol<0: raise ValueError("Invalid impact inputs")
    if not depth_available or depth<=0:
        return {"status":"DEGRADED","entries_allowed":False,"impact_bps":None,
                "reason":"NO_VERIFIED_DEPTH","assumption":"No fill assumed without depth"}
    participation=D(qty)/D(depth)
    # Convex participation penalty; intentionally conservative and marked uncalibrated.
    impact=spread/2 + vol*participation.sqrt() + spread*participation
    return {"status":"ESTIMATE_ONLY","entries_allowed":False,"impact_bps":str(impact),
            "participation":str(participation),
            "warning":"Uncalibrated proxy. Cannot authorize entries or replace observed executions."}
