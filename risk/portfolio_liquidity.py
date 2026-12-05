"""Conservative whole-portfolio liquidation capacity checks for PAPER/RESEARCH."""
from __future__ import annotations
from decimal import Decimal

def D(x):
    if isinstance(x,float): raise ValueError("Use decimal strings, not floats")
    return Decimal(str(x))

def portfolio_liquidity_check(positions, *, stressed_spread_bps: str,
                               participation_cap: str="0.02",
                               max_liquidation_minutes: str="30",
                               max_slippage_bps: str="50") -> dict:
    """positions contain symbol, side, quantity, bid/ask depth quantity and 5m volume.
    Depth/volume are observed inputs; missing values fail closed."""
    spread=D(stressed_spread_bps); cap=D(participation_cap)
    if spread<0 or not (0<cap<=1): raise ValueError("Invalid stress configuration")
    results=[]; total_minutes=Decimal(0); failed=[]
    for p in positions:
        symbol=str(p["symbol"]); qty=int(p["quantity"])
        depth=p.get("exit_depth_quantity"); volume=p.get("observed_5m_volume")
        if qty<=0 or depth is None or volume is None:
            failed.append(symbol); results.append({"symbol":symbol,"status":"INSUFFICIENT_LIQUIDITY_DATA"}); continue
        depth=int(depth); volume=D(volume)
        if depth<0 or volume<=0:
            failed.append(symbol); results.append({"symbol":symbol,"status":"INVALID_LIQUIDITY_DATA"}); continue
        executable=min(qty,depth)
        if executable<=0:
            failed.append(symbol); results.append({"symbol":symbol,"status":"NO_EXECUTABLE_DEPTH"}); continue
        per_5m=max(Decimal(1),volume*cap)
        bars=(Decimal(qty)/per_5m)
        minutes=bars*Decimal(5); total_minutes=max(total_minutes,minutes)
        # Conservative linear impact proxy; must be calibrated against observed fills before release.
        impact=spread+Decimal(qty)/max(Decimal(1),volume)*Decimal(10000)
        status="PASS" if executable==qty and minutes<=D(max_liquidation_minutes) and impact<=D(max_slippage_bps) else "FAIL"
        if status!="PASS": failed.append(symbol)
        results.append({"symbol":symbol,"executable_exit_quantity":executable,
          "required_quantity":qty,"estimated_liquidation_minutes":str(minutes),
          "stressed_slippage_bps_proxy":str(impact),"status":status})
    return {"status":"FAIL" if failed else "PASS","entries_allowed":not failed,
      "portfolio_liquidation_minutes":str(total_minutes),"positions":results,
      "failed_symbols":sorted(set(failed)),
      "warning":"Impact is a conservative uncalibrated proxy, not a validated market-impact model."}
