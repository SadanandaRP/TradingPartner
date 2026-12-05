"""Conservative whole-portfolio liquidation capacity checks for PAPER/RESEARCH."""
from __future__ import annotations
from decimal import Decimal,InvalidOperation

def D(x):
    if isinstance(x,(float,bool)):raise ValueError("Use decimal strings, not floats or booleans")
    try:value=Decimal(str(x))
    except (InvalidOperation,TypeError,ValueError) as exc:raise ValueError("Invalid decimal liquidity input") from exc
    if not value.is_finite():raise ValueError("Liquidity inputs must be finite")
    return value

def portfolio_liquidity_check(positions, *, observed_spread_bps: str,
                               participation_cap: str="0.02",
                               max_liquidation_minutes: str="30",
                               max_slippage_bps: str="50", volume_stress_multiplier: str="0.50",
                               spread_stress_multiplier: str="2.0") -> dict:
    """positions contain symbol, side, quantity, bid/ask depth quantity and 5m volume.
    Depth/volume are observed inputs; missing values fail closed."""
    observed_spread=D(observed_spread_bps);spread_stress=D(spread_stress_multiplier)
    spread=observed_spread*spread_stress;cap=D(participation_cap)
    max_minutes=D(max_liquidation_minutes);max_slippage=D(max_slippage_bps);volume_stress=D(volume_stress_multiplier)
    if spread<0 or not (0<cap<=1) or max_minutes<=0 or max_slippage<0 or not (0<volume_stress<=1) or spread_stress<1:
        raise ValueError("Invalid stress configuration")
    results=[];total_minutes=Decimal(0);failed=[]
    for p in positions:
        symbol=str(p["symbol"]);raw_qty=p["quantity"]
        if isinstance(raw_qty,bool) or not isinstance(raw_qty,int):
            raise ValueError("Position quantity must be an integer")
        qty=raw_qty
        depth=p.get("exit_depth_quantity");volume=p.get("observed_5m_volume")
        if qty<=0 or depth is None or volume is None:
            failed.append(symbol); results.append({"symbol":symbol,"status":"INSUFFICIENT_LIQUIDITY_DATA"}); continue
        if isinstance(depth,bool) or not isinstance(depth,int):
            failed.append(symbol);results.append({"symbol":symbol,"status":"INVALID_LIQUIDITY_DATA"});continue
        volume=D(volume)
        stressed_volume=volume*volume_stress
        if depth<0 or volume<=0 or stressed_volume<=0:
            failed.append(symbol); results.append({"symbol":symbol,"status":"INVALID_LIQUIDITY_DATA"}); continue
        executable=min(qty,depth)
        if executable<=0:
            failed.append(symbol); results.append({"symbol":symbol,"status":"NO_EXECUTABLE_DEPTH"}); continue
        # Never round a sub-share participation allowance up to one share:
        # that would silently violate the configured participation ceiling.
        per_5m=stressed_volume*cap
        if per_5m<1:
            failed.append(symbol)
            results.append({"symbol":symbol,"status":"PARTICIPATION_CAP_BELOW_ONE_SHARE",
                "maximum_shares_per_5m":format(per_5m,"f"),"required_quantity":qty})
            continue
        bars=Decimal(qty)/per_5m
        minutes=bars*Decimal(5); total_minutes=max(total_minutes,minutes)
        # Conservative linear impact proxy; must be calibrated against observed fills before release.
        position_spread=D(p.get("observed_spread_bps",observed_spread_bps))*spread_stress
        if position_spread<0:
            failed.append(symbol);results.append({"symbol":symbol,"status":"INVALID_SPREAD_DATA"});continue
        impact=position_spread+Decimal(qty)/max(Decimal(1),stressed_volume)*Decimal(10000)
        status="PASS" if executable==qty and minutes<=max_minutes and impact<=max_slippage else "FAIL"
        if status!="PASS": failed.append(symbol)
        results.append({"symbol":symbol,"executable_exit_quantity":executable,
          "required_quantity":qty,"observed_5m_volume":str(volume),
          "stressed_5m_volume":format(stressed_volume,"f"),"estimated_liquidation_minutes":format(minutes,"f"),
          "observed_spread_bps":str(p.get("observed_spread_bps",observed_spread_bps)),
          "stressed_spread_bps":format(position_spread,"f"),
          "stressed_slippage_bps_proxy":format(impact,"f"),"status":status})
    return {"status":"FAIL" if failed else "PASS","entries_allowed":not failed,
      "portfolio_liquidation_minutes":str(total_minutes),"positions":results,
      "failed_symbols":sorted(set(failed)),
      "observed_spread_bps":str(observed_spread),"stressed_spread_bps":str(spread),
      "spread_stress_multiplier":str(spread_stress),"volume_stress_multiplier":str(volume_stress),
      "warning":"Impact is a conservative uncalibrated proxy, not a validated market-impact model."}
