"""Portfolio concentration guard across sector, symbol, direction and correlation."""
from decimal import Decimal

def assess_concentration(positions, *, max_sector_fraction="0.35",
                         max_single_symbol_fraction="0.20",
                         max_direction_fraction="0.70",
                         max_correlated_pair_fraction="0.65"):
    sector_cap=Decimal(max_sector_fraction); symbol_cap=Decimal(max_single_symbol_fraction)
    direction_cap=Decimal(max_direction_fraction); corr_cap=Decimal(max_correlated_pair_fraction)
    rows=list(positions); total=sum((Decimal(str(p["notional"])) for p in rows),Decimal(0))
    if total<=0: return {"status":"INSUFFICIENT_EXPOSURE","entries_allowed":False,"violations":["non_positive_total"]}
    sectors={}; symbols={}; directions={}; violations=[]
    for p in rows:
        value=Decimal(str(p["notional"])); sectors[p["sector"]]=sectors.get(p["sector"],Decimal(0))+value
        symbols[p["symbol"]]=symbols.get(p["symbol"],Decimal(0))+value
        directions[p["side"]]=directions.get(p["side"],Decimal(0))+value
    for k,v in sectors.items():
        if v/total>sector_cap: violations.append(f"sector:{k}")
    for k,v in symbols.items():
        if v/total>symbol_cap: violations.append(f"symbol:{k}")
    for k,v in directions.items():
        if v/total>direction_cap: violations.append(f"direction:{k}")
    # Correlation input must be an approved signed adjusted correlation, not inferred here.
    for p in rows:
        for other in rows:
            if p["symbol"]<other["symbol"] and p.get("adjusted_signed_correlation") is not None:
                if abs(Decimal(str(p["adjusted_signed_correlation"])))>corr_cap:
                    violations.append(f"correlation:{p['symbol']}:{other['symbol']}")
    return {"status":"FAIL" if violations else "PASS","entries_allowed":not violations,
      "total_notional":str(total),"sector_fractions":{k:str(v/total) for k,v in sectors.items()},
      "symbol_fractions":{k:str(v/total) for k,v in symbols.items()},
      "direction_fractions":{k:str(v/total) for k,v in directions.items()},
      "violations":sorted(set(violations))}
