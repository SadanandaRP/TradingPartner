"""Portfolio concentration and pairwise directional-correlation guard."""
from decimal import Decimal,InvalidOperation

def _d(value,name):
    try:result=Decimal(str(value))
    except (InvalidOperation,TypeError,ValueError):raise ValueError(f"{name} must be a finite decimal")
    if not result.is_finite():raise ValueError(f"{name} must be a finite decimal")
    return result

def _pair(matrix,a,b):
    row=matrix.get(a,{})
    value=row.get(b) if isinstance(row,dict) else None
    if value is None:
        row=matrix.get(b,{})
        value=row.get(a) if isinstance(row,dict) else None
    return value

def assess_concentration(positions,*,portfolio_equity=None,max_sector_fraction="0.35",
                         max_single_symbol_fraction="0.20",max_direction_fraction="0.70",
                         max_correlated_pair_fraction="0.65",correlation_matrix=None):
    """Measure gross notionals against account equity when supplied.

    Without portfolio_equity, the legacy gross-exposure denominator is retained
    for standalone diagnostics. Live entry approval must supply account equity.
    """
    caps={"sector":_d(max_sector_fraction,"max_sector_fraction"),
      "symbol":_d(max_single_symbol_fraction,"max_single_symbol_fraction"),
      "direction":_d(max_direction_fraction,"max_direction_fraction"),
      "correlation":_d(max_correlated_pair_fraction,"max_correlated_pair_fraction")}
    if any(v<=0 or v>1 for v in caps.values()):raise ValueError("Concentration caps must be in (0,1]")
    rows=list(positions)
    if not rows:return {"status":"INSUFFICIENT_EXPOSURE","entries_allowed":False,"violations":["empty_portfolio"]}
    total=Decimal(0);sectors={};symbols={};directions={};violations=[]
    for p in rows:
        value=_d(p["notional"],"notional")
        if value<=0:raise ValueError("Position notional must be positive")
        symbol=str(p["symbol"]);sector=str(p.get("sector") or "UNKNOWN");side=str(p["side"]).upper()
        if side not in {"LONG","SHORT"}:raise ValueError("side must be LONG or SHORT")
        total+=value
        sectors[sector]=sectors.get(sector,Decimal(0))+value
        symbols[symbol]=symbols.get(symbol,Decimal(0))+value
        directions[side]=directions.get(side,Decimal(0))+value
    if total<=0:return {"status":"INSUFFICIENT_EXPOSURE","entries_allowed":False,"violations":["non_positive_total"]}
    denominator=_d(portfolio_equity,"portfolio_equity") if portfolio_equity is not None else total
    if denominator<=0:raise ValueError("portfolio_equity must be positive")
    for key,values in (("sector",sectors),("symbol",symbols),("direction",directions)):
        for name,value in values.items():
            if value/denominator>caps[key]:violations.append(f"{key}:{name}")
    matrix=correlation_matrix or {};pair_results=[]
    for i,p in enumerate(rows):
        for other in rows[i+1:]:
            a,b=str(p["symbol"]),str(other["symbol"]);raw=_pair(matrix,a,b)
            if raw is None:raw=p.get("pairwise_correlations",{}).get(b)
            if raw is None:
                violations.append(f"correlation_data_missing:{a}:{b}")
                pair_results.append({"symbols":[a,b],"status":"MISSING"})
                continue
            if isinstance(raw,dict):
                c60=_d(raw.get("corr_60d"),"corr_60d");c15=_d(raw.get("corr_15m"),"corr_15m")
                adjusted60=c60 if p["side"]==other["side"] else -c60
                adjusted15=c15 if p["side"]==other["side"] else -c15
                adjusted=max(adjusted60,Decimal(".7")*adjusted60+Decimal(".3")*adjusted15)
            else:adjusted=_d(raw,"adjusted_signed_correlation")
            if abs(adjusted)>1:raise ValueError("Correlation must be within [-1,1]")
            passed=adjusted<=caps["correlation"]
            if not passed:violations.append(f"correlation:{a}:{b}")
            pair_results.append({"symbols":[a,b],"adjusted_correlation":str(adjusted),
              "limit":str(caps["correlation"]),"status":"PASS" if passed else "FAIL"})
    return {"status":"FAIL" if violations else "PASS","entries_allowed":not violations,
      "total_notional":str(total),"denominator":str(denominator),
      "denominator_basis":"PORTFOLIO_EQUITY" if portfolio_equity is not None else "GROSS_EXPOSURE_LEGACY",
      "sector_fractions":{k:str(v/denominator) for k,v in sectors.items()},
      "symbol_fractions":{k:str(v/denominator) for k,v in symbols.items()},
      "direction_fractions":{k:str(v/denominator) for k,v in directions.items()},
      "correlation_pairs":pair_results,"violations":sorted(set(violations))}
