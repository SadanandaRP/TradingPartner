"""Historical portfolio correlation and tail-loss stress from aligned daily returns."""
from decimal import Decimal
from services.strategy_engine import dec

def historical_portfolio_stress(returns_by_symbol,weights,*,minimum_observations=60):
    if (isinstance(minimum_observations,bool) or not isinstance(minimum_observations,int)
            or minimum_observations<2):
        raise ValueError("minimum_observations must be an integer >= 2")
    symbols=sorted(set(returns_by_symbol)&set(weights))
    if len(symbols)<2:return {"status":"INSUFFICIENT_SYMBOLS","minimum_symbols":2}
    lengths={len(returns_by_symbol[s]) for s in symbols}
    if len(lengths)!=1 or next(iter(lengths))<minimum_observations:
        return {"status":"INSUFFICIENT_HISTORY","minimum_observations":minimum_observations}
    series={s:[dec(x) for x in returns_by_symbol[s]] for s in symbols}
    w={s:dec(weights[s]) for s in symbols}
    if any(not value.is_finite() for rows in series.values() for value in rows):
        raise ValueError("portfolio returns must be finite")
    if any(not value.is_finite() or value<0 for value in w.values()):
        raise ValueError("portfolio weights must be finite and non-negative")
    total=sum(w.values(),Decimal(0))
    if not total.is_finite() or total<=0:raise ValueError("portfolio weights must sum to a positive value")
    w={s:v/total for s,v in w.items()}
    n=next(iter(lengths));portfolio=[sum((w[s]*series[s][i] for s in symbols),Decimal(0)) for i in range(n)]
    ordered=sorted(portfolio)
    var99=ordered[max(0,int(n*Decimal(".01"))-1)]
    var975=ordered[max(0,int(n*Decimal(".025"))-1)]
    tail=[x for x in ordered if x<=var975]
    es=sum(tail,Decimal(0))/len(tail)
    corr={}
    for a in symbols:
        corr[a]={}
        ma=sum(series[a],Decimal(0))/n
        for b in symbols:
            mb=sum(series[b],Decimal(0))/n
            cov=sum(((series[a][i]-ma)*(series[b][i]-mb) for i in range(n)),Decimal(0))
            va=sum(((x-ma)**2 for x in series[a]),Decimal(0))
            vb=sum(((x-mb)**2 for x in series[b]),Decimal(0))
            corr[a][b]=str(cov/(va*vb).sqrt()) if va and vb else None
    return {"status":"HISTORICAL_STRESS_ONLY","observations":n,"symbols":symbols,
      "normalized_weights":{s:str(w[s]) for s in symbols},
      "historical_var_99_pct":str(var99*100),
      "historical_var_97_5_pct":str(var975*100),
      "historical_expected_shortfall_97_5_pct":str(es*100),
      "worst_observed_day_pct":str(ordered[0]*100),
      "correlation_matrix":corr,
      "warning":"Historical simulation assumes the supplied returns are point-in-time, aligned and representative. No future protection or release approval is implied."}
