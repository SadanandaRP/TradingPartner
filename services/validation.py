"""Trade-outcome validation metrics; deterministic bootstrap, no hidden assumptions."""
from decimal import Decimal
import random
from services.strategy_engine import dec

def validate_outcomes(r_multiples,*,bootstrap_samples=5000,seed=1729):
    values=[dec(x) for x in r_multiples]
    if len(values)<30:
        return {"status":"INSUFFICIENT_SAMPLE","trades":len(values),"minimum_required":30}
    wins=[x for x in values if x>0];losses=[x for x in values if x<0]
    avg=sum(values,Decimal(0))/len(values)
    win_rate=Decimal(len(wins))/len(values)*100
    gross_win=sum(wins,Decimal(0));gross_loss=-sum(losses,Decimal(0))
    ordered=sorted(values)
    var_index=max(0,int(len(ordered)*Decimal(".025"))-1)
    var=ordered[var_index]
    tail=[x for x in ordered if x<=var]
    es=sum(tail,Decimal(0))/len(tail) if tail else var
    rng=random.Random(seed);means=[]
    for _ in range(bootstrap_samples):
        sample=[values[rng.randrange(len(values))] for _ in values]
        means.append(float(sum(sample,Decimal(0))/len(sample)))
    means.sort()
    low=means[int(.025*len(means))];high=means[min(len(means)-1,int(.975*len(means)))]
    ruin=0
    for _ in range(bootstrap_samples):
        capital=Decimal(1)
        for _step in range(250):
            r=values[rng.randrange(len(values))]
            capital*=max(Decimal("0.000001"),Decimal(1)+r*Decimal(".005"))
            if capital<Decimal(".10"):
                ruin+=1;break
    return {"status":"RESEARCH_METRICS_ONLY","trades":len(values),"win_rate_pct":str(win_rate),
      "expectancy_r":str(avg),"profit_factor":str(gross_win/gross_loss if gross_loss else Decimal("Infinity") if gross_win else Decimal(0)),
      "historical_var_97_5_r":str(var),"historical_expected_shortfall_97_5_r":str(es),
      "bootstrap_expectancy_95pct":[str(low),str(high)],
      "simulated_250_trade_ruin_probability_pct":str(Decimal(ruin)/bootstrap_samples*100),
      "bootstrap_samples":bootstrap_samples,"seed":seed,
      "warning":"Bootstrap resamples assume IID outcomes and do not model serial dependence, regime shifts, gaps, slippage uncertainty or correlated positions. Not a release gate pass."}
