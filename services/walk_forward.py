"""Chronological walk-forward and untouched-tail holdout metrics for timestamped trades."""
from collections import defaultdict
from datetime import datetime,timezone
from decimal import Decimal
from services.strategy_engine import dec
from services.validation import validate_outcomes

def _date(row):
    ts=row.get("timestamp")
    if isinstance(ts,str) and len(ts)>=10:return ts[:10]
    return datetime.fromtimestamp(int(ts),timezone.utc).date().isoformat()

def chronological_validation(trades,*,folds=3,holdout_fraction=".20",embargo_trades=5):
    rows=sorted(trades,key=lambda x:(0,int(x["timestamp"])) if str(x["timestamp"]).isdigit() else (1,str(x["timestamp"])))
    if len(rows)<60:return {"status":"INSUFFICIENT_SAMPLE","trades":len(rows),"minimum_required":60}
    holdout_n=max(30,int(len(rows)*dec(holdout_fraction)))
    development=rows[:-holdout_n];holdout=rows[-holdout_n:]
    if len(development)<folds*30:return {"status":"INSUFFICIENT_DEVELOPMENT_SAMPLE","trades":len(rows)}
    fold_size=len(development)//folds;results=[]
    for i in range(folds):
        start=i*fold_size;end=(i+1)*fold_size if i<folds-1 else len(development)
        # Purge an embargo window at each boundary to reduce adjacent-trade leakage.
        sample=development[start+embargo_trades:end]
        metrics=validate_outcomes([x["r_multiple"] for x in sample],bootstrap_samples=500)
        results.append({"fold":i+1,"development_start":_date(development[start]),
          "validation_end":_date(development[end-1]),"embargo_trades":embargo_trades,
          "metrics":metrics})
    locked=validate_outcomes([x["r_multiple"] for x in holdout],bootstrap_samples=1000)
    return {"status":"CHRONOLOGICAL_RESEARCH_ONLY","total_trades":len(rows),
      "development_trades":len(development),"locked_holdout_trades":len(holdout),
      "folds":results,"locked_holdout":locked,
      "warning":"This reports chronological slices only. It does not purge overlapping labels, tune parameters, prove stationarity or satisfy the independent release-evidence gate."}
