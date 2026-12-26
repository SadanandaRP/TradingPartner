"""Chronological walk-forward and untouched-tail holdout metrics for timestamped trades."""
from datetime import datetime,timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
from core.time_utils import normalize_epoch_seconds,parse_utc_datetime
from services.strategy_engine import dec
from services.validation import validate_outcomes
from services.historical_replay_policy import (
    WALK_FORWARD_FOLDS,
    WALK_FORWARD_HOLDOUT_FRACTION,
    WALK_FORWARD_EMBARGO_TRADES,
    MINIMUM_HOLDOUT_FRACTION,
    MAXIMUM_HOLDOUT_FRACTION,
)

IST=ZoneInfo("Asia/Kolkata")

def _epoch(row):
    value=row.get("timestamp")
    if isinstance(value,(int,float)) or (isinstance(value,str) and value.strip().replace(".","",1).isdigit()):
        return normalize_epoch_seconds(value)
    return parse_utc_datetime(value,naive_timezone=None).timestamp()

def _date(row):
    return datetime.fromtimestamp(_epoch(row),timezone.utc).astimezone(IST).date().isoformat()

def chronological_validation(trades,*,folds=WALK_FORWARD_FOLDS,
                             holdout_fraction=str(WALK_FORWARD_HOLDOUT_FRACTION),
                             embargo_trades=WALK_FORWARD_EMBARGO_TRADES):
    if folds<2 or folds>5 or embargo_trades<0:
        raise ValueError("folds must be 2..5 and embargo_trades cannot be negative")
    fraction=dec(holdout_fraction)
    if not MINIMUM_HOLDOUT_FRACTION<=fraction<=MAXIMUM_HOLDOUT_FRACTION:
        raise ValueError("holdout_fraction must be between 0.10 and 0.40")
    normalized=[]
    for row in trades:
        if "timestamp" not in row:raise ValueError("Every trade requires a valid timestamp")
        normalized.append((_epoch(row),row))
    rows=[row for _,row in sorted(normalized,key=lambda item:item[0])]
    if len(rows)<60:return {"status":"INSUFFICIENT_SAMPLE","trades":len(rows),"minimum_required":60}
    holdout_n=max(30,int(len(rows)*fraction))
    if holdout_n>=len(rows):return {"status":"INSUFFICIENT_DEVELOPMENT_SAMPLE","trades":len(rows)}
    development=rows[:-holdout_n];holdout=rows[-holdout_n:]
    if len(development)<folds*30:return {"status":"INSUFFICIENT_DEVELOPMENT_SAMPLE","trades":len(rows)}
    fold_size=len(development)//folds;results=[]
    for i in range(folds):
        start=i*fold_size;end=(i+1)*fold_size if i<folds-1 else len(development)
        sample=development[min(end,start+embargo_trades):end]
        metrics=validate_outcomes([x["r_multiple"] for x in sample],bootstrap_samples=500)
        results.append({"fold":i+1,"development_start":_date(development[start]),
          "validation_end":_date(development[end-1]),"embargo_trades":embargo_trades,
          "metrics":metrics})
    locked=validate_outcomes([x["r_multiple"] for x in holdout],bootstrap_samples=1000)
    return {"status":"CHRONOLOGICAL_RESEARCH_ONLY","total_trades":len(rows),
      "development_trades":len(development),"locked_holdout_trades":len(holdout),
      "folds":results,"locked_holdout":locked,
      "warning":"Chronological slices only; timestamps are normalized to UTC and reported in IST. This does not purge overlapping labels, tune parameters, prove stationarity or satisfy independent release evidence."}
