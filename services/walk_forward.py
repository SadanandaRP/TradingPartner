"""Chronological fixed-strategy validation folds and untouched-tail holdout metrics."""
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
    WALK_FORWARD_MIN_FOLDS, WALK_FORWARD_MAX_FOLDS,
    WALK_FORWARD_MINIMUM_TRADES_PER_FOLD, WALK_FORWARD_MINIMUM_HOLDOUT_TRADES,
    WALK_FORWARD_FOLD_BOOTSTRAP_SAMPLES, WALK_FORWARD_HOLDOUT_BOOTSTRAP_SAMPLES,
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
    if folds<WALK_FORWARD_MIN_FOLDS or folds>WALK_FORWARD_MAX_FOLDS or embargo_trades<0:
        raise ValueError(f"folds must be {WALK_FORWARD_MIN_FOLDS}..{WALK_FORWARD_MAX_FOLDS} and embargo_trades cannot be negative")
    fraction=dec(holdout_fraction)
    if not MINIMUM_HOLDOUT_FRACTION<=fraction<=MAXIMUM_HOLDOUT_FRACTION:
        raise ValueError(f"holdout_fraction must be between {MINIMUM_HOLDOUT_FRACTION} and {MAXIMUM_HOLDOUT_FRACTION}")
    normalized=[]
    entry_coverage=0
    for row in trades:
        if "timestamp" not in row:raise ValueError("Every trade requires a valid timestamp")
        exit_time=_epoch(row)
        if row.get("entry_timestamp") is not None:
            entry_time=_epoch({"timestamp":row["entry_timestamp"]})
            if entry_time>exit_time:
                raise ValueError("Trade entry timestamp must not follow its exit")
            entry_coverage+=1
        normalized.append((exit_time,row))
    normalized.sort(key=lambda item:item[0])
    rows=[row for _,row in normalized]

    # Trades exited on the same 5m bar share one information timestamp.
    # Keep each timestamp group wholly on one side of every fold/holdout
    # boundary; splitting tied trades by row count creates artificial
    # train/validation overlap at the same market observation.
    timestamp_groups=[]
    for timestamp,row in normalized:
        if not timestamp_groups or timestamp_groups[-1][0] != timestamp:
            timestamp_groups.append((timestamp,[]))
        timestamp_groups[-1][1].append(row)

    minimum_required = folds * (WALK_FORWARD_MINIMUM_TRADES_PER_FOLD + embargo_trades) + WALK_FORWARD_MINIMUM_HOLDOUT_TRADES
    if len(rows) < minimum_required:
        return {"status":"INSUFFICIENT_SAMPLE","trades":len(rows),"minimum_required":minimum_required}
    holdout_target=max(WALK_FORWARD_MINIMUM_HOLDOUT_TRADES,int(len(rows)*fraction))
    # Reserve extra groups for the embargo so the locked sample can still
    # meet the requested size after the boundary is removed.
    holdout_raw_target=holdout_target+embargo_trades
    holdout_group_start=len(timestamp_groups)
    holdout_count=0
    while holdout_group_start>0 and holdout_count<holdout_raw_target:
        holdout_group_start-=1
        holdout_count+=len(timestamp_groups[holdout_group_start][1])
    development_groups=timestamp_groups[:holdout_group_start]
    holdout_groups=timestamp_groups[holdout_group_start:]
    development=[row for _,group in development_groups for row in group]
    holdout=[row for _,group in holdout_groups for row in group]
    if len(development)<folds*(WALK_FORWARD_MINIMUM_TRADES_PER_FOLD+embargo_trades) or len(holdout)<WALK_FORWARD_MINIMUM_HOLDOUT_TRADES:
        return {"status":"INSUFFICIENT_DEVELOPMENT_SAMPLE","trades":len(rows),
                "development_trades":len(development),"holdout_trades":len(holdout)}
    if len(development_groups)<folds:
        return {"status":"INSUFFICIENT_CHRONOLOGICAL_GROUPS","trades":len(rows),
                "unique_timestamps":len(timestamp_groups),"folds_required":folds}

    # Divide contiguous timestamp groups into approximately equal trade-count
    # folds without ever cutting through a tied timestamp.
    fold_groups=[]
    remaining_groups=list(development_groups)
    remaining_trades=len(development)
    for fold_index in range(folds):
        folds_left=folds-fold_index
        if folds_left==1:
            selected=remaining_groups
        else:
            target=max(1,remaining_trades//folds_left)
            selected=[]
            selected_count=0
            max_take=len(remaining_groups)-(folds_left-1)
            for group in remaining_groups[:max_take]:
                selected.append(group)
                selected_count+=len(group[1])
                if selected_count>=target:
                    break
        if not selected:
            return {"status":"INSUFFICIENT_CHRONOLOGICAL_GROUPS","trades":len(rows),
                    "unique_timestamps":len(timestamp_groups),"folds_required":folds}
        fold_groups.append(selected)
        selected_ids=len(selected)
        selected_trades=sum(len(group[1]) for group in selected)
        remaining_groups=remaining_groups[selected_ids:]
        remaining_trades-=selected_trades

    def purge_overlapping(groups, boundary):
        kept, purged = [], 0
        for stamp, group in groups:
            overlaps = boundary is not None and any(
                row.get("entry_timestamp") is not None
                and _epoch({"timestamp":row["entry_timestamp"]}) <= boundary
                for row in group
            )
            if overlaps:
                purged += len(group)
            else:
                kept.append((stamp, group))
        return kept, purged

    results=[]
    for i,groups in enumerate(fold_groups):
        # Embargo whole prior timestamp groups, never a subset of trades that
        # share the same timestamp.
        skipped_groups=[]
        skipped_trades=0
        while groups and skipped_trades<embargo_trades:
            skipped=groups.pop(0)
            skipped_groups.append(skipped)
            skipped_trades+=len(skipped[1])
        prior_boundary = fold_groups[i-1][-1][0] if i else None
        if skipped_groups:
            prior_boundary = max(prior_boundary, skipped_groups[-1][0]) if prior_boundary is not None else skipped_groups[-1][0]
        groups, purged_trades = purge_overlapping(groups, prior_boundary)
        sample=[row for _,group in groups for row in group]
        if len(sample)<WALK_FORWARD_MINIMUM_TRADES_PER_FOLD:
            return {"status":"INSUFFICIENT_FOLD_SAMPLE","trades":len(rows),
                    "fold":i+1,"validation_trades":len(sample),"minimum_required":WALK_FORWARD_MINIMUM_TRADES_PER_FOLD}
        # Report the actual post-embargo sample boundary, not the original
        # fold window whose first timestamp groups may have been embargoed.
        metrics=validate_outcomes([x["r_multiple"] for x in sample],bootstrap_samples=WALK_FORWARD_FOLD_BOOTSTRAP_SAMPLES)
        results.append({"fold":i+1,"validation_start":_date(sample[0]),
          "validation_end":_date(sample[-1]),"embargo_trades_requested":embargo_trades,
          "embargo_trades_applied":skipped_trades,
          "embargo_timestamp_groups":len(skipped_groups),
          "overlap_purged_trades":purged_trades,"validation_trades":len(sample),
          "metrics":metrics})
    holdout_groups, holdout_purged = purge_overlapping(holdout_groups, development_groups[-1][0])
    holdout_embargo_groups=[]
    holdout_embargo_count=0
    while holdout_groups and holdout_embargo_count<embargo_trades:
        group=holdout_groups.pop(0)
        holdout_embargo_groups.append(group)
        holdout_embargo_count+=len(group[1])
    if holdout_embargo_groups:
        holdout_groups, embargo_overlap_purged = purge_overlapping(
            holdout_groups, holdout_embargo_groups[-1][0]
        )
        holdout_purged += embargo_overlap_purged
    holdout=[row for _,group in holdout_groups for row in group]
    if len(holdout)<WALK_FORWARD_MINIMUM_HOLDOUT_TRADES:
        return {"status":"INSUFFICIENT_PURGED_HOLDOUT_SAMPLE","trades":len(rows),
                "holdout_trades":len(holdout),"holdout_overlap_purged_trades":holdout_purged,
                "holdout_embargo_trades_applied":holdout_embargo_count}
    locked=validate_outcomes([x["r_multiple"] for x in holdout],bootstrap_samples=WALK_FORWARD_HOLDOUT_BOOTSTRAP_SAMPLES)
    return {"status":"CHRONOLOGICAL_RESEARCH_ONLY","total_trades":len(rows),
      "development_trades":len(development),"locked_holdout_trades":len(holdout),
      "holdout_start":_date(holdout[0]),"holdout_end":_date(holdout[-1]),
      "development_timestamp_groups":len(development_groups),
      "holdout_timestamp_groups":len(holdout_groups),
      "same_timestamp_groups_kept_intact":True,
      "holdout_overlap_purged_trades":holdout_purged,
      "holdout_embargo_trades_requested":embargo_trades,
      "holdout_embargo_trades_applied":holdout_embargo_count,
      "holdout_embargo_timestamp_groups":len(holdout_embargo_groups),
      "overlap_purge_status":"COMPLETE" if entry_coverage==len(rows) else "INCOMPLETE_ENTRY_TIMESTAMPS",
      "entry_timestamp_coverage":entry_coverage,
      "folds":results,"locked_holdout":locked,
      "warning":"Fixed-strategy chronological timestamp-group slices only; no per-fold parameter re-optimisation is performed. Trades sharing an exit timestamp remain together. Groups with known entry times overlapping the preceding fold are purged; missing entry times prevent a complete overlap check. This does not prove stationarity or satisfy independent release evidence."}
