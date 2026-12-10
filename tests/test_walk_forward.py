from datetime import datetime
from zoneinfo import ZoneInfo
from services.walk_forward import chronological_validation

IST=ZoneInfo("Asia/Kolkata")
BASE=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())

def test_walk_forward_requires_sufficient_history():
    rows=[{"timestamp":BASE+i*300,"r_multiple":"1"} for i in range(30)]
    assert chronological_validation(rows)["status"]=="INSUFFICIENT_SAMPLE"

def test_walk_forward_keeps_locked_tail_separate():
    rows=[{"timestamp":BASE+i*300,"r_multiple":"1" if i%2 else "-.5"} for i in range(150)]
    result=chronological_validation(rows,folds=3,holdout_fraction=".20",embargo_trades=2)
    assert result["status"]=="CHRONOLOGICAL_RESEARCH_ONLY"
    assert result["locked_holdout_trades"]==30

def test_walk_forward_accepts_iso_timestamps_and_orders_by_instant():
    rows=[{"timestamp":"2026-12-07T04:20:00Z","r_multiple":"1"},
          {"timestamp":"2026-12-07T09:15:00+05:30","r_multiple":"-.5"}]
    result=chronological_validation(rows)
    assert result["status"]=="INSUFFICIENT_SAMPLE"

def test_walk_forward_rejects_naive_iso_timestamp():
    import pytest
    rows=[{"timestamp":"2026-12-07T09:15:00","r_multiple":"1"}]
    with pytest.raises(ValueError,match="naive timestamp"):
        chronological_validation(rows)
