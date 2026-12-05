from services.walk_forward import chronological_validation

def test_walk_forward_requires_sufficient_history():
    rows=[{"timestamp":i,"r_multiple":"1"} for i in range(30)]
    assert chronological_validation(rows)["status"]=="INSUFFICIENT_SAMPLE"

def test_walk_forward_keeps_locked_tail_separate():
    rows=[{"timestamp":i,"r_multiple":"1" if i%2 else "-.5"} for i in range(150)]
    result=chronological_validation(rows,folds=3,holdout_fraction=".20",embargo_trades=2)
    assert result["status"]=="CHRONOLOGICAL_RESEARCH_ONLY"
    assert result["locked_holdout_trades"]==30
