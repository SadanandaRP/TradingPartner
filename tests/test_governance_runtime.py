from types import SimpleNamespace
import pytest
import core.database as database
from core.database import initialize_database
from services.governance import register_hypothesis, decide_hypothesis, list_hypotheses

@pytest.fixture
def isolated_db(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"governance.db")))
    initialize_database()

def fields():
    return dict(hypothesis="Momentum persistence improves net expectancy",
      reason="Observed in development sample",expected_improvement="0.05R",
      parameters={"ema":20,"threshold":75},development_period="2024-01-01/2025-12-31",
      experiment_count=1,failure_conditions="PF below 1.0",
      acceptance_criteria="PF above 1.2",rejection_criteria="Negative expectancy",
      strategy_version="21.9.1")

def test_hypothesis_registry_persists_canonical_hash_and_never_touches_holdout(isolated_db):
    created=register_hypothesis(**fields())
    row=next(x for x in list_hypotheses() if x["experiment_id"]==created["experiment_id"])
    assert row["configuration_hash"]==created["configuration_hash"]
    assert row["holdout_touched"]==0
    assert row["status"]=="PROPOSED"

def test_research_decision_requires_reviewer_and_evidence(isolated_db):
    created=register_hypothesis(**fields())
    with pytest.raises(ValueError):
        decide_hypothesis(experiment_id=created["experiment_id"],decision="ACCEPTED",
                          reviewer="",evidence={})
    decision=decide_hypothesis(experiment_id=created["experiment_id"],decision="REJECTED",
                               reviewer="reviewer-1",evidence={"report_sha256":"abc"})
    assert decision["evidence_recorded"] is True
    assert decision["independence_verified"] is False
    assert next(x for x in list_hypotheses() if x["experiment_id"]==created["experiment_id"])["status"]=="REJECTED"
