import hashlib,json,uuid
from datetime import datetime,timezone
from core.database import connect
from core.journal import append_event
DEFAULT_PARAMETERS={'min_signal_score':75,'max_positions':2,'max_risk_per_trade_pct':0.50,'max_participation_pct':2.0,'paper_only':True}
def canonical_hash(p):return hashlib.sha256(json.dumps(p,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def register_experiment(hypothesis,parameters,period,count):
 if not hypothesis.strip() or count<1:raise ValueError('Hypothesis and positive experiment count required')
 eid='EXP-'+uuid.uuid4().hex[:12].upper(); now=datetime.now(timezone.utc).isoformat()
 with connect() as db:db.execute('INSERT INTO experiments VALUES(?,?,?,?,?,?,?,?)',(eid,'21.9.0',hypothesis,json.dumps(parameters,sort_keys=True),period,count,'PROPOSED',now))
 append_event('EXPERIMENT_REGISTERED',{'experiment_id':eid,'config_hash':canonical_hash(parameters)})
 return {'experiment_id':eid,'status':'PROPOSED','configuration_hash':canonical_hash(parameters)}
def list_experiments():
 with connect() as db:return [dict(r) for r in db.execute('SELECT * FROM experiments ORDER BY created_at DESC')]


def register_hypothesis(*, hypothesis, reason, expected_improvement, parameters,
                        development_period, experiment_count, failure_conditions,
                        acceptance_criteria, rejection_criteria, strategy_version):
    """Persist a v21.9 hypothesis in the dedicated append-only research registry."""
    from research_governance.registry import register
    with connect() as db:
        result=register(db,hypothesis=hypothesis,reason=reason,
            expected_improvement=expected_improvement,parameters=parameters,
            development_period=development_period,experiment_count=experiment_count,
            failure_conditions=failure_conditions,acceptance_criteria=acceptance_criteria,
            rejection_criteria=rejection_criteria,strategy_version=strategy_version)
        db.commit()
    append_event("V219_HYPOTHESIS_REGISTERED",result)
    return result

def decide_hypothesis(*, experiment_id, decision, reviewer, evidence, note=""):
    """Record a reviewer-attributed decision and evidence hash.

    This records an assertion; it does not authenticate reviewer independence.
    Release approval still requires separately verified independent evidence.
    """
    from research_governance.registry import decide
    with connect() as db:
        decide(db,experiment_id=experiment_id,decision=decision,
               reviewer=reviewer,evidence=evidence,note=note)
        db.commit()
    append_event("V219_RESEARCH_DECISION",{"experiment_id":experiment_id,
        "decision":decision.upper(),"reviewer":reviewer})
    return {"experiment_id":experiment_id,"decision":decision.upper(),
            "reviewer":reviewer,"evidence_recorded":True,
            "independence_verified":False}

def list_hypotheses():
    from research_governance.registry import initialize
    with connect() as db:
        initialize(db)
        rows=db.execute("SELECT * FROM research_experiments ORDER BY created_at DESC").fetchall()
        return [dict(row) for row in rows]
