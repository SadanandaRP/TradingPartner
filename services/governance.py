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
