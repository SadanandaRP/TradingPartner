import hashlib,json,uuid
from datetime import datetime,timezone
from core.database import connect
GENESIS='0'*64
def append_event(event_type,payload):
 body=json.dumps(payload,sort_keys=True,separators=(',',':'),default=str)
 with connect() as db:
  db.execute('BEGIN IMMEDIATE'); row=db.execute('SELECT entry_hash FROM journal ORDER BY seq DESC LIMIT 1').fetchone(); prev=row['entry_hash'] if row else GENESIS; created=datetime.now(timezone.utc).isoformat(); eid=str(uuid.uuid4()); digest=hashlib.sha256('|'.join((eid,event_type,body,prev,created)).encode()).hexdigest(); db.execute('INSERT INTO journal(event_id,event_type,payload,previous_hash,entry_hash,created_at) VALUES(?,?,?,?,?,?)',(eid,event_type,body,prev,digest,created)); db.commit()
 return {'event_id':eid,'entry_hash':digest,'previous_hash':prev,'created_at':created}
def verify_chain():
 with connect() as db: rows=db.execute('SELECT * FROM journal ORDER BY seq').fetchall()
 prev=GENESIS
 for row in rows:
  digest=hashlib.sha256('|'.join((row['event_id'],row['event_type'],row['payload'],prev,row['created_at'])).encode()).hexdigest()
  if row['previous_hash']!=prev or row['entry_hash']!=digest:return {'valid':False,'checked':row['seq']}
  prev=digest
 return {'valid':True,'checked':len(rows),'head':prev}
