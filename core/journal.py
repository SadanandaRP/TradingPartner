import hashlib,json,uuid
from datetime import datetime,timezone
from core.time_utils import require_aware,parse_utc_datetime
from core.database import connect
GENESIS='0'*64

def append_event_in_transaction(db,event_type,payload,*,created_at=None):
 """Append to the hash chain using the caller's already-open SQLite transaction."""
 # Normalize the candidate timestamp before comparing it with the previous row.
 # Previously, an uninitialized local variable was referenced on every append
 # after the first journal row, preventing subsequent audit-event writes.
 if created_at is None:
  created=datetime.now(timezone.utc).isoformat()
 elif isinstance(created_at,datetime):
  created=require_aware(created_at,field="created_at").astimezone(timezone.utc).isoformat()
 else:
  created=parse_utc_datetime(created_at,naive_timezone=None).isoformat()
 body=json.dumps(payload,sort_keys=True,separators=(',',':'),default=str)
 row=db.execute('SELECT entry_hash,created_at FROM journal ORDER BY seq DESC LIMIT 1').fetchone()
 prev=row['entry_hash'] if row else GENESIS
 if row:
  previous_time=parse_utc_datetime(row['created_at'])
  current_time=parse_utc_datetime(created,naive_timezone=None)
  if current_time<previous_time:
   if created_at is not None:
    raise ValueError("Journal created_at must be monotonic non-decreasing in UTC")
   # System clock adjustments or deterministic test clocks must not make
   # automatically timestamped audit events move backwards. Preserve explicit
   # caller timestamps as strict input; clamp only generated timestamps.
   created=previous_time.isoformat()
   current_time=previous_time
 eid=str(uuid.uuid4())
 digest=hashlib.sha256('|'.join((eid,event_type,body,prev,created)).encode()).hexdigest()
 db.execute('INSERT INTO journal(event_id,event_type,payload,previous_hash,entry_hash,created_at) VALUES(?,?,?,?,?,?)',
   (eid,event_type,body,prev,digest,created))
 return {'event_id':eid,'entry_hash':digest,'previous_hash':prev,'created_at':created}

def append_event(event_type,payload):
 with connect() as db:
  db.execute('BEGIN IMMEDIATE')
  try:
   result=append_event_in_transaction(db,event_type,payload)
   db.commit()
   return result
  except Exception:
   db.rollback()
   raise

def verify_chain():
  with connect() as db: rows=db.execute('SELECT * FROM journal ORDER BY seq').fetchall()
  prev=GENESIS;previous_time=None
  for row in rows:
   required_text_fields=('event_id','event_type','payload','previous_hash','entry_hash','created_at')
   if any(not isinstance(row[field],str) or not row[field] for field in required_text_fields):
    return {'valid':False,'checked':row['seq'],'reason':'INVALID_JOURNAL_ROW_FIELDS'}
   try:created=parse_utc_datetime(row['created_at'])
   except (TypeError,ValueError,OverflowError):
    return {'valid':False,'checked':row['seq'],'reason':'INVALID_JOURNAL_TIMESTAMP'}
   if previous_time is not None and created<previous_time:
    return {'valid':False,'checked':row['seq'],'reason':'JOURNAL_TIMESTAMP_REGRESSION'}
   digest=hashlib.sha256('|'.join((row['event_id'],row['event_type'],row['payload'],prev,row['created_at'])).encode()).hexdigest()
   if row['previous_hash']!=prev or row['entry_hash']!=digest:
    return {'valid':False,'checked':row['seq'],'reason':'HASH_CHAIN_MISMATCH'}
   previous_time=created;prev=digest
  return {'valid':True,'checked':len(rows),'head':prev,'timestamp_order_valid':True}
