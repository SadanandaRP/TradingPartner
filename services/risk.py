from decimal import Decimal
from core.database import connect
def assess_new_entry(qty,entry,stop,positions,equity='100000'):
 risk=abs(Decimal(entry)-Decimal(stop))*qty; pct=risk/Decimal(equity)*100; reasons=[]
 if sum(p.get('status')=='OPEN' for p in positions)>=2:reasons.append('MAX_SLOTS')
 if pct>Decimal('0.50'):reasons.append('PHASE_1_RISK_PER_TRADE')
 with connect() as db:row=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
 if row and row['value']=='ON':reasons.append('KILL_SWITCH')
 return {'approved':not reasons,'risk_rupees':str(risk),'risk_pct':str(pct),'reasons':reasons,'note':'Illustrative demo equity; not broker-reconciled.'}
