import csv,io,json
from fastapi import APIRouter,HTTPException
from fastapi.responses import PlainTextResponse,Response
from pydantic import BaseModel,Field
from core.database import connect
from core.journal import verify_chain,append_event
from services.market_data import demo_quotes,quality_report
from services.regime import classify_regime
from services.paper_broker import open_position,close_position,positions
from services.paper_performance import paper_performance
from services.risk import assess_new_entry
from services.governance import register_experiment,list_experiments,DEFAULT_PARAMETERS,canonical_hash
from services.health import system_health
from services.release import gates
router=APIRouter()
class Trade(BaseModel):
 symbol:str=Field(min_length=1,max_length=30);side:str;quantity:int=Field(ge=1,le=1000);stop_loss:str;target_price:str
class Experiment(BaseModel):
 hypothesis:str;parameters:dict;development_period:str='UNSPECIFIED';experiment_count:int=Field(ge=1,le=10000)
@router.get('/dashboard')
def dashboard():return {'mode':'LOCAL_DEV_ONLY / PAPER','live_orders_enabled':False,'quotes':demo_quotes(),'positions':positions(),'performance':paper_performance(),'regime':classify_regime(),'health':system_health(),'journal':verify_chain(),'config_hash':canonical_hash(DEFAULT_PARAMETERS)}
@router.get('/paper/performance')
def paper_performance_summary():return paper_performance()
@router.get('/quotes')
def quotes():return {'source':'DEMO_ONLY','items':demo_quotes(),'data_quality':quality_report()}
@router.get('/health')
def health():return system_health()
@router.get('/data-quality')
def data_quality():return quality_report()
@router.get('/release-gates')
def release_gates():return {'status':'NOT_APPROVED','gates':gates()}
@router.get('/experiments')
def experiments():return list_experiments()
@router.post('/experiments')
def create_experiment(req:Experiment):
 try:return register_experiment(req.hypothesis,req.parameters,req.development_period,req.experiment_count)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/paper/positions')
def create_position(req:Trade):
 side=req.side.upper()
 if side not in {'LONG','SHORT'}:raise HTTPException(400,'side must be LONG or SHORT')
 q=next((x for x in demo_quotes() if x['symbol']==req.symbol.upper()),None)
 if not q:raise HTTPException(404,'Symbol not in demo universe')
 entry=q['ask'] if side=='LONG' else q['bid']; risk=assess_new_entry(req.quantity,str(entry),req.stop_loss,positions())
 if not risk['approved']:raise HTTPException(409,{'message':'Risk approval rejected','risk':risk})
 try:return open_position(req.symbol.upper(),side,req.quantity,str(q['bid']),str(q['ask']),req.stop_loss,req.target_price)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/paper/positions/{pid}/close')
def close_trade(pid:str):
 p=next((x for x in positions() if x['position_id']==pid and x['status']=='OPEN'),None)
 if not p:raise HTTPException(404,'Open position not found')
 q=next(x for x in demo_quotes() if x['symbol']==p['symbol'])
 try:return close_position(pid,str(q['bid']),str(q['ask']))
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/kill-switch')
def kill():
 append_event('OPERATOR_KILL_SWITCH',{'scope':'LOCAL_PAPER_APP'})
 with connect() as db:db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
 return {'kill_switch':'ON','entries_authorized':False}
@router.get('/reports/trades.csv')
def csv_report():
 with connect() as db:rows=db.execute('SELECT * FROM positions ORDER BY opened_at').fetchall()
 out=io.StringIO()
 if rows:w=csv.DictWriter(out,fieldnames=rows[0].keys());w.writeheader();w.writerows([dict(x) for x in rows])
 return PlainTextResponse(out.getvalue(),media_type='text/csv',headers={'Content-Disposition':'attachment; filename=tradingpartner_trades.csv'})
@router.get('/reports/audit.json')
def audit_report():
 with connect() as db:data={k:[dict(x) for x in db.execute('SELECT * FROM '+t)] for k,t in {'positions':'positions','experiments':'experiments','journal':'journal'}.items()}
 return Response(json.dumps({'mode':'PAPER_ONLY',**data},indent=2),media_type='application/json',headers={'Content-Disposition':'attachment; filename=tradingpartner_audit.json'})
