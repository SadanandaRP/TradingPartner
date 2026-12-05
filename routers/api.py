import csv,io,json
from decimal import Decimal
from datetime import datetime,timezone
from fastapi import APIRouter,HTTPException
from fastapi.responses import PlainTextResponse,Response
from pydantic import BaseModel,Field
from core.database import connect
from core.journal import verify_chain,append_event
from services.market_data import fetch_live_quotes,quality_report,MarketDataUnavailable,canonical_symbol
from services.fyers_connection import get_fyers_client
from services.paper_broker import open_position,close_position,positions
from services.paper_performance import paper_performance
from services.risk import assess_new_entry
from services.governance import register_experiment,list_experiments,DEFAULT_PARAMETERS,canonical_hash
from services.health import system_health
from services.release import gates
router=APIRouter()
class Trade(BaseModel):
 symbol:str=Field(min_length=1,max_length=40);side:str;quantity:int=Field(ge=1,le=1000);stop_loss:str;target_price:str;strategy_managed:bool=False
class Experiment(BaseModel):
 hypothesis:str;parameters:dict;development_period:str='UNSPECIFIED';experiment_count:int=Field(ge=1,le=10000)

def _quotes_or_empty():
 try:
  rows=fetch_live_quotes()
  return rows,quality_report(rows)
 except (MarketDataUnavailable,ValueError) as exc:
  return [],quality_report([])|{"reason":str(exc)}

@router.get('/dashboard')
def dashboard():
 quotes,data_quality=_quotes_or_empty()
 regime={"regime":"NOT_CALCULATED","entries_allowed":False,"reason":"Live historical candle indicators are not yet wired into the regime model."}
 return {'mode':'LOCAL_DEV_ONLY / PAPER','live_orders_enabled':False,'quotes':quotes,'data_quality':data_quality,'positions':positions(),'performance':paper_performance(),'regime':regime,'health':system_health(quotes),'journal':verify_chain(),'config_hash':canonical_hash(DEFAULT_PARAMETERS)}

@router.get('/paper/monitor')
def paper_trade_monitor():
 now=datetime.now(timezone.utc)
 opened=[p for p in positions() if p['status']=='OPEN']
 valid_symbols=[]
 for p in opened:
  try: valid_symbols.append(p['symbol'])
  except Exception: pass
 quote_map={}
 unavailable=[]
 if opened:
  try:
   for q in fetch_live_quotes(valid_symbols): quote_map[q['symbol']]=q
  except (MarketDataUnavailable,ValueError) as exc:
   unavailable=[{"position_id":p["position_id"],"symbol":p["symbol"],"reason":str(exc)} for p in opened]
 from services.paper_guardian import manage_strategy_positions
 management_actions=manage_strategy_positions(quote_map) if quote_map else []
 opened=[p for p in positions() if p['status']=='OPEN']
 result=[]
 for p in opened:
  q=quote_map.get(p['symbol'])
  if not q or not q.get('quote_valid'):
   unavailable.append({"position_id":p["position_id"],"symbol":p["symbol"],"reason":"No valid two-sided FYERS quote for this open position."})
   continue
  side=p['side']; qty=int(p['quantity']); entry=Decimal(str(p['entry_price']))
  mark=Decimal(str(q['bid'] if side=='LONG' else q['ask']))
  gross=(mark-entry)*qty if side=='LONG' else (entry-mark)*qty
  costs=(entry+mark)*qty*Decimal('0.0005')+Decimal('40')
  risk=abs(entry-Decimal(str(p['stop_loss'])))
  move=(mark-entry) if side=='LONG' else (entry-mark)
  progress=float(move/risk*Decimal('100')) if risk else 0.0
  stop_dist=abs(mark-Decimal(str(p['stop_loss'])))/mark*Decimal('100') if mark else Decimal('0')
  target_dist=abs(Decimal(str(p['target_price']))-mark)/mark*Decimal('100') if mark else Decimal('0')
  try: opened_at=datetime.fromisoformat(p['opened_at'].replace('Z','+00:00')); elapsed=max(0,int((now-opened_at).total_seconds()))
  except Exception: elapsed=0
  hours,rem=divmod(elapsed,3600); mins=rem//60
  result.append({**p,'current_price':str(mark),'quote_source':'FYERS','unrealized_gross_pnl':str(gross),'estimated_exit_costs':str(costs),'unrealized_net_pnl':str(gross-costs),'target_progress_pct':round(progress,2),'distance_to_stop_pct':round(float(stop_dist),3),'distance_to_target_pct':round(float(target_dist),3),'time_open':(str(hours)+'h ' if hours else '')+str(mins)+'m'})
 source='FYERS' if get_fyers_client() is not None else 'DISCONNECTED'
 return {'source':source,'data_access':'READ_ONLY','refresh_interval_seconds':5,'positions':result,'unavailable_positions':unavailable,'management_actions':management_actions}

@router.get('/paper/performance')
def paper_performance_summary():return paper_performance()
@router.get('/quotes')
def quotes():
 rows,quality=_quotes_or_empty()
 return {'source':quality['source'],'items':rows,'data_quality':quality}
@router.get('/health')
def health():return system_health()
@router.get('/data-quality')
def data_quality():
 rows,quality=_quotes_or_empty()
 return quality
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
 try:
  symbol=canonical_symbol(req.symbol)
  q=next((x for x in fetch_live_quotes([symbol]) if x['fyers_symbol']==symbol),None)
 except (MarketDataUnavailable,ValueError) as exc:
  raise HTTPException(503,str(exc))
 if not q or not q.get('quote_valid'):raise HTTPException(409,'A valid live FYERS bid and ask are required for a paper entry.')
 entry=q['ask'] if side=='LONG' else q['bid']
 risk=assess_new_entry(req.quantity,str(entry),req.stop_loss,positions(),target_price=req.target_price)
 if not risk['approved']:raise HTTPException(409,{'message':'Risk approval rejected','risk':risk})
 try:return open_position(q['symbol'],side,req.quantity,str(q['bid']),str(q['ask']),req.stop_loss,req.target_price,strategy_managed=req.strategy_managed)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/paper/positions/{pid}/close')
def close_trade(pid:str):
 p=next((x for x in positions() if x['position_id']==pid and x['status']=='OPEN'),None)
 if not p:raise HTTPException(404,'Open position not found')
 try:
  symbol=canonical_symbol(p['symbol'])
  q=next((x for x in fetch_live_quotes([symbol]) if x['fyers_symbol']==symbol),None)
 except (MarketDataUnavailable,ValueError) as exc:
  raise HTTPException(503,str(exc))
 if not q or not q.get('quote_valid'):raise HTTPException(409,'A valid live FYERS bid and ask are required to close this paper position.')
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
