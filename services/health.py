from services.market_data import quality_report
from core.journal import verify_chain
from services.clock_health import get_clock_health
def system_health(market_quotes=None):
 q=quality_report(market_quotes);j=verify_chain();clock=get_clock_health()
 reasons=['Licensed data, FHS calibration, independent review and broker integration are absent.']
 if clock.get('status')!='VALID':reasons.append('Dual-source NTP clock synchronization is not verified within 50ms.')
 return {'strategy_health':'WATCH','risk_model_status':'INSUFFICIENT_DATA','data_quality_status':q['status'],
  'clock_sync_status':clock.get('status'),'clock_health':clock,
  'gateway_status':'PAPER_SIMULATOR_ONLY','journal_integrity':'VALID' if j['valid'] else 'INVALID',
  'release_status':'NOT_APPROVED','entries_authorized':False,'reason':' '.join(reasons)}
