from services.market_data import quality_report
from core.journal import verify_chain
def system_health(market_quotes=None):
 q=quality_report(market_quotes);j=verify_chain()
 return {'strategy_health':'WATCH','risk_model_status':'INSUFFICIENT_DATA','data_quality_status':q['status'],'gateway_status':'PAPER_SIMULATOR_ONLY','journal_integrity':'VALID' if j['valid'] else 'INVALID','release_status':'NOT_APPROVED','entries_authorized':False,'reason':'Licensed data, FHS calibration, independent review and broker integration are absent.'}
