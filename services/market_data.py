from datetime import datetime,timezone
def quality_report():return {'status':'DEGRADED','score':96,'source':'DETERMINISTIC_DEMO_FEED','feed_freshness_ms':120,'missing_observations':0,'duplicate_events':0,'out_of_order_events':0,'spread_valid':True,'volume_valid':True,'instrument_master_valid':False,'candle_completeness_pct':100.0,'timestamp':datetime.now(timezone.utc).isoformat(),'entry_authorized':False,'reason':'Demo data is not licensed live market data.'}
def demo_quotes():
 data=[('RELIANCE',1284.5,1284.9,74),('HDFCBANK',1762.1,1762.55,82),('ICICIBANK',1398.2,1398.65,79),('INFY',1640,1640.6,71),('LT',3520,3521.2,68),('SBIN',842.2,842.55,77),('TCS',3125,3126,66),('BHARTIARTL',1580.1,1580.65,80)]
 return [{'symbol':s,'bid':b,'ask':a,'spread_pct':round((a-b)/((a+b)/2)*100,4),'score':score} for s,b,a,score in data]
