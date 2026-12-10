from services.regime import classify_regime
from services.governance import canonical_hash
from services.risk import assess_new_entry
def test_abnormal_market_fails_closed():
 r=classify_regime(feed_healthy=False);assert r['regime']=='ABNORMAL_MARKET' and not r['entries_allowed']
def test_two_candle_hysteresis():assert not classify_regime(completed_candles=1)['entries_allowed']
def test_hash_is_order_independent():assert canonical_hash({'x':1,'y':2})==canonical_hash({'y':2,'x':1})
def test_phase_one_risk_limit():
 r=assess_new_entry(600,'100','99',[],target_price='103',side='LONG');assert not r['approved'] and 'PHASE_1_RISK_PER_TRADE' in r['reasons']
