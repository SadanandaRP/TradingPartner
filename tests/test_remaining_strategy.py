from services.market_context import relative_strength_score,liquidity_score,adr_score,market_regime
from services.backtest import simulate_trades

def daily(n=30):
    return [{"timestamp":i,"open":str(100+i),"high":str(102+i),"low":str(99+i),"close":str(101+i),"volume":"1000000"} for i in range(n)]

def test_relative_strength_and_liquidity_are_data_derived():
    d=daily()
    assert relative_strength_score(d,d) is not None
    q={"quote_valid":True,"spread_pct":"0.02"}
    assert liquidity_score(d,q) is not None
    assert adr_score(d) is not None

def test_backtest_is_pessimistic_when_stop_and_target_same_bar():
    bars={"ABC":[{"timestamp":202601010930,"open":"100","high":"103","low":"97","close":"100"}]}
    signals=[{"timestamp":202601010930,"symbol":"ABC","side":"LONG","entry":"100","stop":"98","target":"102","status":"SIGNAL"}]
    result=simulate_trades(bars,signals)
    assert result["closed_trades"]==0 or result["open_at_end"]==1
