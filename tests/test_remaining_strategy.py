from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo
from services.market_context import relative_strength_score,liquidity_score,adr_score,market_regime
from services.backtest import simulate_trades

IST=ZoneInfo("Asia/Kolkata")
def daily(n=30):
    return [{"timestamp":i,"open":str(100+i),"high":str(102+i),"low":str(99+i),"close":str(101+i),"volume":"1000000"} for i in range(n)]

def test_relative_strength_and_liquidity_are_data_derived():
    d=daily()
    assert relative_strength_score(d,d) is not None
    q={"quote_valid":True,"spread_pct":"0.02"}
    assert liquidity_score(d,q) is not None
    assert adr_score(d) is not None

def test_backtest_uses_next_bar_open_and_never_fills_at_trigger_close():
    ts=int(datetime(2026,12,7,9,40,tzinfo=IST).timestamp())
    next_ts=ts+300
    bars={"ABC":[
        {"timestamp":ts,"open":"100","high":"103","low":"97","close":"100"},
        {"timestamp":next_ts,"open":"100","high":"101","low":"99.5","close":"100.5"}]}
    signals=[{"timestamp":ts,"symbol":"ABC","side":"LONG","entry":"100","stop":"99","target":"104","status":"SIGNAL"}]
    result=simulate_trades(bars,signals,fixed_cost="0")
    assert result["closed_trades"]==0
    assert result["open_at_end"]==1
    assert result["equity_curve"][-1]["open_positions"]==1

def test_backtest_blocks_entries_when_fixed_cost_exceeds_risk_budget():
    ts=int(datetime(2026,12,7,9,40,tzinfo=IST).timestamp())
    next_ts=ts+300
    bars={"ABC":[
        {"timestamp":ts,"open":"100","high":"103","low":"97","close":"100"},
        {"timestamp":next_ts,"open":"100","high":"101","low":"99","close":"100.5"}]}
    signals=[{"timestamp":ts,"symbol":"ABC","side":"LONG","entry":"100","stop":"98","target":"104","status":"SIGNAL"}]
    result=simulate_trades(bars,signals,starting_equity="5000",risk_pct=".5",fixed_cost="40")
    assert result["open_at_end"]==0
    assert result["closed_trades"]==0


def test_market_breadth_denominator_includes_unchanged_observed_symbols():
    from services.market_context import breadth_percentage
    # 10 advancing, 2 declining, 8 unchanged: breadth is 50%, not 83.3%.
    assert breadth_percentage(10, 2, 20) == Decimal("50")
    assert breadth_percentage(10, 2) == Decimal(10) / Decimal(12) * 100
    assert breadth_percentage(10, 2, 11) is None
