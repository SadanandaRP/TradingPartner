from services.market_context import market_regime

def _candles(direction="up", count=60):
    rows=[]
    price=1000.0
    for i in range(count):
        step=2.0 if direction=="up" else -2.0
        o=price
        c=price+step
        rows.append({"timestamp":1700000000+i*300,"open":str(o),
          "high":str(max(o,c)+0.5),"low":str(min(o,c)-0.5),
          "close":str(c),"volume":"10000"})
        price=c
    return rows

def test_market_regime_requires_breadth_and_vix():
    result=market_regime([],[],"12",15,10)
    assert result["entries_allowed"] is False
    assert result["reason"]=="INSUFFICIENT_INDEX_OR_VIX_DATA"

def test_market_regime_high_volatility_blocks_entries():
    result=market_regime(_candles(),_candles(), "26", 20, 5)
    assert result["regime"]=="HIGH_VOLATILITY"
    assert result["entries_allowed"] is False

def test_market_regime_classifies_strong_bullish_from_completed_data():
    result=market_regime(_candles(),_candles(), "15", 20, 5)
    assert result["regime"]=="STRONG_BULLISH"
    assert result["entries_allowed"] is True

def test_market_regime_classifies_strong_bearish_from_completed_data():
    result=market_regime(_candles("down"),_candles("down"), "15", 5, 20)
    assert result["regime"]=="STRONG_BEARISH"
    assert result["entries_allowed"] is True
