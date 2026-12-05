from services.market_context import market_regime

def test_market_regime_requires_breadth_and_vix():
    result=market_regime([],[],"12",15,10)
    assert result["entries_allowed"] is False
    assert result["reason"]=="INSUFFICIENT_INDEX_OR_VIX_DATA"
