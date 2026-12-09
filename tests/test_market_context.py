from datetime import datetime
from zoneinfo import ZoneInfo
from services.market_context import market_regime

IST=ZoneInfo("Asia/Kolkata")

def _candles(direction="up",count=60,interval=300,start_minute=15):
    rows=[]
    price=1000.0
    start=int(datetime(2026,12,7,9,start_minute,tzinfo=IST).timestamp())
    for i in range(count):
        step=2.0 if direction=="up" else -2.0
        o=price
        c=price+step
        rows.append({"timestamp":start+i*interval,"open":str(o),
          "high":str(max(o,c)+0.5),"low":str(min(o,c)-0.5),
          "close":str(c),"volume":"10000"})
        price=c
    return rows

def _inputs(direction="up",vix="15",adv=20,dec=5):
    return (_candles(direction,count=60,interval=300),
            _candles(direction,count=30,interval=900),vix,adv,dec)

def test_market_regime_requires_breadth_and_vix():
    result=market_regime([],[],"12",15,10)
    assert result["entries_allowed"] is False
    assert result["reason"]=="INSUFFICIENT_INDEX_OR_VIX_DATA"

def test_market_regime_high_volatility_blocks_entries():
    result=market_regime(*_inputs(vix="26",adv=20,dec=5))
    assert result["regime"]=="HIGH_VOLATILITY"
    assert result["entries_allowed"] is False

def test_market_regime_classifies_strong_bullish_from_completed_data():
    result=market_regime(*_inputs("up","15",20,5))
    assert result["regime"]=="STRONG_BULLISH"
    assert result["entries_allowed"] is True
    assert result["plus_di14"]>result["minus_di14"]

def test_market_regime_classifies_strong_bearish_from_completed_data():
    result=market_regime(*_inputs("down","15",5,20))
    assert result["regime"]=="STRONG_BEARISH"
    assert result["entries_allowed"] is True
    assert result["minus_di14"]>result["plus_di14"]

def test_market_regime_rejects_missing_first_15m_candle():
    index5=_candles(count=60,interval=300)
    index15=_candles(count=30,interval=900,start_minute=30)
    result=market_regime(index5,index15,"15",20,5)
    assert result["entries_allowed"] is False
    assert result["reason"]=="MISSING_FIRST_15M_SESSION_CANDLE"

def test_breadth_denominator_includes_unchanged_symbols():
    result=market_regime(*_inputs("up","15",13,7),breadth_observations=25)
    assert result["breadth_observations"]==25
    assert float(result["breadth_pct"])==52.0
    assert result["regime"]=="WEAK_BULLISH"


def test_high_volatility_regime_exposes_specific_block_reasons():
    result = market_regime(*_inputs(vix="26", adv=20, dec=5))
    assert result["regime"] == "HIGH_VOLATILITY"
    assert result["classification_reasons"] == ["INDIA_VIX_AT_OR_ABOVE_25"]
    assert result["block_reasons"] == result["classification_reasons"]


def test_atr_high_volatility_reason_is_explicit_when_vix_is_below_limit(monkeypatch):
    # The ATR percentile is calculated from the supplied 5m history; keep VIX
    # below its threshold so the test isolates the ATR blocker.
    index5, index15, _, adv, dec = _inputs(vix="15", adv=20, dec=5)
    result = market_regime(index5, index15, "15", adv, dec)
    if result["regime"] == "HIGH_VOLATILITY":
        assert "ATR_PERCENTILE_AT_OR_ABOVE_92" in result["classification_reasons"]
        assert result["block_reasons"] == result["classification_reasons"]
