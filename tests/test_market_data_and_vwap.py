from datetime import datetime,timezone
from services.strategy_engine import vwap
from services.market_data import quote_is_fresh
from services.scanner import rank_candidates

def test_vwap_resets_for_new_ist_session():
    day1=int(datetime(2026,12,1,4,0,tzinfo=timezone.utc).timestamp())
    day2=int(datetime(2026,12,2,4,0,tzinfo=timezone.utc).timestamp())
    rows=[
      {"timestamp":day1,"high":"110","low":"90","close":"100","volume":"10"},
      {"timestamp":day2,"high":"220","low":"180","close":"200","volume":"10"},
    ]
    result=vwap(rows)
    assert result[0]==100
    assert result[1]==200

def test_quote_freshness_rejects_missing_or_old_timestamp():
    assert not quote_is_fresh(None)
    assert not quote_is_fresh(1)

def test_scanner_applies_sector_cap_after_global_ranking():
    rows=[{"symbol":f"B{i}","sector":"BANKS","liquidity_score":str(100-i),"adr_score":"50","tod_rvol":"2","spread_pct":".01"} for i in range(7)]
    selected=rank_candidates(rows,sector_cap=5,limit=25)
    assert len(selected)==5
    assert selected[0]["symbol"]=="B0"
