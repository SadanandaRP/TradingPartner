from services.scanner import validate_trailing_20_sessions, composite_score, rank_candidates

def test_exact_trailing_20_session_integrity():
    sessions=[f"D{i}" for i in range(20)]
    counts={day:72 for day in sessions}
    result=validate_trailing_20_sessions(sessions=sessions,bars_by_symbol={"ABC":counts})
    assert result["valid"] and len(result["sessions"])==20
    counts["D3"]=71
    assert not validate_trailing_20_sessions(sessions=sessions,bars_by_symbol={"ABC":counts})["valid"]

def test_composite_and_deterministic_ranking():
    assert composite_score(liquidity_score="80",adr_score="50") == 68
    rows=[
      {"symbol":"BBB","sector":"BANK","liquidity_score":"80","adr_score":"50","tod_rvol":"2","spread_pct":"0.04"},
      {"symbol":"AAA","sector":"BANK","liquidity_score":"80","adr_score":"50","tod_rvol":"2","spread_pct":"0.04"},
    ]
    assert [x["symbol"] for x in rank_candidates(rows)] == ["AAA","BBB"]

def test_instrument_master_rejects_duplicate_symbols():
    from services.scanner import validate_instrument_master
    csv=("symbol,exch,segment,instrument_type,tick_size,min_lot_size,isin,company_name\n"
         "RELIANCE,NSE,NSE_CM,EQUITY,0.05,1,INE002A01018,Reliance\n"
         "RELIANCE,NSE,NSE_CM,EQUITY,0.05,1,INE002A01018,Reliance\n")
    result=validate_instrument_master(csv.encode(),session_date="2026-12-07",
        rolling_20_session_baseline=2)
    assert result["valid"] is False
    assert result["reason"]=="DUPLICATE_INSTRUMENT_SYMBOL"

def test_instrument_master_file_must_be_refreshed_on_session_date(tmp_path,monkeypatch):
    import os,time
    from services.scanner import load_instrument_tick_sizes
    path=tmp_path/"master.csv"
    path.write_text("symbol,exch,segment,instrument_type,tick_size,min_lot_size,isin,company_name\n"
        "RELIANCE,NSE,NSE_CM,EQUITY,0.05,1,INE002A01018,Reliance\n",encoding="utf-8")
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_FILE",str(path))
    monkeypatch.setenv("NSE_ACTIVE_EQUITY_BASELINE","1")
    os.utime(path,(time.time()-86400,time.time()-86400))
    result=load_instrument_tick_sizes()
    assert result["valid"] is False
    assert result["reason"]=="INSTRUMENT_MASTER_NOT_REFRESHED_TODAY"

def test_trailing_sessions_validate_actual_regular_session_timestamps():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from services.scanner import validate_trailing_20_sessions
    ist=ZoneInfo("Asia/Kolkata")
    days=[(datetime(2026,1,1,tzinfo=ist).date()+timedelta(days=i)).isoformat() for i in range(20)]
    stamps={}
    for day in days:
        start=datetime.fromisoformat(day).replace(hour=9,minute=15,tzinfo=ist)
        stamps[day]=[int((start+timedelta(minutes=5*i)).timestamp()) for i in range(72)]
    counts={d:72 for d in days}
    result=validate_trailing_20_sessions(sessions=days,bars_by_symbol={"ABC":counts},
        timestamps_by_symbol={"ABC":stamps})
    assert result["valid"]
    stamps[days[-1]][-1]+=60
    result=validate_trailing_20_sessions(sessions=days,bars_by_symbol={"ABC":counts},
        timestamps_by_symbol={"ABC":stamps})
    assert not result["valid"]
    assert days[-1] in result["timestamp_errors"]["ABC"]

def test_expected_exchange_sessions_cannot_be_replaced_by_older_available_days():
    expected=[f"D{i:02d}" for i in range(20)]
    observed=expected[:-1]+["D-OLD"]
    counts={day:75 for day in observed}
    result=validate_trailing_20_sessions(sessions=observed,bars_by_symbol={"ABC":counts},
        expected_sessions=expected)
    assert result["valid"] is False
    assert result["missing_expected_sessions"]==["D19"]
