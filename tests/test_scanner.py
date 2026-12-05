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
