from services.research_scanner_worker import _research_decisions


def test_research_decisions_preserves_every_ranked_outcome_status():
    rows = [
        {"symbol": "NSE:AAA-EQ", "status": "REJECTED", "reason": "History integrity failed"},
        {"symbol": "NSE:BBB-EQ", "status": "NO_SETUP", "reason": "No qualifying pattern"},
        {"symbol": "NSE:CCC-EQ", "status": "WATCHLIST_ONLY", "reason": "Regime confirmation pending"},
        {"symbol": "NSE:DDD-EQ", "status": "SIGNAL", "reason": "Qualified setup"},
    ]
    result = _research_decisions({"signals": rows})
    assert result == rows
    assert len(result) == 4


def test_research_decisions_ignores_malformed_rows_without_dropping_valid_ones():
    rows = [{"symbol": "NSE:AAA-EQ", "status": "REJECTED"}, None, "bad-row"]
    assert _research_decisions({"signals": rows}) == [rows[0]]
