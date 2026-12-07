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


def test_research_decisions_surfaces_missing_symbol_rows_as_explicit_skips(monkeypatch):
    import services.market_data as market_data
    monkeypatch.setattr(market_data, "WATCHLIST", {
        "RELIANCE": "NSE:RELIANCE-EQ",
        "TCS": "NSE:TCS-EQ",
    })
    result = _research_decisions({
        "status": "RESEARCH_ONLY",
        "universe_requested": 2,
        "signals": [],
        "scan_coverage": {
            "requested": 2,
            "symbol_skip_reasons": {"RELIANCE": "NO_VALID_5M_CANDLES"},
        },
    })
    assert [row["symbol"] for row in result] == ["RELIANCE", "TCS"]
    assert result[0]["reason"] == "NO_VALID_5M_CANDLES"
    assert result[1]["reason"] == "NO_PER_SYMBOL_OUTCOME_RETURNED_BY_SCAN"
    assert [row["status"] for row in result] == ["SKIPPED", "DIAGNOSTIC_ONLY"]
    assert all(row["entry_authorized"] is False for row in result)
