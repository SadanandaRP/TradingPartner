"""Scanner proposal to paper-entry boundary tests."""
from types import SimpleNamespace

import core.database as database
from core.database import initialize_database


def test_signal_proposal_with_invalid_final_quote_is_rejected_without_position(
    tmp_path, monkeypatch
):
    import routers.strategy as strategy
    from services.paper_broker import positions

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "scanner-entry.db")),
    )
    initialize_database()

    monkeypatch.setattr(strategy, "scan", lambda symbols: {
        "status": "RESEARCH_ONLY",
        "scan_validation": {"status": "PASS"},
        "signals": [{
            "status": "SIGNAL",
            "symbol": "RELIANCE",
            "side": "LONG",
        }],
    })
    invalid_snapshot = {
        "symbol": "RELIANCE",
        "fyers_symbol": "NSE:RELIANCE-EQ",
        "bid": 100.00,
        "ask": 100.05,
        "ltp": 100.02,
        "volume": 1000,
        "entry_eligible": False,
        "entry_rejection_reasons": ["STALE_QUOTE"],
    }
    monkeypatch.setattr(strategy, "fetch_live_quotes_with_depth", lambda symbols: [invalid_snapshot])
    monkeypatch.setattr(strategy, "fetch_live_depth", lambda symbol: {})
    monkeypatch.setattr(strategy, "attach_market_depth", lambda quote, depth: quote)

    result = strategy.run_paper_strategy("RELIANCE")

    assert result["status"] == "PAPER_RUN_COMPLETE"
    assert result["opened"] == []
    assert result["rejected"]
    assert "FYERS_ENTRY_QUALITY_BLOCKED" in result["rejected"][0]["reason"]
    assert positions() == []
    assert result["live_orders_enabled"] is False
