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
    monkeypatch.setattr(strategy, "fetch_live_quotes_with_depth", lambda symbols, **kwargs: [invalid_snapshot])
    monkeypatch.setattr(strategy, "fetch_live_depth", lambda symbol: {})
    monkeypatch.setattr(strategy, "attach_market_depth", lambda quote, depth: quote)

    result = strategy.run_paper_strategy("RELIANCE")

    assert result["status"] == "PAPER_RUN_COMPLETE"
    assert result["opened"] == []
    assert result["rejected"]
    assert "FYERS_ENTRY_QUALITY_BLOCKED" in result["rejected"][0]["reason"]
    assert positions() == []
    assert result["live_orders_enabled"] is False



def test_paper_run_api_is_guarded_and_routes_to_execution_function(monkeypatch):
    import routers.strategy as strategy
    import services.research_scanner_worker as worker

    route = next(
        item for item in strategy.router.routes
        if getattr(item, "path", None) == "/paper-run"
    )
    assert route.endpoint is strategy.paper_run_endpoint

    monkeypatch.setattr(worker, "_check_market_data_readiness", lambda: {
        "status": "WAITING_FOR_FYERS",
        "reason": "FYERS read-only authorization is not connected.",
    })
    monkeypatch.setattr(
        strategy, "run_paper_strategy",
        lambda symbols: (_ for _ in ()).throw(AssertionError("paper run must not start")),
    )
    result = strategy.paper_run_endpoint("RELIANCE")
    assert result["status"] == "WAITING_FOR_MARKET_DATA"
    assert result["opened"] == []
    assert result["live_orders_enabled"] is False
