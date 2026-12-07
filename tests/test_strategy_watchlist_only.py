from routers import strategy


def test_watchlist_only_research_decisions_never_reach_paper_entry_authority(monkeypatch):
    events = []
    monkeypatch.setattr(strategy, "scan", lambda symbols: {
        "status": "RESEARCH_ONLY",
        "signals": [
            {"symbol": "NSE:RELIANCE-EQ", "status": "WATCHLIST_ONLY",
             "side": "LONG", "reason": "Market regime blocks entries."}
        ],
        "entry_authorized": False,
        "live_orders_enabled": False,
    })

    import core.journal
    import services.paper_broker
    import services.paper_performance

    monkeypatch.setattr(core.journal, "append_event",
                        lambda event_type, payload: events.append((event_type, payload)))
    monkeypatch.setattr(services.paper_broker, "positions", lambda: [])
    monkeypatch.setattr(services.paper_performance, "paper_performance",
                        lambda: {"balance": "100000"})

    result = strategy.run_paper_strategy("RELIANCE")

    assert result["opened"] == []
    assert result["rejected"] == []
    assert any(event[1]["status"] == "WATCHLIST_ONLY" for event in events)
