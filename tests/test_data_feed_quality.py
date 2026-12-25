import routers.api as api


def _install_feed_dependencies(monkeypatch, *, audit=None, store=None, quote_store=None):
    from services import quote_snapshot_store, rolling_indicators, scanner_history_preload
    from monitoring import market_data_audit

    feed = {
        "connected": True,
        "status": "CONNECTED",
        "recovery_required": False,
        "reconnect_gap_detected": False,
        "candle_store": {
            "status": "RUNNING", "worker_alive": True,
            "overflow_latched": False, "last_error": None, "queue_depth": 0,
        },
        "candle_build_progress": {
            "initial_15m_builder_pass_complete": True,
            "initial_15m_construction_complete": True,
            "initial_15m_construction_completed_at": 1798191000.0,
            "initial_15m_symbols_missing": [],
        },
    }
    monkeypatch.setattr(api, "_socket_diagnostics_snapshot", lambda: {
        "connected": True, "feed_diagnostics": {"socket": feed},
    })
    monkeypatch.setattr(rolling_indicators, "snapshot", lambda: {
        "status": "READY", "worker_alive": True, "symbols": {},
    })
    monkeypatch.setattr(scanner_history_preload, "snapshot", lambda: {
        "status": "READY", "worker_alive": False, "symbols": {},
    })
    monkeypatch.setattr(quote_snapshot_store, "snapshot", lambda: quote_store or {
        "status": "RUNNING", "worker_alive": True,
        "symbols_expected": len(api.WATCHLIST) + 2,
        "symbols_fresh": len(api.WATCHLIST) + 2,
    })
    monkeypatch.setattr(market_data_audit, "audit_socket_feed", lambda *args, **kwargs: audit or {
        "status": "VALID", "symbols_missing_live_5m": [],
        "symbols_missing_15m": [], "reason": None,
    })
    if store is not None:
        feed["candle_store"] = store


def test_data_feed_quality_uses_transport_candle_and_quote_store_gates(monkeypatch):
    _install_feed_dependencies(monkeypatch)
    result = api.data_feed_quality()

    assert result["status"] == "VALID"
    assert result["scanner_feed_status"] == "VALID"
    assert result["live_feed_status"] == "VALID"
    assert result["candle_store"]["status"] == "RUNNING"
    assert result["quote_snapshot_store"]["worker_alive"] is True
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_data_feed_quality_fails_closed_on_candle_store_overflow(monkeypatch):
    _install_feed_dependencies(monkeypatch, store={
        "status": "DEGRADED", "worker_alive": True,
        "overflow_latched": True, "last_error": None, "queue_depth": 0,
    })
    result = api.data_feed_quality()

    assert result["status"] == "DEGRADED"
    assert result["scanner_feed_status"] == "DEGRADED"
    assert "CANDLE_STORE_PUBLICATION_OVERFLOW_REQUIRES_RECONCILIATION" in result["scanner_feed_reason"]
    assert result["entry_authorized"] is False


def test_data_feed_quality_keeps_ongoing_candle_coverage_per_symbol(monkeypatch):
    _install_feed_dependencies(monkeypatch, audit={
        "status": "VALID", "symbols_missing_live_5m": ["NSE:INFY-EQ"],
        "symbols_missing_15m": ["NSE:RELIANCE-EQ"],
    })
    result = api.data_feed_quality()

    # Initial 15m construction is complete, so isolated ongoing symbol gaps
    # remain per-symbol candidate gates rather than global transport blockers.
    assert result["status"] == "VALID"
    assert result["scanner_feed_status"] == "VALID"
    assert result["candle_quality_coverage"]["symbols_missing_live_5m"] == ["NSE:INFY-EQ"]
    assert result["candle_quality_coverage"]["symbols_missing_live_15m"] == ["NSE:RELIANCE-EQ"]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_data_feed_quality_blocks_until_initial_15m_construction_completes(monkeypatch):
    _install_feed_dependencies(monkeypatch, audit={
        "status": "VALID", "symbols_missing_live_5m": [],
        "symbols_missing_15m": [],
    })
    monkeypatch.setattr(api, "_socket_diagnostics_snapshot", lambda: {
        "connected": True,
        "feed_diagnostics": {"socket": {
            "connected": True,
            "candle_store": {
                "status": "RUNNING", "worker_alive": True,
                "overflow_latched": False, "last_error": None, "queue_depth": 0,
            },
            "candle_build_progress": {
                "initial_15m_builder_pass_complete": False,
                "initial_15m_construction_complete": False,
                "initial_15m_construction_completed_at": None,
                "initial_15m_symbols_missing": ["NSE:RELIANCE-EQ"],
            },
        }},
    })

    result = api.data_feed_quality()

    assert result["status"] == "DEGRADED"
    assert result["scanner_feed_status"] == "DEGRADED"
    assert result["live_feed_status"] == "DEGRADED"
    assert result["initial_15m_builder_pass_complete"] is False
    assert result["initial_15m_construction_complete"] is False
    assert result["initial_15m_symbols_missing"] == ["NSE:RELIANCE-EQ"]
    assert "INITIAL_15M_CANDLE_CONSTRUCTION_NOT_COMPLETE" in result["scanner_feed_reason"]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_data_feed_quality_does_not_dispatch_rest_and_requires_quote_store(monkeypatch):
    _install_feed_dependencies(monkeypatch, quote_store={
        "status": "STOPPED", "worker_alive": False,
        "symbols_expected": len(api.WATCHLIST) + 2, "symbols_fresh": 0,
    })
    monkeypatch.setattr(api, "fetch_live_quotes", lambda *a, **k: (
        (_ for _ in ()).throw(AssertionError("Data Feed Quality must not dispatch REST"))
    ))
    result = api.data_feed_quality()

    assert result["status"] == "DEGRADED"
    assert "QUOTE_SNAPSHOT_STORE_NOT_READY" in result["scanner_feed_reason"]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
