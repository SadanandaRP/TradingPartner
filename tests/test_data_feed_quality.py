import routers.api as api


def _install_feed_dependencies(monkeypatch, *, audit=None, store=None, quote_store=None):
    from services import quote_snapshot_store, rolling_indicators, scanner_history_preload
    from monitoring import market_data_audit

    first_symbol = next(iter(api.WATCHLIST.values()))
    feed = {
        "connected": True,
        "feed_generation": 7,
        "status": "CONNECTED",
        "recovery_required": False,
        "reconnect_gap_detected": False,
        "candle_store": {
            "status": "RUNNING", "worker_alive": True,
            "overflow_latched": False, "last_error": None, "queue_depth": 0,
        },
        "symbol_health": {
            first_symbol: {"candles": {"15m": {
                "socket_completed_candles": 1, "active_feed_generation": 7,
                "latest_socket_quality": {"price_quality": "VALID", "coverage_status": "COMPLETE", "freshness": "FRESH", "source_provenance": "OBSERVED"},
                "all_constituents_socket_observed": True,
                "construction_diagnostic": {"status": "READY"},
            }}}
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
    return feed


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



def test_data_feed_quality_uses_builder_pass_not_universe_wide_15m_coverage(monkeypatch):
    feed = _install_feed_dependencies(monkeypatch)
    symbols = list(api.WATCHLIST.values())
    missing_symbol, successful_symbol = symbols[0], symbols[1]
    feed["symbol_health"] = {successful_symbol: feed["symbol_health"][symbols[0]]}
    feed["candle_build_progress"].update(
        initial_15m_builder_pass_complete=True,
        initial_15m_construction_complete=False,
        initial_15m_symbols_missing=[missing_symbol],
    )

    result = api.data_feed_quality()

    assert result["scanner_feed_status"] == "VALID"
    assert result["initial_15m_builder_pass_complete"] is True
    assert result["initial_15m_construction_complete"] is False
    assert result["initial_15m_symbols_missing"] == [missing_symbol]
    assert result["initial_15m_successful_symbols"] == [successful_symbol]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_data_feed_quality_publishes_dashboard_compatible_diagnostics(monkeypatch):
    from services import scanner_data_preparation

    feed = _install_feed_dependencies(monkeypatch)
    symbol = next(iter(api.WATCHLIST.values()))
    valid_frame = {
        "completed_candles": 1, "socket_completed_candles": 1,
        "socket_latest_completed_age_seconds": 1.0,
        "latest_observed_age_seconds": 1.0, "active_feed_generation": 7,
        "all_constituents_socket_observed": True,
        "latest_socket_quality": {
            "price_quality": "VALID",
            "coverage_status": "COMPLETE",
            "freshness": "FRESH",
            "source_provenance": "OBSERVED",
        },
        "construction_diagnostic": {"status": "READY"},
    }
    feed["symbol_health"] = {
        symbol: {"candles": {tf: dict(valid_frame) for tf in ("1m", "5m", "15m")}}
    }
    preparation = {
        "status": "DEGRADED",
        "symbols_expected": len(api.WATCHLIST),
        "symbols_prepared": 1,
        "symbols_ready": [symbol],
        "symbols_with_stage_failures": {},
        "per_symbol": {symbol: {"status": "READY", "required_stage_statuses": {}}},
        "global_gate": False,
    }
    monkeypatch.setattr(
        scanner_data_preparation, "readiness_snapshot",
        lambda *args, **kwargs: preparation,
    )

    result = api.data_feed_quality()

    assert result["scanner_feed_audit"] == result["feed_audit"]
    assert result["candle_quality_coverage"]["1m"]["symbols_with_any_completed_candle"] == 1
    assert result["candle_quality_coverage"]["5m"]["symbols_with_source_valid_candle"] == 1
    assert symbol not in result["candle_missing_symbols"]["15m"]
    assert result["data_preparation"]["per_symbol"][symbol]["status"] == "READY"
    assert result["data_preparation"]["global_gate"] is False


def test_data_feed_quality_blocks_when_initial_pass_has_no_successful_15m_symbol(monkeypatch):
    feed = _install_feed_dependencies(monkeypatch)
    feed["symbol_health"] = {}
    feed["candle_build_progress"].update(
        initial_15m_builder_pass_complete=True,
        initial_15m_construction_complete=False,
        initial_15m_symbols_missing=list(api.WATCHLIST.values()),
    )
    result = api.data_feed_quality()
    assert result["scanner_feed_status"] == "DEGRADED"
    assert "NO_SUCCESSFUL_INITIAL_15M_CONSTRUCTION" in result["scanner_feed_reason"]
    assert result["initial_15m_successful_symbol_count"] == 0
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
