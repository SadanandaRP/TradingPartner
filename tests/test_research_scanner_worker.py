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



def test_scanner_data_quality_gate_requires_explicit_fresh_valid_check():
    from services.research_scanner_worker import _data_quality_readiness

    for fresh_status in ("NOT_STARTED", "RUNNING", "DEGRADED", "DISCONNECTED"):
        result = _data_quality_readiness({
            "status": "HEALTHY", "scanner_feed_status": "VALID",
            "fresh_check_status": fresh_status,
        })
        assert result["status"] == "WAITING_FOR_DATA_QUALITY"
        assert result["entry_authorized"] is False


def test_scanner_data_quality_gate_blocks_currently_degraded_feed_after_fresh_check():
    from services.research_scanner_worker import _data_quality_readiness

    result = _data_quality_readiness({
        "status": "DEGRADED", "scanner_feed_status": "DEGRADED",
        "fresh_check_status": "VALID",
    })
    assert result["status"] == "WAITING_FOR_DATA_QUALITY"
    assert result["entry_authorized"] is False


def test_scanner_data_quality_gate_allows_only_current_healthy_valid_feed():
    from services.research_scanner_worker import _data_quality_readiness

    result = _data_quality_readiness({
        "status": "HEALTHY", "scanner_feed_status": "VALID",
        "fresh_check_status": "VALID",
    })
    assert result["status"] == "READY"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_scanner_slot_rejects_overlapping_cycles_and_can_be_released():
    from services.research_scanner_worker import acquire_scan_slot, release_scan_slot

    assert acquire_scan_slot() is True
    try:
        assert acquire_scan_slot() is False
    finally:
        release_scan_slot()
    assert acquire_scan_slot() is True
    release_scan_slot()


def test_manual_research_scan_waits_for_data_quality_before_calling_scanner(monkeypatch):
    from routers import strategy
    from services import research_scanner_worker as worker

    monkeypatch.setattr(worker, "_check_market_data_readiness", lambda: {
        "status": "WAITING_FOR_DATA_QUALITY",
        "reason": "Fresh Data Feed Quality check must be VALID.",
    })
    monkeypatch.setattr(strategy, "scan", lambda _symbols: (_ for _ in ()).throw(
        AssertionError("scanner must not run before data quality is valid")
    ))

    result = strategy._guarded_research_scan("RELIANCE")

    assert result["status"] == "WAITING_FOR_MARKET_DATA"
    assert result["signals"] == []
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_manual_research_scan_rejects_when_another_scan_owns_slot(monkeypatch):
    from routers import strategy
    from services import research_scanner_worker as worker

    monkeypatch.setattr(worker, "_check_market_data_readiness", lambda: {"status": "READY"})
    assert worker.acquire_scan_slot() is True
    try:
        result = strategy._guarded_research_scan("RELIANCE")
    finally:
        worker.release_scan_slot()

    assert result["status"] == "SCAN_ALREADY_RUNNING"
    assert result["signals"] == []
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_symbol_scan_timing_context_records_elapsed_time_even_when_stage_exits_early():
    from routers.strategy import _measure_symbol_stage

    timings = {}
    try:
        with _measure_symbol_stage(timings, "RELIANCE", "candidate_evaluation"):
            raise ValueError("synthetic early exit")
    except ValueError:
        pass

    assert "RELIANCE" in timings
    assert timings["RELIANCE"]["candidate_evaluation"] >= 0

def test_research_worker_snapshot_is_copy_and_reports_thread_state(monkeypatch):
    from services import research_scanner_worker as worker

    worker._set(last_signals=[{"symbol": "AAA"}])
    first = worker.snapshot()
    first["last_signals"].append({"symbol": "MUTATION"})
    assert len(worker.snapshot()["last_signals"]) == 1
    assert worker.snapshot()["worker_alive"] is False


def test_research_worker_progress_updates_heartbeat_and_preserves_start_time():
    from services import research_scanner_worker as worker

    worker.begin_scan_progress("BOOTSTRAP", "starting")
    before = worker.snapshot()["scan_progress"]
    worker.update_scan_progress("RANKING", "ranking symbols")
    after = worker.snapshot()
    assert after["scan_progress"]["stage"] == "RANKING"
    assert after["scan_progress"]["detail"] == "ranking symbols"
    assert after["scan_progress"]["started_at"] == before["started_at"]
    assert after["scan_progress"]["updated_at"] >= before["updated_at"]
    assert after["last_heartbeat_at"] == after["scan_progress"]["updated_at"]


def test_research_decisions_returns_empty_when_no_universe_was_requested():
    from services.research_scanner_worker import _research_decisions

    assert _research_decisions({"signals": [], "universe_requested": 0}) == []


def test_research_decisions_uses_skip_keys_when_market_watchlist_import_fails(monkeypatch):
    import builtins
    from services.research_scanner_worker import _research_decisions

    real_import = builtins.__import__
    def guarded_import(name, *args, **kwargs):
        if name == "services.market_data":
            raise RuntimeError("instrument universe unavailable")
        return real_import(name, *args, **kwargs)
    monkeypatch.setattr(builtins, "__import__", guarded_import)
    rows = _research_decisions({
        "universe_requested": 2,
        "signals": [],
        "scan_coverage": {"symbol_skip_reasons": {"AAA": "NO_CANDLES", "BBB": "STALE"}},
    })
    assert [row["symbol"] for row in rows] == ["AAA", "BBB"]
    assert all(row["status"] == "SKIPPED" for row in rows)


def test_research_worker_budget_restore_failure_fails_closed(monkeypatch):
    from services import research_scanner_worker as worker

    monkeypatch.setattr(worker, "_load_budget", lambda: (_ for _ in ()).throw(RuntimeError("db unavailable")))
    worker._run()
    state = worker.snapshot()
    assert state["last_status"] == "ERROR"
    assert "budget" in state["last_reason"].lower()
    assert state["entry_authorized"] is False
    assert state["live_orders_enabled"] is False


def test_data_quality_readiness_accepts_valid_status_only_when_all_fields_match():
    from services.research_scanner_worker import _data_quality_readiness

    result = _data_quality_readiness({
        "status": "VALID",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "VALID",
    })
    assert result["status"] == "READY"
    assert result["fresh_check_status"] == "VALID"
    assert result["scanner_feed_status"] == "VALID"


def test_data_quality_readiness_rejects_unknown_overall_status():
    from services.research_scanner_worker import _data_quality_readiness

    result = _data_quality_readiness({
        "status": "DEGRADED",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "VALID",
    })
    assert result["status"] == "WAITING_FOR_DATA_QUALITY"
    assert "overall=DEGRADED" in result["reason"]
    assert result["live_orders_enabled"] is False


def test_market_data_readiness_blocks_disconnected_fyers(monkeypatch):
    import services.fyers_connection as connection
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": False})
    from services.research_scanner_worker import _check_market_data_readiness

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_FYERS"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_market_data_readiness_blocks_socket_recovery(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {"connected": True, "recovery_required": True})
    from services.research_scanner_worker import _check_market_data_readiness

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_SOCKET"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_market_data_readiness_blocks_unhealthy_data_quality(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {"connected": True, "recovery_required": False})
    monkeypatch.setattr(api, "data_feed_quality", lambda: {
        "status": "DEGRADED", "scanner_feed_status": "DEGRADED", "fresh_check_status": "VALID",
    })
    from services.research_scanner_worker import _check_market_data_readiness

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_DATA_QUALITY"


def test_market_data_readiness_blocks_insufficient_fresh_quotes(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    import services.market_data as market_data
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "symbol_health": {},
    })
    monkeypatch.setattr(api, "data_feed_quality", lambda: {
        "status": "HEALTHY", "scanner_feed_status": "VALID", "fresh_check_status": "VALID",
    })
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ"})
    from services.research_scanner_worker import _check_market_data_readiness

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_LIVE_QUOTES"
    assert result["fresh_symbols"] == 0
    assert result["required_fresh_symbols"] == 2


def test_market_data_readiness_blocks_invalid_instrument_master(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    import services.market_data as market_data
    import services.scanner as scanner
    import services.research_scanner_worker as worker
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "symbol_health": {"NSE:AAA-EQ": {"quote_fresh": True}},
    })
    monkeypatch.setattr(api, "data_feed_quality", lambda: {
        "status": "HEALTHY", "scanner_feed_status": "VALID", "fresh_check_status": "VALID",
    })
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda: {"valid": False, "detail": "master stale"})
    monkeypatch.setattr(worker, "_last_readiness_master_result", None)
    result = worker._check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_INSTRUMENT_MASTER"
    assert result["reason"] == "master stale"


def test_market_data_readiness_returns_ready_with_fresh_master_cache(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    import services.market_data as market_data
    import services.scanner as scanner
    import services.research_scanner_worker as worker
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "symbol_health": {"NSE:AAA-EQ": {"quote_fresh": True}},
    })
    monkeypatch.setattr(api, "data_feed_quality", lambda: {
        "status": "VALID", "scanner_feed_status": "VALID", "fresh_check_status": "VALID",
    })
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(worker, "_last_readiness_master_result", {"valid": True})
    monkeypatch.setattr(worker, "_last_readiness_master_check_epoch", __import__("time").time())
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda: (_ for _ in ()).throw(
        AssertionError("cached instrument master should be reused")
    ))
    result = worker._check_market_data_readiness()
    assert result["status"] == "READY"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_market_data_readiness_refreshes_expired_instrument_master_cache(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    import services.market_data as market_data
    import services.scanner as scanner
    import services.research_scanner_worker as worker
    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "symbol_health": {"NSE:AAA-EQ": {"quote_fresh": True}},
    })
    monkeypatch.setattr(api, "data_feed_quality", lambda: {
        "status": "HEALTHY", "scanner_feed_status": "VALID", "fresh_check_status": "VALID",
    })
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(worker, "_last_readiness_master_result", {"valid": True})
    monkeypatch.setattr(worker, "_last_readiness_master_check_epoch", 1.0)
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda: {"valid": True})
    result = worker._check_market_data_readiness()
    assert result["status"] == "READY"


def test_start_research_scanner_is_idempotent_and_stop_is_safe():
    from services import research_scanner_worker as worker

    first = worker.start_research_scanner()
    second = worker.start_research_scanner()
    assert first["worker_alive"] is True
    assert second["worker_alive"] is True
    stopped = worker.stop_research_scanner()
    assert stopped["worker_alive"] is False
    assert stopped["live_orders_enabled"] is False

