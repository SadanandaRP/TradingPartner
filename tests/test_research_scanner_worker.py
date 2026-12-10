from services.research_scanner_worker import _research_decisions



def _mock_completed_candle_history_bootstrap(monkeypatch):
    from services import candle_history_bootstrap
    monkeypatch.setattr(candle_history_bootstrap, "snapshot", lambda: {"status": "COMPLETE"})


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




def test_market_data_readiness_blocks_until_initial_candle_history_is_complete(monkeypatch):
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import services.candle_history_bootstrap as bootstrap
    import routers.api as api
    from services.research_scanner_worker import _check_market_data_readiness

    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
    })
    monkeypatch.setattr(bootstrap, "snapshot", lambda: {
        "status": "RUNNING", "completed_symbols": 8, "total_symbols": 26,
    })
    monkeypatch.setattr(api, "data_feed_quality", lambda: (_ for _ in ()).throw(
        AssertionError("strategy feed checks must wait for initial history bootstrap")
    ))

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_CANDLE_HISTORY_BOOTSTRAP"
    assert result["candle_history_bootstrap"]["completed_symbols"] == 8
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False

def test_market_data_readiness_blocks_unhealthy_data_quality(monkeypatch):
    _mock_completed_candle_history_bootstrap(monkeypatch)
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
    _mock_completed_candle_history_bootstrap(monkeypatch)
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
    import monitoring.market_data_audit as feed_audit
    monkeypatch.setattr(feed_audit, "audit_socket_feed", lambda *args, **kwargs: {"status": "VALID"})
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ"})
    from services.research_scanner_worker import _check_market_data_readiness

    result = _check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_LIVE_QUOTES"
    assert result["fresh_symbols"] == 0
    assert result["required_fresh_symbols"] == 2


def test_market_data_readiness_blocks_invalid_instrument_master(monkeypatch):
    _mock_completed_candle_history_bootstrap(monkeypatch)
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
    import monitoring.market_data_audit as feed_audit
    monkeypatch.setattr(feed_audit, "audit_socket_feed", lambda *args, **kwargs: {"status": "VALID"})
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda: {"valid": False, "detail": "master stale"})
    monkeypatch.setattr(worker, "_last_readiness_master_result", None)
    result = worker._check_market_data_readiness()
    assert result["status"] == "WAITING_FOR_INSTRUMENT_MASTER"
    assert result["reason"] == "master stale"


def test_market_data_readiness_returns_ready_with_fresh_master_cache(monkeypatch):
    _mock_completed_candle_history_bootstrap(monkeypatch)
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
    import monitoring.market_data_audit as feed_audit
    monkeypatch.setattr(feed_audit, "audit_socket_feed", lambda *args, **kwargs: {"status": "VALID"})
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
    _mock_completed_candle_history_bootstrap(monkeypatch)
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
    import monitoring.market_data_audit as feed_audit
    monkeypatch.setattr(feed_audit, "audit_socket_feed", lambda *args, **kwargs: {"status": "VALID"})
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



def test_save_budget_persists_all_four_budget_values(monkeypatch):
    from contextlib import contextmanager
    from services import research_scanner_worker as worker

    statements = []

    class FakeConnection:
        def execute(self, sql, params):
            statements.append((sql, params))

    @contextmanager
    def fake_connect():
        yield FakeConnection()

    import core.database as database
    monkeypatch.setattr(database, "connect", fake_connect)

    worker._save_budget("2026-12-09", 7, 1234.5, True)

    assert len(statements) == 4
    assert [row[1][0] for row in statements] == list(worker._BUDGET_KEYS)
    assert [row[1][1] for row in statements] == ["2026-12-09", "7", "1234.5", "1"]


def test_load_budget_reads_only_scanner_budget_keys(monkeypatch):
    from contextlib import contextmanager
    from services import research_scanner_worker as worker
    import core.database as database

    class FakeCursor:
        def fetchall(self):
            return [
                {"key": worker._BUDGET_KEYS[0], "value": "2026-12-09"},
                {"key": worker._BUDGET_KEYS[1], "value": "4"},
            ]

    class FakeConnection:
        def execute(self, sql, params):
            assert "SELECT key, value FROM app_state" in sql
            assert sql.count("?") == len(worker._BUDGET_KEYS)
            assert tuple(params) == worker._BUDGET_KEYS
            return FakeCursor()

    @contextmanager
    def fake_connect():
        yield FakeConnection()

    monkeypatch.setattr(database, "connect", fake_connect)
    assert worker._load_budget() == {
        worker._BUDGET_KEYS[0]: "2026-12-09",
        worker._BUDGET_KEYS[1]: "4",
    }


def test_automatic_scan_cycle_records_summary_and_protection(monkeypatch):
    from services import research_scanner_worker as worker
    import routers.strategy as strategy
    import services.market_data as market_data
    import services.fyers_data_socket as socket
    import core.journal as journal
    import monitoring.market_data_audit as market_audit
    import services.missed_trade_audit as missed_audit
    import monitoring.paper_session_evidence as evidence

    events = []
    evidence_rows = []
    decision = {"symbol": "NSE:AAA-EQ", "status": "SIGNAL", "reason": "qualified"}
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(market_data, "fyers_rest_budget_snapshot", lambda: {"remaining": 100})
    monkeypatch.setattr(strategy, "run_paper_strategy", lambda symbols: {
        "status": "RESEARCH_COMPLETE",
        "scan": {
            "status": "RESEARCH_COMPLETE",
            "signals": [decision],
            "universe_requested": 1,
            "universe_ranked": 1,
            "market_regime": {"regime": "TREND"},
            "scan_validation": {"status": "VALID"},
            "scan_coverage": {"requested": 1},
            "symbol_scan_timings": {"AAA": {"history": 0.1}},
        },
        "opened": [],
        "rejected": [{"symbol": "NSE:AAA-EQ", "reason": "FINAL_RISK_GATE"}],
    })
    monkeypatch.setattr(socket, "snapshot", lambda: {"connected": True})
    monkeypatch.setattr(market_audit, "audit_scan_cadence", lambda **kwargs: {"status": "VALID", "missed_cycles": 0})
    monkeypatch.setattr(market_audit, "audit_socket_feed", lambda *args, **kwargs: {"status": "VALID"})
    monkeypatch.setattr(journal, "append_event", lambda name, payload: events.append((name, payload)))
    monkeypatch.setattr(missed_audit, "build_execution_reconciliation", lambda decisions, opened, rejected: {
        "status": "VALID", "eligible_signal_count": len(decisions),
    })
    monkeypatch.setattr(evidence, "record_scan_cycle", lambda day, payload: evidence_rows.append((day, payload)))
    monkeypatch.setattr(worker, "update_scan_progress", lambda *args: None)

    worker._run_scan()
    state = worker.snapshot()

    assert [name for name, _ in events] == [
        "AUTOMATIC_PAPER_SCAN_SUMMARY", "MISSED_TRADE_PROTECTION_CYCLE",
    ]
    assert events[0][1]["live_orders_enabled"] is False
    assert events[1][1]["scanner_decision_count"] == 1
    assert state["last_status"] == "PAPER_ENTRIES_BLOCKED"
    assert state["last_paper_entries_rejected"] == 1
    assert state["last_audit_persisted"] == 2
    assert state["last_missed_trade_protection"]["audit_persisted"] is True
    assert state["last_market_data_audit_status"] == "VALID"
    assert state["last_scan_coverage"]["outcome_integrity"] == "SOURCE_ROWS_PRESENT"
    assert len(evidence_rows) == 1


def test_automatic_scan_reconstructs_missing_outcomes_and_handles_open_entries(monkeypatch):
    from services import research_scanner_worker as worker
    import routers.strategy as strategy
    import services.market_data as market_data
    import services.fyers_data_socket as socket
    import core.journal as journal
    import monitoring.market_data_audit as market_audit
    import services.missed_trade_audit as missed_audit
    import monitoring.paper_session_evidence as evidence

    events = []
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ"})
    monkeypatch.setattr(market_data, "fyers_rest_budget_snapshot", lambda: {})
    monkeypatch.setattr(strategy, "run_paper_strategy", lambda symbols: {
        "scan": {
            "status": "NO_SIGNALS",
            "signals": [],
            "universe_requested": 2,
            "scan_coverage": {"requested": 2, "symbol_skip_reasons": {"AAA": "NO_CANDLES"}},
        },
        "opened": [{"symbol": "NSE:AAA-EQ"}],
        "rejected": [],
    })
    monkeypatch.setattr(socket, "snapshot", lambda: {})
    monkeypatch.setattr(market_audit, "audit_scan_cadence", lambda **kwargs: {"status": "BASELINE", "missed_cycles": 2})
    monkeypatch.setattr(market_audit, "audit_socket_feed", lambda *args, **kwargs: {})
    monkeypatch.setattr(journal, "append_event", lambda name, payload: events.append(name))
    monkeypatch.setattr(missed_audit, "build_execution_reconciliation", lambda *args: {"status": "VALID"})
    monkeypatch.setattr(evidence, "record_scan_cycle", lambda *args: None)
    monkeypatch.setattr(worker, "update_scan_progress", lambda *args: None)

    worker._run_scan()
    state = worker.snapshot()

    assert state["last_status"] == "PAPER_ENTRIES_OPENED"
    assert state["last_scan_coverage"]["outcome_integrity"] == "MISSING_ROWS_RECONSTRUCTED_AS_DIAGNOSTICS"
    assert state["last_scan_coverage"]["diagnostic_rows_synthesized"] == 2
    assert state["last_missed_scan_cycles"] == 2
    assert state["last_paper_entries_opened"] == 1
    assert state["entry_authorized"] is False
    assert state["live_orders_enabled"] is False


def test_automatic_scan_audit_failures_are_reported_without_authorizing_entries(monkeypatch):
    from services import research_scanner_worker as worker
    import routers.strategy as strategy
    import services.market_data as market_data
    import services.fyers_data_socket as socket
    import core.journal as journal
    import monitoring.market_data_audit as market_audit
    import services.missed_trade_audit as missed_audit
    import monitoring.paper_session_evidence as evidence

    calls = {"append": 0}
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(market_data, "fyers_rest_budget_snapshot", lambda: {})
    monkeypatch.setattr(strategy, "run_paper_strategy", lambda symbols: {
        "scan": {"status": "WATCHLIST_ONLY", "signals": [
            {"symbol": "AAA", "status": "WATCHLIST_ONLY"}
        ], "universe_requested": 1},
        "opened": [], "rejected": [],
    })
    monkeypatch.setattr(socket, "snapshot", lambda: {})
    monkeypatch.setattr(market_audit, "audit_scan_cadence", lambda **kwargs: {})
    monkeypatch.setattr(market_audit, "audit_socket_feed", lambda *args, **kwargs: {})
    def fail_second_event(name, payload):
        calls["append"] += 1
        if calls["append"] == 2:
            raise OSError("journal unavailable")
    monkeypatch.setattr(journal, "append_event", fail_second_event)
    monkeypatch.setattr(missed_audit, "build_execution_reconciliation", lambda *args: {"status": "VALID"})
    monkeypatch.setattr(evidence, "record_scan_cycle", lambda *args: (_ for _ in ()).throw(OSError("evidence unavailable")))
    monkeypatch.setattr(worker, "update_scan_progress", lambda *args: None)

    worker._run_scan()
    state = worker.snapshot()

    assert state["last_scan_audit_status"] == "VALID"
    assert state["last_missed_trade_protection"]["status"] == "AUDIT_PERSISTENCE_FAILED"
    assert state["last_missed_trade_protection"]["audit_persisted"] is False
    assert state["last_status"] == "WATCHLIST_ONLY"
    assert state["entry_authorized"] is False
    assert state["live_orders_enabled"] is False


def _run_worker_iteration(monkeypatch, *, local_now, calendar, trading_day=True,
                         quota_paused=False, scans_today=0, readiness=None,
                         slot_acquired=True, run_scan=None, save_budget=None):
    import datetime as datetime_module
    from services import research_scanner_worker as worker
    import services.session_guard as session_guard
    import services.exchange_calendar as exchange_calendar

    class FixedDateTime(datetime_module.datetime):
        @classmethod
        def now(cls, tz=None):
            return local_now.astimezone(tz) if tz else local_now.replace(tzinfo=None)

    class OneIterationStop:
        def __init__(self):
            self.stopped = False
        def is_set(self):
            return self.stopped
        def wait(self, _seconds):
            self.stopped = True
        def set(self):
            self.stopped = True
        def clear(self):
            self.stopped = False

    monkeypatch.setattr(worker, "datetime", FixedDateTime)
    monkeypatch.setattr(worker, "_stop", OneIterationStop())
    monkeypatch.setattr(worker, "_load_budget", lambda: {
        worker._BUDGET_KEYS[0]: local_now.date().isoformat(),
        worker._BUDGET_KEYS[1]: str(scans_today),
        worker._BUDGET_KEYS[2]: "0",
        worker._BUDGET_KEYS[3]: "1" if quota_paused else "0",
    })
    worker._set(
        scan_date=local_now.date().isoformat(),
        scans_today=scans_today,
        quota_paused_date=local_now.date().isoformat() if quota_paused else None,
    )
    monkeypatch.setattr(worker, "_startup_scan_pending", True)
    monkeypatch.setattr(exchange_calendar, "load_nse_holidays", lambda: calendar)
    monkeypatch.setattr(session_guard, "session_policy", lambda _now: {"activity": "TEST_SESSION"})
    monkeypatch.setattr(session_guard, "is_nse_trading_day", lambda *_args: trading_day)
    monkeypatch.setattr(worker, "_check_market_data_readiness", lambda: readiness or {"status": "READY"})
    monkeypatch.setattr(worker, "_save_budget", save_budget or (lambda *args, **kwargs: None))
    monkeypatch.setattr(worker, "_run_scan", run_scan or (lambda: None))
    monkeypatch.setattr(worker, "acquire_scan_slot", lambda: slot_acquired)
    monkeypatch.setattr(worker, "release_scan_slot", lambda: None)

    worker._run()
    return worker.snapshot()


def test_worker_loop_waits_when_exchange_calendar_is_unavailable(monkeypatch):
    import datetime
    from services import research_scanner_worker as worker

    state = _run_worker_iteration(
        monkeypatch,
        local_now=datetime.datetime(2026, 12, 9, 10, 0, tzinfo=__import__("zoneinfo").ZoneInfo("Asia/Kolkata")),
        calendar={"available": False, "holidays": []},
    )
    assert state["last_status"] == "WAITING_FOR_MARKET_SESSION"
    assert "calendar" in state["last_reason"].lower()
    assert state["live_orders_enabled"] is False


def test_worker_loop_pauses_non_trading_days_and_outside_session(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo

    zone = ZoneInfo("Asia/Kolkata")
    not_trading = _run_worker_iteration(
        monkeypatch, local_now=datetime.datetime(2026, 12, 9, 10, 0, tzinfo=zone),
        calendar={"available": True, "holidays": []}, trading_day=False,
    )
    assert not_trading["last_status"] == "WAITING_FOR_MARKET_SESSION"
    assert "not a verified" in not_trading["last_reason"]

    outside = _run_worker_iteration(
        monkeypatch, local_now=datetime.datetime(2026, 12, 9, 8, 0, tzinfo=zone),
        calendar={"available": True, "holidays": []}, trading_day=True,
    )
    assert outside["last_status"] == "WAITING_FOR_MARKET_SESSION"
    assert "outside regular" in outside["last_reason"].lower()


def test_worker_loop_honors_quota_and_daily_scan_limits(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo

    now = datetime.datetime(2026, 12, 9, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    calendar = {"available": True, "holidays": []}
    quota = _run_worker_iteration(
        monkeypatch, local_now=now, calendar=calendar, quota_paused=True,
    )
    assert quota["last_status"] == "PAUSED_FYERS_QUOTA"

    from services import research_scanner_worker as worker
    limited = _run_worker_iteration(
        monkeypatch, local_now=now, calendar=calendar,
        scans_today=worker._MAX_SCANS_PER_SESSION,
    )
    assert limited["last_status"] == "DAILY_SCAN_LIMIT_REACHED"


def test_worker_loop_waits_when_market_data_readiness_is_blocked(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo

    state = _run_worker_iteration(
        monkeypatch,
        local_now=datetime.datetime(2026, 12, 9, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        calendar={"available": True, "holidays": []},
        readiness={"status": "WAITING_FOR_SOCKET", "reason": "socket recovering"},
    )
    assert state["last_status"] == "WAITING_FOR_MARKET_DATA"
    assert state["last_reason"] == "socket recovering"


def test_worker_loop_runs_startup_scan_and_persists_daily_budget(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker

    now = datetime.datetime(2026, 12, 9, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    calls = []
    state = _run_worker_iteration(
        monkeypatch, local_now=now, calendar={"available": True, "holidays": []},
        run_scan=lambda: calls.append("scan"),
        save_budget=lambda *args: calls.append(args),
    )
    assert calls[0] == "scan"
    assert calls[1][0] == now.date().isoformat()
    assert calls[1][1] == 1
    assert state["scans_today"] == 1
    assert state["startup_scan_pending"] is False
    assert state["live_orders_enabled"] is False


def test_worker_loop_skips_scan_when_another_scan_owns_slot(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker

    calls = []
    state = _run_worker_iteration(
        monkeypatch,
        local_now=datetime.datetime(2026, 12, 9, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
        calendar={"available": True, "holidays": []},
        slot_acquired=False,
    )
    assert state["last_status"] == "SCAN_ALREADY_RUNNING"
    assert state["scans_today"] == 0
    assert state["live_orders_enabled"] is False


def test_worker_loop_finalizes_session_evidence_after_market_close(monkeypatch):
    import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker
    import monitoring.paper_session_evidence as evidence

    finalized = []
    monkeypatch.setattr(evidence, "finalize_paper_session", lambda *args, **kwargs: finalized.append((args, kwargs)))
    state = _run_worker_iteration(
        monkeypatch,
        local_now=datetime.datetime(2026, 12, 9, 15, 40, tzinfo=ZoneInfo("Asia/Kolkata")),
        calendar={"available": True, "holidays": []},
        trading_day=True,
    )
    assert len(finalized) == 1
    assert finalized[0][0][0] == "2026-12-09"
    assert finalized[0][1]["exchange_session_verified"] is True
    assert state["last_status"] == "WAITING_FOR_MARKET_SESSION"



def test_scanner_slot_cannot_be_released_by_a_non_owner_thread():
    import threading
    from services import research_scanner_worker as worker

    assert worker.acquire_scan_slot() is True
    released = []
    thread = threading.Thread(target=lambda: released.append(worker.release_scan_slot()))
    thread.start()
    thread.join(timeout=2)

    assert released == [False]
    assert worker.acquire_scan_slot() is False
    assert worker.release_scan_slot() is True
    assert worker.acquire_scan_slot() is True
    assert worker.release_scan_slot() is True



def test_data_quality_readiness_blocks_unvalidated_strategy_session_prefix():
    from services.research_scanner_worker import _data_quality_readiness

    result = _data_quality_readiness({
        "status": "HEALTHY",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "VALID",
        "feed_diagnostics": {
            "strategy_session_prefix": {
                "status": "INCOMPLETE",
                "valid_symbols": 48,
                "expected_symbols": 26,
            }
        },
    })
    assert result["status"] == "WAITING_FOR_SESSION_PREFIX"
    assert "48/50" in result["reason"]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_session_prefix_bootstrap_advances_one_symbol_and_uses_one_day_history(monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker
    import services.market_data as market_data
    import services.fyers_history as history

    monkeypatch.setattr(market_data, "WATCHLIST", {
        "AAA": "NSE:AAA-EQ",
        "BBB": "NSE:BBB-EQ",
    })
    monkeypatch.setattr(worker, "_prefix_bootstrap_state", {
        "session_date": None, "attempts": {},
    })
    clock = iter((100.0, 101.0, 112.0))
    monkeypatch.setattr(worker.time, "monotonic", lambda: next(clock))
    observed = {"symbols": [], "valid": set()}

    def diagnostics(session_date):
        return [
            {"symbol": symbol, "resolution": "5", "status": "VALID"}
            for symbol in sorted(observed["valid"])
        ]

    history_fetches = []
    strategy_fetches = []

    def fetch_history(symbol, resolution, days, **kwargs):
        history_fetches.append((symbol, resolution, days, kwargs))
        return [{
            "timestamp": int(datetime(2026, 12, 10, 9, 15, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()),
            "open": "100", "high": "101", "low": "99", "close": "100.5", "volume": "1000",
        }]

    def fetch_strategy_history(symbol, resolution, days, **kwargs):
        strategy_fetches.append((symbol, resolution, days, kwargs))
        assert kwargs["require_session_prefix"] is True
        assert kwargs["force_history_refresh"] is False
        assert kwargs["refresh_incomplete_prefix"] is False
        observed["symbols"].append(symbol)
        observed["valid"].add(symbol)
        return []

    import services.fyers_data_socket as socket

    monkeypatch.setattr(history, "session_prefix_diagnostics", diagnostics)
    monkeypatch.setattr(history, "fetch_history", fetch_history)
    monkeypatch.setattr(history, "fetch_strategy_history", fetch_strategy_history)
    monkeypatch.setattr(
        socket, "record_history_bootstrap",
        lambda symbol, minutes, rows, **kwargs: len(rows)
        if kwargs.get("replace_existing") is True else 0,
    )
    quality = {"fresh_check_status": "VALID", "live_feed_status": "HEALTHY"}
    moment = datetime(2026, 12, 10, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    first = worker._bootstrap_one_session_prefix(quality, now=moment)
    throttled = worker._bootstrap_one_session_prefix(quality, now=moment)
    second = worker._bootstrap_one_session_prefix(quality, now=moment)

    assert observed["symbols"] == ["NSE:AAA-EQ", "NSE:BBB-EQ"]
    assert [row[0] for row in history_fetches] == ["NSE:AAA-EQ", "NSE:BBB-EQ"]
    assert all(row[1:3] == ("5", 1) and row[3]["use_cache"] is False for row in history_fetches)
    assert [row[0] for row in strategy_fetches] == ["NSE:AAA-EQ", "NSE:BBB-EQ"]
    assert first["status"] == "VALID"
    assert throttled["status"] == "COOLDOWN"
    assert second["status"] == "VALID"
    assert second["valid_symbols"] == 2
    assert first["entry_authorized"] is False
    assert second["live_orders_enabled"] is False


def test_session_prefix_bootstrap_applies_exponential_backoff_after_unusable_history(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker
    import services.market_data as market_data
    import services.fyers_history as history
    import services.fyers_data_socket as socket

    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    monkeypatch.setattr(worker, "_prefix_bootstrap_state", {
        "session_date": None, "attempts": {}, "failures": {},
    })
    clock = iter((100.0, 112.0, 173.0, 220.0))
    monkeypatch.setattr(worker.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(history, "session_prefix_diagnostics", lambda _day: [])
    calls = []
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: (
        calls.append(args[0]) or [{"timestamp": 1}]
    ))
    monkeypatch.setattr(socket, "record_history_bootstrap", lambda *args, **kwargs: 0)
    quality = {
        "fresh_check_status": "VALID",
        "live_feed_status": "HEALTHY",
    }
    moment = datetime(2026, 12, 10, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    first = worker._bootstrap_one_session_prefix(quality, now=moment)
    global_cooldown = worker._bootstrap_one_session_prefix(quality, now=moment)
    symbol_backoff = worker._bootstrap_one_session_prefix(quality, now=moment)
    retry_due = worker._bootstrap_one_session_prefix(quality, now=moment)

    assert first["status"] == "WAITING_FOR_COMPLETED_HISTORY"
    assert global_cooldown["status"] == "COOLDOWN"
    assert symbol_backoff["status"] == "COOLDOWN"
    assert retry_due["status"] == "WAITING_FOR_COMPLETED_HISTORY"
    assert calls == ["NSE:AAA-EQ", "NSE:AAA-EQ"]
    assert worker._prefix_bootstrap_state["failures"]["NSE:AAA-EQ"] == 2


def test_session_prefix_bootstrap_waits_until_first_five_minute_bar_is_complete(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker
    from services import fyers_history as history

    monkeypatch.setattr(history, "session_prefix_diagnostics", lambda day: [])
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: (
        (_ for _ in ()).throw(AssertionError("history must not be requested before 09:20"))
    ))
    quality = {"fresh_check_status": "VALID", "live_feed_status": "HEALTHY"}
    moment = datetime(2026, 12, 10, 9, 19, 59, tzinfo=ZoneInfo("Asia/Kolkata"))

    result = worker._bootstrap_one_session_prefix(quality, now=moment)

    assert result["status"] == "WAITING_FOR_FIRST_COMPLETED_5M_BAR"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_session_prefix_bootstrap_does_not_claim_success_when_no_history_bar_is_accepted(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.fyers_data_socket as socket
    from services import research_scanner_worker as worker
    from services import fyers_history as history

    monkeypatch.setattr(worker, "_prefix_bootstrap_state", {
        "session_date": None, "attempts": {},
    })
    monkeypatch.setattr(worker.time, "monotonic", lambda: 100.0)
    monkeypatch.setattr(history, "session_prefix_diagnostics", lambda day: [])
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [{"timestamp": 1}])
    monkeypatch.setattr(socket, "record_history_bootstrap", lambda *args, **kwargs: 0)
    monkeypatch.setattr(history, "fetch_strategy_history", lambda *args, **kwargs: (
        (_ for _ in ()).throw(AssertionError("strategy must not run without accepted history"))
    ))
    quality = {"fresh_check_status": "VALID", "live_feed_status": "HEALTHY"}
    moment = datetime(2026, 12, 10, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    result = worker._bootstrap_one_session_prefix(quality, now=moment)

    assert result["status"] == "WAITING_FOR_COMPLETED_HISTORY"
    assert result["bootstrap_bars_accepted"] == 0
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_session_prefix_bootstrap_does_not_fetch_without_fresh_live_quality(monkeypatch):
    from services import research_scanner_worker as worker

    monkeypatch.setattr(worker, "_bootstrap_one_session_prefix", lambda *args, **kwargs: (
        (_ for _ in ()).throw(AssertionError("not used"))
    ))
    result = worker._data_quality_readiness({
        "status": "HEALTHY",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "RUNNING",
    })
    assert result["status"] == "WAITING_FOR_DATA_QUALITY"
    assert result["entry_authorized"] is False



def test_market_data_readiness_bootstraps_prefix_even_when_socket_candles_pass(monkeypatch):
    _mock_completed_candle_history_bootstrap(monkeypatch)
    import services.fyers_connection as connection
    import services.fyers_data_socket as socket
    import routers.api as api
    import services.market_data as market_data
    import services.scanner as scanner
    from services import research_scanner_worker as worker

    monkeypatch.setattr(connection, "fyers_status", lambda: {"connected": True})
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "symbol_health": {
            "NSE:AAA-EQ": {"quote_fresh": True},
            "NSE:BBB-EQ": {"quote_fresh": True},
        },
    })
    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ"})
    quality = {
        "status": "HEALTHY",
        "live_feed_status": "HEALTHY",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "VALID",
        "feed_diagnostics": {
            "strategy_session_prefix": {
                "status": "INCOMPLETE", "valid_symbols": 1, "expected_symbols": 2,
            }
        },
    }
    monkeypatch.setattr(api, "data_feed_quality", lambda: quality)
    calls = []
    monkeypatch.setattr(worker, "_bootstrap_one_session_prefix", lambda current: (
        calls.append(current) or {"status": "INCOMPLETE", "entry_authorized": False}
    ))
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda: {"valid": True})

    result = worker._check_market_data_readiness()

    assert calls == [quality]
    assert result["status"] == "WAITING_FOR_SESSION_PREFIX"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_stale_5m_tail_is_refreshed_even_when_session_prefix_is_already_valid(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from services import research_scanner_worker as worker
    import services.market_data as market_data
    import services.fyers_history as history

    monkeypatch.setattr(market_data, "WATCHLIST", {
        "AAA": "NSE:AAA-EQ",
        "BBB": "NSE:BBB-EQ",
    })
    monkeypatch.setattr(worker, "_prefix_bootstrap_state", {
        "session_date": None, "attempts": {}, "last_attempt_at": None,
    })
    monkeypatch.setattr(worker.time, "monotonic", lambda: 100.0)
    prefix_rows = [
        {"symbol": "NSE:AAA-EQ", "resolution": "5", "status": "VALID"},
        {"symbol": "NSE:BBB-EQ", "resolution": "5", "status": "VALID"},
    ]
    monkeypatch.setattr(history, "session_prefix_diagnostics", lambda _day: prefix_rows)
    calls = []

    def fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs))
        return []

    monkeypatch.setattr(history, "fetch_history", fetch)
    monkeypatch.setattr(
        history, "fetch_strategy_history",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("A valid opening prefix must not trigger prefix repair.")
        ),
    )
    quality = {
        "fresh_check_status": "VALID",
        "live_feed_status": "HEALTHY",
        "scanner_missing_5m_symbols": ["NSE:AAA-EQ"],
    }
    moment = datetime(2026, 12, 10, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    result = worker._bootstrap_one_session_prefix(quality, now=moment)

    assert result["status"] == "WAITING_FOR_COMPLETED_HISTORY"
    assert result["refresh_kind"] == "FRESH_5M_TAIL"
    assert result["bootstrap_bars_accepted"] == 0
    assert result["symbol"] == "NSE:AAA-EQ"
    assert len(calls) == 1
    assert calls[0][1:3] == ("5", 1)
    assert calls[0][3]["use_cache"] is False
    assert calls[0][3]["end_date"] == moment.date()
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_prefix_bootstrap_retry_backoff_starts_at_60_seconds_and_caps_at_15_minutes():
    from services.research_scanner_worker import _prefix_bootstrap_retry_delay
    assert _prefix_bootstrap_retry_delay(0) == 60.0
    assert [_prefix_bootstrap_retry_delay(n) for n in range(1,5)] == [120.0,240.0,480.0,900.0]
    assert _prefix_bootstrap_retry_delay(8) == 900.0
