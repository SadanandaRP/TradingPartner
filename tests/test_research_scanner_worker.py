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



def test_scan_cycle_association_requires_matching_id_and_utc_start_timestamp():
    from services.research_scanner_worker import _scan_cycle_matches

    result = {
        "scan_cycle_id": "cycle-new",
        "scan_started_at": "2026-12-09T04:40:00+00:00",
    }
    assert _scan_cycle_matches(result, "cycle-new", "2026-12-09T04:40:00+00:00")
    assert not _scan_cycle_matches(result, "cycle-old", "2026-12-09T04:40:00+00:00")
    assert not _scan_cycle_matches(result, "cycle-new", "2026-12-09T04:35:00+00:00")
    assert not _scan_cycle_matches({}, "cycle-new", "2026-12-09T04:40:00+00:00")
