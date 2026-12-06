from __future__ import annotations

import json

from core.config import settings
from core.database import initialize_database
from core.journal import verify_chain
from monitoring.paper_session_evidence import (
    finalize_paper_session,
    get_paper_session_evidence,
    record_scan_cycle,
)


def _use_temp_database(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "database_path", str(tmp_path / "paper-evidence.sqlite3"))
    initialize_database()


def test_scan_cycles_are_aggregated_without_authorizing_entries(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    record_scan_cycle(date, {
        "scan_cycle_id": "cycle-1",
        "feed_audit": {"status": "VALID", "expected_symbols": 28, "fresh_quotes": 28},
        "scan_cadence_audit": {"missed_cycles": 0},
        "signal_count": 2,
        "paper_entries_opened": 1,
        "paper_entries_rejected": 1,
    })
    record_scan_cycle(date, {
        "scan_cycle_id": "cycle-2",
        "feed_audit": {"status": "DEGRADED", "expected_symbols": 28, "fresh_quotes": 20},
        "scan_cadence_audit": {"missed_cycles": 2},
        "signal_count": 1,
        "paper_entries_opened": 0,
        "paper_entries_rejected": 1,
    })

    evidence = get_paper_session_evidence(date)
    assert evidence["cycles"] == 2
    assert evidence["valid_feed_cycles"] == 1
    assert evidence["degraded_feed_cycles"] == 1
    assert evidence["missed_scan_cycles"] == 2
    assert evidence["signals"] == 3
    assert evidence["paper_entries_opened"] == 1
    assert evidence["paper_entries_rejected"] == 2
    assert evidence["last_fresh_quotes"] == 20
    assert evidence["entry_authorized"] is False
    assert evidence["live_orders_enabled"] is False


def test_session_finalization_is_idempotent_and_journaled(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    record_scan_cycle(date, {
        "scan_cycle_id": "cycle-1",
        "feed_audit": {"status": "VALID", "expected_symbols": 28, "fresh_quotes": 28},
        "scan_cadence_audit": {"missed_cycles": 0},
        "signal_count": 0,
        "paper_entries_opened": 0,
        "paper_entries_rejected": 0,
    })

    first = finalize_paper_session(date, exchange_session_verified=True)
    second = finalize_paper_session(date, exchange_session_verified=True)

    assert first["finalized"] is True
    assert first["session_evidence_status"] == "COLLECTED_REQUIRES_REVIEW"
    assert first["feed_health_ratio"] == 1.0
    assert second == first
    assert verify_chain()["valid"] is True


def test_no_scan_data_is_finalized_as_insufficient_not_pass(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    evidence = finalize_paper_session("2026-12-07", exchange_session_verified=True)

    assert evidence["cycles"] == 0
    assert evidence["session_evidence_status"] == "INSUFFICIENT_SESSION_EVIDENCE"
    assert evidence["feed_health_ratio"] is None
    assert evidence["entry_authorized"] is False
    assert evidence["live_orders_enabled"] is False


def test_finalized_session_rejects_late_scan_mutation(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    finalize_paper_session(date, exchange_session_verified=True)

    try:
        record_scan_cycle(date, {"feed_audit": {"status": "VALID"}})
    except ValueError as exc:
        assert "ALREADY_FINALIZED" in str(exc)
    else:
        raise AssertionError("Finalized evidence must be immutable")
