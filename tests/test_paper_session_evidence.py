from __future__ import annotations

import sqlite3

from core import database, journal
from monitoring import paper_session_evidence as evidence


def _use_temp_database(monkeypatch, tmp_path):
    path = tmp_path / "paper-evidence.sqlite3"

    def connect():
        db = sqlite3.connect(path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    monkeypatch.setattr(database, "connect", connect)
    monkeypatch.setattr(journal, "connect", connect)
    monkeypatch.setattr(evidence, "connect", connect)
    database.initialize_database()


def test_scan_cycles_are_aggregated_without_authorizing_entries(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    evidence.record_scan_cycle(date, {
        "scan_cycle_id": "cycle-1",
        "feed_audit": {"status": "VALID", "expected_symbols": 28, "fresh_quotes": 28},
        "scan_cadence_audit": {"missed_cycles": 0},
        "signal_count": 2,
        "paper_entries_opened": 1,
        "paper_entries_rejected": 1,
    })
    evidence.record_scan_cycle(date, {
        "scan_cycle_id": "cycle-2",
        "feed_audit": {"status": "DEGRADED", "expected_symbols": 28, "fresh_quotes": 20},
        "scan_cadence_audit": {"missed_cycles": 2},
        "signal_count": 1,
        "paper_entries_opened": 0,
        "paper_entries_rejected": 1,
    })

    result = evidence.get_paper_session_evidence(date)
    assert result["cycles"] == 2
    assert result["valid_feed_cycles"] == 1
    assert result["degraded_feed_cycles"] == 1
    assert result["missed_scan_cycles"] == 2
    assert result["signals"] == 3
    assert result["paper_entries_opened"] == 1
    assert result["paper_entries_rejected"] == 2
    assert result["signal_opportunity_cycles"] == {"zero": 0, "one": 1, "two_or_more": 1}
    assert result["paper_entry_cycles"] == {"zero": 1, "one": 1, "two": 0}
    assert result["max_signals_in_cycle"] == 2
    assert result["max_paper_entries_in_cycle"] == 1
    assert result["last_fresh_quotes"] == 20
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_session_finalization_is_idempotent_and_journaled(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    evidence.record_scan_cycle(date, {
        "scan_cycle_id": "cycle-1",
        "feed_audit": {"status": "VALID", "expected_symbols": 28, "fresh_quotes": 28},
        "scan_cadence_audit": {"missed_cycles": 0},
        "signal_count": 0,
        "paper_entries_opened": 0,
        "paper_entries_rejected": 0,
    })

    first = evidence.finalize_paper_session(date, exchange_session_verified=True)
    second = evidence.finalize_paper_session(date, exchange_session_verified=True)

    assert first["finalized"] is True
    assert first["session_evidence_status"] == "COLLECTED_REQUIRES_REVIEW"
    assert first["feed_health_ratio"] == 1.0
    assert second == first
    assert journal.verify_chain()["valid"] is True


def test_no_scan_data_is_finalized_as_insufficient_not_pass(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    result = evidence.finalize_paper_session("2026-12-07", exchange_session_verified=True)

    assert result["cycles"] == 0
    assert result["session_evidence_status"] == "INSUFFICIENT_SESSION_EVIDENCE"
    assert result["feed_health_ratio"] is None
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_finalized_session_rejects_late_scan_mutation(monkeypatch, tmp_path):
    _use_temp_database(monkeypatch, tmp_path)
    date = "2026-12-07"
    evidence.finalize_paper_session(date, exchange_session_verified=True)

    try:
        evidence.record_scan_cycle(date, {"feed_audit": {"status": "VALID"}})
    except ValueError as exc:
        assert "ALREADY_FINALIZED" in str(exc)
    else:
        raise AssertionError("Finalized evidence must be immutable")
