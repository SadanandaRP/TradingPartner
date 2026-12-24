"""Persistent kill-switch and explicit operator recovery tests."""
from types import SimpleNamespace

import pytest

import core.database as database
from core.database import initialize_database


def test_freeze_survives_new_database_connection_and_blocks_paper_entry(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "session-recovery.db")),
    )
    initialize_database()

    from core.database import connect
    from recovery.kill_switch import activate, entries_blocked
    from services.paper_broker import open_position
    import services.risk as risk
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "weekly_available": True, "weekly_halted": False,
        "journal_available": True, "realized_net_pnl": 0,
        "unrealized_net_pnl": 0, "losing_trades": 0,
        "consecutive_losses": 0, "weekly_loss_pct": 0,
    })

    with connect() as db:
        activate(db, level="STRATEGY", actor="test-suite", reason="recovery test freeze")

    # A new connection proves the freeze is persisted, not just in process memory.
    with connect() as db:
        assert entries_blocked(db) is True

    with pytest.raises(ValueError, match="HIERARCHICAL_KILL_SWITCH"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100.00", "100.05", "98.00", "104.00", tick_size="0.05"
        )


def test_recovery_requires_reconciliation_integrity_and_explicit_authorization(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "recovery-gates.db")),
    )
    initialize_database()

    from core.database import connect
    from recovery.kill_switch import activate, entries_blocked, recovery_authorized

    with connect() as db:
        activate(db, level="ACCOUNT_FREEZE", actor="test-suite", reason="recovery gate test")
        assert recovery_authorized(
            db, actor="operator", reconciliation_complete=False,
            integrity_valid=True, explicit_authorization=True,
        ) is False
        assert entries_blocked(db) is True
        assert recovery_authorized(
            db, actor="operator", reconciliation_complete=True,
            integrity_valid=True, explicit_authorization=True,
        ) is True
        assert entries_blocked(db) is False
