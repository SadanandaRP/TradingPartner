import pytest
from types import SimpleNamespace
import core.database as database
from core.database import initialize_database
from services.paper_broker import open_position
from recovery.kill_switch import activate

@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "paper.db")))
    initialize_database()
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import json
    week = datetime.now(ZoneInfo("Asia/Kolkata")).date().isocalendar()
    weekly_state = {
        "week_key": f"{week.year}-W{week.week:02d}",
        "starting_equity": "100000", "loss_pct": "0", "halted": False,
    }
    with database.connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
            ("paper_weekly_risk_state", json.dumps(weekly_state)),
        )
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
            ("paper_account_starting_capital", "100000"),
        )
    import services.risk as risk
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "weekly_available": True, "weekly_halted": False,
        "journal_available": True, "realized_net_pnl": 0,
        "unrealized_net_pnl": 0, "losing_trades": 0,
        "consecutive_losses": 0, "weekly_loss_pct": 0,
    })

def test_paper_broker_enforces_hierarchical_kill_switch(isolated_db):
    from core.database import connect
    with connect() as db:
        activate(db, level="STRATEGY", actor="test", reason="test freeze")
    with pytest.raises(ValueError, match="HIERARCHICAL_KILL_SWITCH"):
        open_position("NSE:TEST", "LONG", 1, "99", "100", "95", "110")

def test_paper_broker_rejects_crossed_or_nonfinite_quotes(isolated_db):
    with pytest.raises(ValueError, match="Crossed quote"):
        open_position("NSE:TEST", "LONG", 1, "101", "100", "95", "110")
    with pytest.raises(ValueError, match="finite"):
        open_position("NSE:TEST", "LONG", 1, "99", "NaN", "95", "110")

def test_paper_broker_enforces_duplicate_symbol_inside_transaction(isolated_db):
    open_position("NSE:TEST", "LONG", 1, "99", "100", "95", "110")
    with pytest.raises(ValueError, match="SYMBOL_ALREADY_HAS_OPEN_POSITION"):
        open_position("NSE:TEST", "LONG", 1, "99", "100", "95", "110")

def test_legacy_dashboard_kill_switch_is_seen_by_central_authority(isolated_db):
    from core.database import connect
    from recovery.kill_switch import entries_blocked
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True

def test_operator_recovery_clears_legacy_and_hierarchical_switches_atomically(isolated_db):
    from core.database import connect
    from recovery.kill_switch import activate,entries_blocked,recovery_authorized
    with connect() as db:
        activate(db,level="ACCOUNT_FREEZE",actor="test",reason="freeze")
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True
        assert recovery_authorized(db,actor="operator",reconciliation_complete=True,
            integrity_valid=True,explicit_authorization=True) is True
        assert entries_blocked(db) is False

def test_operator_recovery_clears_legacy_only_freeze(isolated_db):
    from core.database import connect
    from recovery.kill_switch import entries_blocked,recovery_authorized
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True
        assert recovery_authorized(db,actor="operator",reconciliation_complete=True,
            integrity_valid=True,explicit_authorization=True) is True
        assert entries_blocked(db) is False
        assert db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()["value"]=="OFF"


def test_paper_broker_enforces_two_open_position_slot_limit(isolated_db):
    open_position("NSE:AAA-EQ", "LONG", 1, "99", "100", "95", "110")
    open_position("NSE:BBB-EQ", "LONG", 1, "99", "100", "95", "110")
    with pytest.raises(ValueError, match="max two open slots"):
        open_position("NSE:CCC-EQ", "LONG", 1, "99", "100", "95", "110")
    from services.paper_broker import positions
    assert sum(p["status"] == "OPEN" for p in positions()) == 2


def test_paper_broker_refuses_live_mode_configuration(isolated_db, monkeypatch):
    from types import SimpleNamespace
    import services.paper_broker as broker

    monkeypatch.setattr(
        broker, "settings",
        SimpleNamespace(paper_only=False, live_orders_enabled=True),
    )
    with pytest.raises(RuntimeError, match="outside PAPER_ONLY mode"):
        open_position("NSE:AAA-EQ", "LONG", 1, "99", "100", "95", "110")
