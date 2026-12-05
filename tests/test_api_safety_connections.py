from types import SimpleNamespace
import pytest
import core.database as database
from core.database import initialize_database,connect
from recovery.kill_switch import entries_blocked

def test_dashboard_kill_switch_activates_hierarchy_and_journal_atomically(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"kill.db")))
    initialize_database()
    from routers.api import kill
    result=kill()
    assert result["hierarchical_level"]=="ACCOUNT_FREEZE"
    with connect() as db:
        assert entries_blocked(db) is True
        assert db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()["value"]=="ON"
        assert db.execute("SELECT COUNT(*) FROM journal WHERE event_type='OPERATOR_KILL_SWITCH'").fetchone()[0]==1

def test_dashboard_kill_switch_rolls_back_if_journal_append_fails(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"kill-rollback.db")))
    initialize_database()
    import routers.api as api
    def fail(*args,**kwargs):raise RuntimeError("journal failure")
    monkeypatch.setattr(api,"append_event_in_transaction",fail)
    with pytest.raises(RuntimeError,match="journal failure"):api.kill()
    with connect() as db:
        assert entries_blocked(db) is False
        row=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
        assert row is None or row["value"]!="ON"
        assert db.execute("SELECT COUNT(*) FROM journal WHERE event_type='OPERATOR_KILL_SWITCH'").fetchone()[0]==0
