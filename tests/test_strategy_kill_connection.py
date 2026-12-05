from types import SimpleNamespace
import core.database as database
from core.database import initialize_database,connect
from recovery.kill_switch import activate
from routers.strategy import _active_kill_levels

def test_strategy_scanner_reads_hierarchical_kill_switch(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"scan-kill.db")))
    initialize_database()
    assert _active_kill_levels()==[]
    with connect() as db:
        activate(db,level="STRATEGY",actor="test",reason="strategy stop")
    assert _active_kill_levels()==["STRATEGY"]

def test_strategy_scanner_fails_closed_if_kill_state_database_is_unavailable(monkeypatch):
    def fail():raise RuntimeError("database unavailable")
    monkeypatch.setattr("routers.strategy.connect",fail)
    assert _active_kill_levels()==["DATABASE_UNAVAILABLE"]
