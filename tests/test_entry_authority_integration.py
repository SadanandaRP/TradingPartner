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
