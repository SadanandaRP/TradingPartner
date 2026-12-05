from types import SimpleNamespace
import core.database as database
from core.database import initialize_database
from monitoring.runtime import current_strategy_health

def test_runtime_degradation_monitor_reads_real_ledger_and_discloses_missing_dimensions(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"health.db")))
    initialize_database()
    result=current_strategy_health()
    assert result["strategy_health"]=="WATCH"
    assert result["closed_strategy_trades"]==0
    assert "No persisted regime attribution" in result["diagnostic_limitations"]
