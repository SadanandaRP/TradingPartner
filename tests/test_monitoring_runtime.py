from types import SimpleNamespace
from decimal import Decimal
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

def test_runtime_drawdown_starts_from_account_equity_not_zero(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"drawdown.db")))
    initialize_database()
    from services.paper_broker import open_position,close_position
    position=open_position("NSE:LOSS-EQ","LONG",1,"99","100","95","110",strategy_managed=True)
    close_position(position["position_id"],"90","91","TEST_LOSS")
    result=current_strategy_health()
    assert result["closed_strategy_trades"]==1
    assert Decimal(result["max_observed_drawdown_pct"])>0
    assert result["strategy_health"]=="WATCH"
    assert result["entries_allowed"] is False
