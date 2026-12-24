import pytest
from types import SimpleNamespace
from decimal import Decimal
import core.database as database
from core.database import initialize_database
from monitoring.runtime import current_strategy_health


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})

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
    from datetime import datetime, timezone, timedelta
    from core.database import connect
    now = datetime.now(timezone.utc)
    with connect() as db:
        db.execute("INSERT INTO app_state(key,value) VALUES('paper_account_starting_capital','100000')")
        db.execute("""INSERT INTO positions(
            position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,
            opened_at,closed_at,net_pnl,initial_stop_loss,strategy_managed
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",(
            "PAPER-RUNTIME-LOSS","NSE:LOSS-EQ","LONG",1,"100","95","112","CLOSED",
            (now-timedelta(minutes=5)).isoformat(),now.isoformat(),"-10","95",1,
        ))
    result=current_strategy_health()
    assert result["closed_strategy_trades"]==1
    assert Decimal(result["max_observed_drawdown_pct"])>0
    assert result["strategy_health"]=="WATCH"
    assert result["entries_allowed"] is False



def test_runtime_uses_persisted_paper_account_capital_not_changed_environment(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"persisted-capital.db")))
    initialize_database()
    from datetime import datetime, timezone, timedelta
    from core.database import connect
    now = datetime.now(timezone.utc)
    pnl = "-10"
    with connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES('paper_account_starting_capital','200000')"
        )
        db.execute("""INSERT INTO positions(
            position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,
            opened_at,closed_at,net_pnl,initial_stop_loss,strategy_managed
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",(
            "PAPER-PERSISTED-CAPITAL","NSE:BASELINE-EQ","LONG",1,"100","95","112","CLOSED",
            (now-timedelta(minutes=5)).isoformat(),now.isoformat(),pnl,"95",1,
        ))

    import services.paper_performance as performance
    monkeypatch.setattr(performance,"get_starting_capital",lambda:Decimal("999999"))
    result=current_strategy_health()
    assert result["account_equity_from_starting_capital"] == str(Decimal("200000")+Decimal(str(pnl)))
    assert result["paper_capital_configured"] is True
    assert "No observed execution slippage series" in result["diagnostic_limitations"]
    assert "Signal frequency baseline is not yet persisted" in result["diagnostic_limitations"]

