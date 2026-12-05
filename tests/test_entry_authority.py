from types import SimpleNamespace
import pytest
import core.database as database
from core.database import initialize_database
from services.entry_authority import authorize_paper_entry
from recovery.kill_switch import activate

@pytest.fixture
def isolated_db(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"authority.db")))
    initialize_database()

def valid_quote():
    return {"last_trade_age_seconds":1,"spread_pct":"0.04","volume":10000,
            "entry_eligible":True,"bid":"99.95","ask":"100.00",
            "bid_depth_qty":1000,"ask_depth_qty":1000}

def test_phase_one_paper_authority_requires_valid_data(isolated_db):
    result=authorize_paper_entry(quote=valid_quote())
    assert result["authorized"] is True
    assert result["risk_cap_pct"]=="0.50"
    assert result["live_orders_enabled"] is False

def test_authority_blocks_stale_or_degraded_data(isolated_db):
    q=valid_quote();q["last_trade_age_seconds"]=30
    result=authorize_paper_entry(quote=q)
    assert result["authorized"] is False
    assert "data_quality" in result["failed_gates"]

def test_authority_blocks_kill_switch_and_health_failure(isolated_db):
    from core.database import connect
    with connect() as db: activate(db,level="EXECUTION_GATEWAY",actor="test",reason="freeze")
    result=authorize_paper_entry(quote=valid_quote(),strategy_health="SUSPENDED")
    assert result["authorized"] is False
    assert {"kill_switch","strategy_health"}.issubset(set(result["failed_gates"]))

def test_authority_blocks_calibration_failure_and_non_phase_one(isolated_db):
    assert not authorize_paper_entry(quote=valid_quote(),risk_model_status="CALIBRATION_FAILURE")["authorized"]
    assert not authorize_paper_entry(quote=valid_quote(),phase="PHASE_2_TIER_1")["authorized"]

def test_authority_blocks_when_verified_l2_depth_is_unavailable(isolated_db):
    q=valid_quote();q.pop("bid_depth_qty");q.pop("ask_depth_qty")
    result=authorize_paper_entry(quote=q)
    assert result["authorized"] is False
    assert "execution_depth" in result["failed_gates"]
