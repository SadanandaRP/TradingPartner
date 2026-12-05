from types import SimpleNamespace
import core.database as database
from core.database import initialize_database
from services.entry_authority import authorize_paper_entry

def test_entry_authority_blocks_until_health_monitoring_has_verified_sample_and_telemetry(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"health-gate.db")))
    initialize_database()
    result=authorize_paper_entry(quote={
      "last_trade_age_seconds":1,"spread_pct":"0.04","volume":10000,
      "bid":"99.95","ask":"100.00","bid_depth_qty":1000,"ask_depth_qty":1000})
    assert result["authorized"] is False
    assert "strategy_health" in result["failed_gates"]
    assert result["gates"]["strategy_health"]["reason"]=="REQUIRED_MONITORING_TELEMETRY_UNAVAILABLE"

def test_explicit_health_label_cannot_bypass_verified_health_decision(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"health-label.db")))
    initialize_database()
    result=authorize_paper_entry(quote={
      "last_trade_age_seconds":1,"spread_pct":"0.04","volume":10000,
      "bid":"99.95","ask":"100.00","bid_depth_qty":1000,"ask_depth_qty":1000},
      strategy_health="HEALTHY")
    assert result["authorized"] is False
    assert "strategy_health" in result["failed_gates"]
