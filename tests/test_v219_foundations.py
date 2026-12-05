import sqlite3
from decimal import Decimal
import pytest
from research_governance.registry import register, decide, canonical_hash
from execution.execution_quality import Level, walk_book, limit_order_fill
from monitoring.data_quality import assess_quality
from monitoring.strategy_health import classify_health
from risk.portfolio_liquidity import portfolio_liquidity_check
from recovery.kill_switch import initialize, activate, entries_blocked, recovery_authorized

def test_hypothesis_registry_and_independent_decision():
    db=sqlite3.connect(":memory:")
    item=register(db,hypothesis="Reduce slippage",reason="Observed cost drift",
      expected_improvement="Lower implementation shortfall",parameters={"spread":".08"},
      development_period="2025-01-01/2025-12-31",experiment_count=2,
      failure_conditions="PF falls",acceptance_criteria="Net PF improves",
      rejection_criteria="Expectancy declines",strategy_version="21.9.1")
    assert item["configuration_hash"]==canonical_hash({"spread":".08"})
    with pytest.raises(ValueError):
      decide(db,experiment_id=item["experiment_id"],decision="ACCEPTED",reviewer="",evidence={"report":"x"})
    decide(db,experiment_id=item["experiment_id"],decision="REJECTED",reviewer="independent-reviewer",evidence={"report":"sha256"})
    with pytest.raises(ValueError):
      decide(db,experiment_id=item["experiment_id"],decision="ACCEPTED",reviewer="other",evidence={"report":"x"})

def test_l2_depth_and_limit_touch_are_conservative():
    fill=walk_book("BUY",100,[Level(Decimal("101"),50)],"100")
    assert fill.status=="PARTIAL" and fill.filled_quantity==50 and fill.unfilled_quantity==50
    nofill=limit_order_fill(limit_price="100",observed_executions=["100"],quantity=10)
    assert nofill.status=="UNFILLED_NO_TRADE_THROUGH"

def test_data_quality_hard_failure_cannot_be_offset_by_score():
    result=assess_quality(age_seconds=1,spread_valid=False,missing=0)
    assert result["status"]=="INVALID" and not result["entries_allowed"]

def test_health_never_increases_risk():
    result=classify_health(trades=60,expectancy_r="0.2",profit_factor="1.4",
      drawdown_pct="5",expected_drawdown_pct="4",rejection_rate="0.01",
      slippage_deterioration_bps="1",data_quality_valid=True)
    assert result["strategy_health"]=="HEALTHY" and not result["risk_increase_allowed"]
    assert not classify_health(trades=5,expectancy_r="2",profit_factor="3",
      drawdown_pct="0",expected_drawdown_pct="0",rejection_rate="0",
      slippage_deterioration_bps="0",data_quality_valid=True)["entries_allowed"]

def test_portfolio_liquidity_missing_depth_fails_closed():
    result=portfolio_liquidity_check([{"symbol":"NSE:ABC","quantity":100,
      "exit_depth_quantity":None,"observed_5m_volume":1000}],stressed_spread_bps="20")
    assert result["status"]=="FAIL" and not result["entries_allowed"]

def test_kill_switch_requires_reconciliation_for_recovery():
    db=sqlite3.connect(":memory:")
    initialize(db); activate(db,level="EXECUTION_GATEWAY",actor="test",reason="chaos test")
    assert entries_blocked(db)
    assert not recovery_authorized(db,actor="operator",reconciliation_complete=False,integrity_valid=True,explicit_authorization=True)
    assert recovery_authorized(db,actor="operator",reconciliation_complete=True,integrity_valid=True,explicit_authorization=True)
    assert not entries_blocked(db)
