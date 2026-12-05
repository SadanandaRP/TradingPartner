import pytest
from execution.market_impact import estimate_market_impact
from execution.slippage_model import create_model
from risk.fhs_validation import assess_fhs_readiness, stationary_block_bootstrap
from risk.concentration_guard import assess_concentration
from monitoring.degradation_detector import detect_degradation
from recovery.release_rollback import stage_policy, rollback_decision

def test_impact_without_depth_fails_closed():
    x=estimate_market_impact(order_qty=100,visible_depth=None,spread_bps="5",volatility_bps="20",depth_available=False)
    assert not x["entries_allowed"] and x["status"]=="DEGRADED"

def test_slippage_model_is_versioned_and_never_release_approved():
    x=create_model(version="1",spread_multiplier="1.5",volatility_multiplier="2",
      impact_multiplier="1.2",calibration_dataset_hash="abc",reviewer="independent",approved=True)
    assert x["usable_for_release"] is False

def test_fhs_insufficient_data_blocks_exposure():
    x=assess_fhs_readiness(aligned_sessions=1599,licensed_dataset=True,
      volatility_diagnostics_pass=True,correlation_diagnostics_pass=True,
      exceedance_test_pass=True,conditional_coverage_pass=True,calibrated_at="now")
    assert x["risk_model_status"]=="INSUFFICIENT_DATA" and not x["new_entries_allowed"]
    assert stationary_block_bootstrap([0]*100)["status"]=="INSUFFICIENT_DATA"

def test_concentration_guard():
    x=assess_concentration([
      {"symbol":"A","sector":"BANK","side":"LONG","notional":"80"},
      {"symbol":"B","sector":"BANK","side":"LONG","notional":"20"}])
    assert x["status"]=="FAIL"

def test_degradation_minimum_sample_guard():
    x=detect_degradation(rolling_r=[1,-1],expected_drawdown_pct="5",current_drawdown_pct="1",
      signal_frequency_ratio="1",rejection_rate="0",slippage_deterioration_bps="0",
      long_expectancy_r="0",short_expectancy_r="0",regime_metrics={},data_quality_valid=True)
    assert x["strategy_health"]=="WATCH" and not x["entries_allowed"]

def test_stages_never_enable_live_orders():
    assert stage_policy("D")["live_orders_enabled"] is False
    assert rollback_decision(reconciliation_complete=False,journal_valid=True,data_valid=True,
      risk_valid=True,independent_approval=True,operator_authorized=True)["decision"].startswith("ROLLBACK")

def test_concentration_uses_account_equity_not_gross_position_total():
    single=assess_concentration([
      {"symbol":"A","sector":"IT","side":"LONG","notional":"800"}],portfolio_equity="5000")
    assert single["status"]=="PASS"
    assert single["denominator_basis"]=="PORTFOLIO_EQUITY"
    same_sector=assess_concentration([
      {"symbol":"A","sector":"BANK","side":"LONG","notional":"1000"},
      {"symbol":"B","sector":"BANK","side":"LONG","notional":"1000"}],
      portfolio_equity="5000",correlation_matrix={"A":{"B":{"corr_60d":"0.2","corr_15m":"0.1"}}})
    assert same_sector["status"]=="FAIL"
    assert "sector:BANK" in same_sector["violations"]

def test_concentration_fails_closed_when_pairwise_correlation_is_missing():
    result=assess_concentration([
      {"symbol":"A","sector":"IT","side":"LONG","notional":"500"},
      {"symbol":"B","sector":"BANK","side":"SHORT","notional":"500"}],
      portfolio_equity="5000")
    assert result["status"]=="FAIL"
    assert any(x.startswith("correlation_data_missing") for x in result["violations"])
