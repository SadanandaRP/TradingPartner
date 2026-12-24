from decimal import Decimal
from types import SimpleNamespace
import core.database as database
from core.database import initialize_database
from services.risk import assess_new_entry

def _setup(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"risk-concentration.db")))
    initialize_database()

def test_phase_one_entry_uses_account_equity_concentration_denominator(tmp_path,monkeypatch):
    _setup(tmp_path,monkeypatch)
    result=assess_new_entry(1,"100","99",[],equity="20000",target_price="103",
        side="LONG",symbol="RELIANCE",sector="ENERGY",atr14="0.5",
        liquidity_positions=[{"symbol":"RELIANCE","side":"LONG","quantity":1,
            "exit_depth_quantity":100,"observed_5m_volume":"1000"}],observed_spread_bps="5")
    assert result["concentration"]["denominator_basis"]=="PORTFOLIO_EQUITY"
    assert result["concentration"]["entries_allowed"] is True
    assert result["approved"] is True

def test_second_position_requires_observed_pairwise_correlation(tmp_path,monkeypatch):
    _setup(tmp_path,monkeypatch)
    existing=[{"status":"OPEN","symbol":"TCS","side":"SHORT","entry_price":"100","quantity":1}]
    result=assess_new_entry(1,"100","99",existing,equity="20000",target_price="102",
        side="LONG",symbol="RELIANCE",sector="ENERGY",atr14="0.5",
        liquidity_positions=[
            {"symbol":"TCS","side":"SHORT","quantity":1,"exit_depth_quantity":100,"observed_5m_volume":"1000"},
            {"symbol":"RELIANCE","side":"LONG","quantity":1,"exit_depth_quantity":100,"observed_5m_volume":"1000"}],
        observed_spread_bps="5")
    assert result["approved"] is False
    assert "PORTFOLIO_CONCENTRATION_OR_CORRELATION" in result["reasons"]
    assert any(x.startswith("correlation_data_missing") for x in result["concentration"]["violations"])

def test_entry_fails_closed_when_portfolio_liquidity_observations_are_missing(tmp_path,monkeypatch):
    _setup(tmp_path,monkeypatch)
    result=assess_new_entry(1,"100","99",[],equity="20000",target_price="102",
        side="LONG",symbol="RELIANCE",sector="ENERGY",atr14="0.5")
    assert result["approved"] is False
    assert "PORTFOLIO_LIQUIDITY_DATA_UNAVAILABLE" in result["reasons"]

def test_portfolio_liquidity_uses_stressed_volume_not_raw_volume():
    from risk.portfolio_liquidity import portfolio_liquidity_check
    result=portfolio_liquidity_check([{"symbol":"A","side":"LONG","quantity":10,
        "exit_depth_quantity":20,"observed_5m_volume":"100"}],observed_spread_bps="5",
        participation_cap="0.02",volume_stress_multiplier="0.50")
    row=result["positions"][0]
    assert row["observed_5m_volume"]=="100"
    assert row["stressed_5m_volume"]=="50.00"
    assert row["estimated_liquidation_minutes"]=="50"
    assert result["entries_allowed"] is False


def test_liquidity_capacity_never_rounds_sub_share_participation_up():
    from risk.portfolio_liquidity import portfolio_liquidity_check
    result=portfolio_liquidity_check([{"symbol":"ILLIQUID","side":"LONG","quantity":1,
        "exit_depth_quantity":10,"observed_5m_volume":"10"}],observed_spread_bps="1",
        participation_cap="0.02",volume_stress_multiplier="0.50")
    assert result["entries_allowed"] is False
    assert result["positions"][0]["status"]=="PARTICIPATION_CAP_BELOW_ONE_SHARE"
    assert result["positions"][0]["maximum_shares_per_5m"]=="0.1000"


def test_gross_two_to_one_setup_is_rejected_when_net_ratio_falls_below_two(tmp_path,monkeypatch):
    _setup(tmp_path,monkeypatch)
    result=assess_new_entry(1,"100","99",[],equity="20000",target_price="102",
        side="LONG",symbol="RELIANCE",sector="ENERGY",atr14="0.5",
        liquidity_positions=[{"symbol":"RELIANCE","side":"LONG","quantity":1,
            "exit_depth_quantity":100,"observed_5m_volume":"1000"}],observed_spread_bps="5")
    assert result["approved"] is False
    assert "MINIMUM_2R_NET_REWARD_AFTER_CHARGES" in result["reasons"]
    assert Decimal(result["gross_reward_risk"]) == Decimal("2")
    assert Decimal(result["reward_risk"]) < Decimal("2")
