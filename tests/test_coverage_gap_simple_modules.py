from __future__ import annotations

import pytest

import services.health as health_module
from services.release import gates, NAMES
from execution.market_impact import estimate_market_impact, D
from execution.slippage_model import create_model
from monitoring.data_quality import assess_quality


def test_system_health_is_fail_closed_for_unverified_clock_and_journal(monkeypatch):
    monkeypatch.setattr(health_module, "quality_report", lambda quotes: {"status": "DEGRADED"})
    monkeypatch.setattr(health_module, "verify_chain", lambda: {"valid": False})
    monkeypatch.setattr(health_module, "get_clock_health", lambda: {"status": "INVALID"})
    result = health_module.system_health([{"symbol": "TEST"}])
    assert result["data_quality_status"] == "DEGRADED"
    assert result["journal_integrity"] == "INVALID"
    assert result["entries_authorized"] is False
    assert "Dual-source NTP" in result["reason"]
    assert result["risk_model_status"] == "INSUFFICIENT_DATA"


def test_system_health_valid_clock_does_not_authorize_entries(monkeypatch):
    monkeypatch.setattr(health_module, "quality_report", lambda quotes: {"status": "VALID"})
    monkeypatch.setattr(health_module, "verify_chain", lambda: {"valid": True})
    monkeypatch.setattr(health_module, "get_clock_health", lambda: {"status": "VALID"})
    result = health_module.system_health()
    assert result["journal_integrity"] == "VALID"
    assert "Dual-source NTP" not in result["reason"]
    assert result["entries_authorized"] is False


def test_release_gates_are_all_not_evidenced_and_ordered():
    result = gates()
    assert len(result) == len(NAMES) == 22
    assert [item["gate"] for item in result] == list(range(1, 23))
    assert all(item["status"] == "NOT_EVIDENCED" and item["reviewer"] is None for item in result)


def test_market_impact_no_depth_and_valid_estimate():
    degraded = estimate_market_impact(order_qty=10, visible_depth=None,
        spread_bps="2", volatility_bps="4")
    assert degraded["status"] == "DEGRADED"
    assert degraded["entries_allowed"] is False
    assert degraded["impact_bps"] is None
    estimate = estimate_market_impact(order_qty=10, visible_depth=100,
        spread_bps="2", volatility_bps="4")
    assert estimate["status"] == "ESTIMATE_ONLY"
    assert estimate["entries_allowed"] is False
    assert estimate["participation"] == "0.1"
    with pytest.raises(ValueError, match="Invalid impact"):
        estimate_market_impact(order_qty=0, visible_depth=100,
            spread_bps="2", volatility_bps="4")
    with pytest.raises(ValueError, match="Invalid impact"):
        estimate_market_impact(order_qty=1, visible_depth=100,
            spread_bps="-1", volatility_bps="4")
    with pytest.raises(ValueError, match="Python floats|decimal strings"):
        D(1.25)


def test_slippage_model_validation_and_hash():
    model = create_model(version="v1", spread_multiplier="1", volatility_multiplier="1.2",
        impact_multiplier="1.5", calibration_dataset_hash="abc123", reviewer="independent",
        approved=True)
    assert model["approved"] is True
    assert model["usable_for_release"] is False
    assert len(model["model_hash"]) == 64
    with pytest.raises(ValueError, match=">= 1"):
        create_model(version="v1", spread_multiplier=".9", volatility_multiplier="1",
            impact_multiplier="1", calibration_dataset_hash="abc", reviewer="reviewer")
    with pytest.raises(ValueError, match="mandatory"):
        create_model(version="", spread_multiplier="1", volatility_multiplier="1",
            impact_multiplier="1", calibration_dataset_hash="abc", reviewer="reviewer")


def test_data_quality_all_status_paths_and_penalties():
    assert assess_quality(age_seconds=1)["status"] == "VALID"
    degraded = assess_quality(age_seconds=1, missing=1, duplicates=1, out_of_order=1)
    assert degraded["status"] == "DEGRADED"
    assert degraded["score"] == 87
    assert degraded["entries_allowed"] is False
    assert assess_quality(age_seconds=None)["status"] == "STALE"
    assert assess_quality(age_seconds=6)["status"] == "STALE"
    assert assess_quality(age_seconds=-1)["status"] == "STALE"
    assert assess_quality(age_seconds=1, timestamp_consistent=False)["status"] == "INVALID"
    assert assess_quality(age_seconds=1, candles_required=False,
                          candles_complete=False)["status"] == "VALID"
    assert assess_quality(age_seconds=1, recovery_required=True)["status"] == "RECOVERY_REQUIRED"
    assert assess_quality(age_seconds=1, missing=100)["score"] == 0
