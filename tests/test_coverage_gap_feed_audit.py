from __future__ import annotations

import math
import pytest

from monitoring.market_data_audit import audit_socket_feed, audit_scan_cadence
from services.portfolio_risk_engine import evaluate_fhs_risk_evidence


def _healthy_row(age=2):
    return {
        "quote_fresh": True,
        "quote_age_seconds": age,
        "candles": {
            "5m": {"latest_completed_age_seconds": 30, "completed_candles": 3, "latest_volume_baseline_valid": True},
            "15m": {"latest_completed_age_seconds": 60, "completed_candles": 2},
        },
    }


def test_socket_audit_healthy_deduplicated_universe_and_vix_exception():
    result = audit_socket_feed(
        {"connected": True, "recovery_required": False, "symbol_health": {
            "NSE:ABC-EQ": _healthy_row(), "NSE:INDIAVIX-INDEX": {
                "quote_fresh": True, "quote_age_seconds": 1,
                "candles": {"5m": {"latest_completed_age_seconds": 5, "completed_candles": 1}},
            },
        }},
        expected_symbols=["NSE:ABC-EQ", "NSE:ABC-EQ", "NSE:INDIAVIX-INDEX"],
        now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["expected_symbols"] == 2
    assert result["fresh_quotes"] == 2
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


@pytest.mark.parametrize("snapshot,expected", [
    ({}, "DEGRADED"),
    ({"connected": False, "symbol_health": {"A": _healthy_row()}}, "DEGRADED"),
    ({"connected": True, "recovery_required": True, "symbol_health": {"A": _healthy_row()}}, "DEGRADED"),
    ({"connected": True, "symbol_health": {"A": {
        "quote_fresh": True, "quote_age_seconds": math.nan,
        "candles": {"5m": {"latest_completed_age_seconds": 1, "completed_candles": 1},
                    "15m": {"latest_completed_age_seconds": 1, "completed_candles": 1}},
    }}}, "DEGRADED"),
])
def test_socket_audit_degraded_conditions(snapshot, expected):
    result = audit_socket_feed(snapshot, expected_symbols=["A"], now_epoch=1000)
    assert result["status"] == expected


def test_socket_audit_empty_universe_and_missing_frames():
    assert audit_socket_feed({}, expected_symbols=[], now_epoch=0)["reason"] == "EMPTY_EXPECTED_UNIVERSE"
    result = audit_socket_feed(
        {"connected": True, "symbol_health": {"A": {"quote_fresh": True, "quote_age_seconds": 1}}},
        expected_symbols=["A"], required_15m_symbols=["A"], now_epoch=0,
    )
    assert result["symbols_missing_5m"] == ["A"]
    assert result["symbols_missing_15m"] == ["A"]
    assert result["stale_or_missing_quotes"] == []


@pytest.mark.parametrize("previous,current,interval,grace,status,missed", [
    (None, 100, 300, 60, "BASELINE", 0),
    (100, 400, 300, 60, "ON_SCHEDULE", 0),
    (100, 700, 300, 60, "MISSED_CYCLES", 1),
    (100, 50, 300, 60, "INVALID_CLOCK", 0),
    (100, math.inf, 300, 60, "INVALID_CLOCK", 0),
])
def test_scan_cadence_all_paths(previous,current,interval,grace,status,missed):
    result = audit_scan_cadence(
        previous_completed_epoch=previous, current_started_epoch=current,
        interval_seconds=interval, grace_seconds=grace,
    )
    assert result["status"] == status
    assert result["missed_cycles"] == missed
    assert result["entry_authorized"] is False


@pytest.mark.parametrize("interval,grace", [(0, 0), (-1, 0), (1, -1)])
def test_scan_cadence_rejects_invalid_configuration(interval, grace):
    with pytest.raises(ValueError):
        audit_scan_cadence(previous_completed_epoch=None, current_started_epoch=1,
                           interval_seconds=interval, grace_seconds=grace)


@pytest.mark.parametrize("metrics", [
    {"status": "RESEARCH_ONLY", "es_pct": "0.5"},
    {"status": "RESEARCH_ONLY", "var_pct": "0.5"},
    {"status": "RESEARCH_ONLY", "var_pct": "not-a-number", "es_pct": "0.5"},
])
def test_fhs_risk_evidence_rejects_missing_or_malformed_numeric_metrics(metrics):
    with pytest.raises(ValueError, match="invalid FHS risk metrics"):
        evaluate_fhs_risk_evidence(
            tail_metrics=metrics,
            holdout_diagnostics={"status": "REQUIRES_REVIEW"},
        )
