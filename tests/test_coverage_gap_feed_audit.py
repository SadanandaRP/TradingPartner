from __future__ import annotations

import math
import pytest

from monitoring.market_data_audit import audit_socket_feed, audit_scan_cadence
from services.portfolio_risk_engine import evaluate_fhs_risk_evidence


def _healthy_queue():
    return {"last_queue_age_ms": 1.0, "oldest_pending_age_ms": 0.0,
            "pending": 0, "overflow_latched": False}


def _healthy_row(age=2):
    return {
        "quote_fresh": True,
        "quote_age_seconds": age,
        "last_trade_fresh": True,
        "last_trade_age_seconds": age,
        "candles": {
            "5m": {"latest_completed_age_seconds": 30, "completed_candles": 3, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
            "15m": {"latest_completed_age_seconds": 60, "completed_candles": 2, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
        },
    }


def test_socket_audit_healthy_deduplicated_universe_and_vix_exception():
    result = audit_socket_feed(
        {"connected": True, "recovery_required": False, "message_queue_diagnostics": _healthy_queue(), "symbol_health": {
            "NSE:ABC-EQ": _healthy_row(), "NSE:INDIAVIX-INDEX": {
                "quote_fresh": True, "quote_age_seconds": 1,
                "candles": {"5m": {"latest_completed_age_seconds": 5, "completed_candles": 1, "all_constituents_socket_observed": True}},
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
    from datetime import datetime
    from zoneinfo import ZoneInfo
    after_first_15m_close = datetime(
        2026, 12, 8, 9, 31, tzinfo=ZoneInfo("Asia/Kolkata")
    ).timestamp()
    result = audit_socket_feed(
        {"connected": True, "symbol_health": {"A": {"quote_fresh": True, "quote_age_seconds": 1}}},
        expected_symbols=["A"], required_15m_symbols=["A"], now_epoch=after_first_15m_close,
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


def test_socket_audit_requires_fresh_equity_last_trade_but_exempts_index():
    equity = _healthy_row()
    equity.update(last_trade_fresh=False, last_trade_age_seconds=None)
    index = _healthy_row()
    index.update(last_trade_fresh=False, last_trade_age_seconds=None)
    result = audit_socket_feed(
        {"connected": True, "recovery_required": False, "symbol_health": {
            "NSE:ABC-EQ": equity, "NSE:NIFTY50-INDEX": index,
        }},
        expected_symbols=["NSE:ABC-EQ", "NSE:NIFTY50-INDEX"],
        required_15m_symbols=["NSE:ABC-EQ"], now_epoch=1000,
    )
    assert result["status"] == "DEGRADED"
    assert result["stale_or_missing_last_trades"] == ["NSE:ABC-EQ"]


def test_socket_audit_requires_15m_after_first_interval_and_reports_not_yet_due():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    ist = ZoneInfo("Asia/Kolkata")
    healthy = _healthy_row()
    healthy["candles"]["15m"] = {"completed_candles": 0, "all_constituents_socket_observed": True}
    before = datetime(2026, 12, 8, 9, 29, tzinfo=ist).timestamp()
    after = datetime(2026, 12, 8, 9, 31, tzinfo=ist).timestamp()
    early = audit_socket_feed(
        {"connected": True, "recovery_required": False,
         "message_queue_diagnostics": _healthy_queue(),
         "symbol_health": {"NSE:ABC-EQ": healthy}},
        expected_symbols=["NSE:ABC-EQ"], required_15m_symbols=["NSE:ABC-EQ"], now_epoch=before,
    )
    assert early["status"] == "VALID"
    assert early["symbols_missing_15m"] == []
    assert early["symbols_15m_not_yet_due"] == ["NSE:ABC-EQ"]
    due = audit_socket_feed(
        {"connected": True, "recovery_required": False,
         "message_queue_diagnostics": _healthy_queue(),
         "symbol_health": {"NSE:ABC-EQ": healthy}},
        expected_symbols=["NSE:ABC-EQ"], required_15m_symbols=["NSE:ABC-EQ"], now_epoch=after,
    )
    assert due["status"] == "DEGRADED"
    assert due["symbols_missing_15m"] == ["NSE:ABC-EQ"]
    assert due["symbols_15m_not_yet_due"] == []


def test_socket_audit_rejects_nonfinite_last_trade_age():
    row = _healthy_row()
    row.update(last_trade_fresh=True, last_trade_age_seconds=float("nan"))
    result = audit_socket_feed(
        {"connected": True, "symbol_health": {"NSE:ABC-EQ": row}},
        expected_symbols=["NSE:ABC-EQ"], now_epoch=1000,
    )
    assert result["status"] == "DEGRADED"
    assert result["stale_or_missing_last_trades"] == ["NSE:ABC-EQ"]
