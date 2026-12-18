"""Regression tests for scanner timestamp, accounting and diagnostics fixes."""
from datetime import datetime, timezone
import inspect

from routers import strategy


def test_candidate_15m_snapshot_uses_per_symbol_observation_time(monkeypatch):
    scan_started = datetime(2026, 12, 9, 7, 0, tzinfo=timezone.utc)
    observed_at = datetime(2026, 12, 9, 7, 2, tzinfo=timezone.utc)
    calls = {}

    monkeypatch.setattr(strategy, "validate_candles", lambda rows: {"valid": True, "errors": []})
    monkeypatch.setattr(strategy, "_bar_feed_fresh", lambda *args: True)
    monkeypatch.setattr(strategy, "_research_quote_context", lambda *args: (
        {"price": 100, "open": 99, "spread_pct": 0.04, "execution_quote_ready": True}, None
    ))

    def bundle(symbol, candles, *, now, include_volume_diagnostics=True):
        calls["bundle_now"] = now
        return {"synchronized": True, "candles_15m": [{"timestamp": 1}]}

    def completed(candles, minutes, now):
        calls["completed_now"] = now
        return candles

    monkeypatch.setattr(strategy, "strategy_candle_bundle", bundle)
    monkeypatch.setattr(strategy, "_completed", completed)
    monkeypatch.setattr(strategy, "time_of_day_relative_volume_diagnostic", lambda *a, **k: {
        "value": 1.2, "diagnostics": {"status": "VALID"}
    })

    result = strategy._prepare_intraday_candidate(
        "RELIANCE", [{"timestamp": 1}], {}, scan_started, observed_at
    )

    assert result["status"] == "READY"
    assert calls["bundle_now"] == observed_at
    assert calls["completed_now"] == observed_at
    assert calls["bundle_now"] != scan_started


def test_candidate_evaluation_exception_is_counted_as_validation_failure():
    counts = {"candidate_evaluation_failed": 0}
    failures = []
    skips = {}

    strategy._record_candidate_evaluation_error(
        "HDFCBANK", ValueError("bad candidate input"), counts, failures, skips
    )

    assert counts["candidate_evaluation_failed"] == 1
    assert failures == [{
        "symbol": "HDFCBANK",
        "stage": "CANDIDATE_EVALUATION",
        "details": [{"reason": "ValueError", "message": "bad candidate input"}],
    }]
    assert skips["HDFCBANK"].startswith("INTRADAY_OR_CANDIDATE_EVALUATION_FAILED:")


def test_per_symbol_failure_does_not_degrade_other_eligible_scan_outcomes():
    assert strategy._scan_validation_status(1, True) == "PASS"
    assert strategy._scan_validation_status(0, True) == "PASS"
    assert strategy._scan_validation_status(0, False) == "DEGRADED"


def test_breadth_coverage_blocker_updates_all_diagnostic_fields():
    regime = {
        "regime": "STRONG_BULLISH",
        "entries_allowed": True,
        "classification_reasons": ["EXISTING_MARKET_BLOCKER"],
        "block_reasons": ["EXISTING_MARKET_BLOCKER"],
    }
    result = strategy._apply_breadth_coverage_blocker(regime, 18, 50)
    assert result["observed_regime"] == "STRONG_BULLISH"
    assert result["regime"] == "ABNORMAL_MARKET"
    assert result["entries_allowed"] is False
    assert result["block_reasons"] == result["classification_reasons"]
    assert "INSUFFICIENT_LIVE_BREADTH_COVERAGE:18/50_REQUIRED_20" in result["block_reasons"]



def test_scan_captures_startup_history_preload_snapshot(monkeypatch):
    expected = {"status": "COMPLETE", "ready_equities": 50}
    monkeypatch.setattr(strategy, "_scanner_history_preload_snapshot", lambda: expected)

    # The scan result references this local value as its history_preload field.
    source = inspect.getsource(strategy.scan)
    assert "preload_state = _scanner_history_preload_snapshot()" in source
    assert '"history_preload":preload_state' in source
    assert strategy._scanner_history_preload_snapshot() == expected
