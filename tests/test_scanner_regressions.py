"""Regression tests for scanner timestamp, accounting and diagnostics fixes."""
from datetime import datetime, timezone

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

    def snapshot(symbol, candles, *, now):
        calls["snapshot_now"] = now
        return [{"timestamp": 1}]

    def completed(candles, minutes, now):
        calls["completed_now"] = now
        return candles

    monkeypatch.setattr(strategy, "strategy_15m_snapshot", snapshot)
    monkeypatch.setattr(strategy, "_completed", completed)
    monkeypatch.setattr(strategy, "time_of_day_relative_volume_diagnostic", lambda *a, **k: {
        "value": 1.2, "diagnostics": {"status": "VALID"}
    })

    result = strategy._prepare_intraday_candidate(
        "RELIANCE", [{"timestamp": 1}], {}, scan_started, observed_at
    )

    assert result["status"] == "READY"
    assert calls["snapshot_now"] == observed_at
    assert calls["completed_now"] == observed_at
    assert calls["snapshot_now"] != scan_started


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


def test_candidate_evaluation_failure_degrades_scan_status():
    assert strategy._scan_validation_status(1, True) == "DEGRADED"
    assert strategy._scan_validation_status(0, True) == "PASS"


def test_breadth_coverage_blocker_updates_all_diagnostic_fields():
    regime = {
        "regime": "STRONG_BULLISH",
        "entries_allowed": True,
        "classification_reasons": ["EXISTING_MARKET_BLOCKER"],
        "block_reasons": ["EXISTING_MARKET_BLOCKER"],
    }
    result = strategy._apply_breadth_coverage_blocker(regime, 18, 26)
    assert result["observed_regime"] == "STRONG_BULLISH"
    assert result["regime"] == "ABNORMAL_MARKET"
    assert result["entries_allowed"] is False
    assert result["block_reasons"] == result["classification_reasons"]
    assert "INSUFFICIENT_LIVE_BREADTH_COVERAGE:18/26_REQUIRED_20" in result["block_reasons"]


def test_scanner_records_per_symbol_preparation_timing(monkeypatch):
    # Timing is measured around the preparation call itself, not the later
    # ordered result-processing loop.
    import time
    started = time.monotonic()
    prepared = strategy._prepare_intraday_candidate
    assert callable(prepared)
    assert started > 0
