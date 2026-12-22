"""Scanner daily prefilter and zero-candidate validation tests."""
from decimal import Decimal


def _daily_rows(volume=600_000):
    return [
        {"close": "100", "high": "102", "low": "98", "open": "99", "volume": str(volume)}
        for _ in range(21)
    ]


def test_daily_prefilter_reuses_daily_features_before_intraday_history(monkeypatch):
    from routers import strategy

    monkeypatch.setattr(strategy, "_daily_context", lambda daily, current_session_date=None: (4.0, 4.0, [105.0, 95.0]))
    monkeypatch.setattr(strategy, "relative_strength_score",
                        lambda daily, index, lookback: Decimal("60") if lookback == 20 else Decimal("55"))

    context, reason = strategy._daily_candidate_prefilter(
        "RELIANCE", _daily_rows(), [{"close": "100"}] * 21, "12"
    )

    assert reason is None
    assert context["sector"] == strategy.SECTOR_MAP["RELIANCE"]
    assert context["relative_strength"] == Decimal("57.5")
    assert context["adr_pct"] == 4.0
    assert context["average_turnover"] == Decimal("60000000")


def test_daily_prefilter_keeps_low_turnover_symbols_eligible(monkeypatch):
    from routers import strategy

    monkeypatch.setattr(strategy, "_daily_context", lambda daily, current_session_date=None: (4.0, 4.0, [105.0, 95.0]))
    context, reason = strategy._daily_candidate_prefilter(
        "RELIANCE", _daily_rows(volume=100_000), [{"close": "100"}] * 21, "12"
    )
    assert reason is None
    assert context is not None
    assert context["average_turnover"] < Decimal("50000000")


def test_daily_prefilter_treats_adr_and_missing_relative_strength_as_diagnostics(monkeypatch):
    from routers import strategy

    monkeypatch.setattr(strategy, "_daily_context", lambda daily, current_session_date=None: (1.0, 1.0, []))
    context, reason = strategy._daily_candidate_prefilter(
        "RELIANCE", _daily_rows(), [{"close": "100"}] * 21, "12"
    )
    assert reason is None
    assert context is not None
    assert context["adr_pct"] == 1.0

    monkeypatch.setattr(strategy, "_daily_context", lambda daily, current_session_date=None: (4.0, 4.0, []))
    monkeypatch.setattr(strategy, "relative_strength_score", lambda *args, **kwargs: None)
    context, reason = strategy._daily_candidate_prefilter(
        "RELIANCE", _daily_rows(), [{"close": "100"}] * 21, "12"
    )
    assert reason is None
    assert context["relative_strength_available"] is False
    assert context["relative_strength"] == 50
    assert context["relative_strength_reason"] == "DUAL_RELATIVE_STRENGTH_HISTORY_UNAVAILABLE"
def test_fully_evaluated_zero_candidate_scan_is_not_marked_degraded():
    from routers.strategy import _scan_validation_status

    assert _scan_validation_status({}, eligible_outcomes_complete=True) == "PASS"
def test_only_missing_eligible_outcomes_degrade_scan_validation():
    from routers.strategy import _scan_validation_status

    assert _scan_validation_status({"AAA": "SYMBOL_DATA_UNAVAILABLE"}, eligible_outcomes_complete=True) == "PASS"
    assert _scan_validation_status({}, eligible_outcomes_complete=False) == "DEGRADED"
