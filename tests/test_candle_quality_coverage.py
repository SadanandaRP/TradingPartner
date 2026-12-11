from routers.api import _candle_quality_coverage


def _frame(*, age=30, quality="VALID", coverage="COMPLETE", provenance="OBSERVED"):
    return {
        "completed_candles": 1,
        "latest_completed_age_seconds": age,
        "latest_quality": {
            "price_quality": quality,
            "coverage_status": coverage,
            "source_provenance": provenance,
            "freshness": "FRESH" if age <= 1200 else "STALE",
        },
        "construction_diagnostic": {"status": "READY"},
    }


def test_candle_coverage_separates_presence_recentness_and_continuity():
    symbols = {
        "A": {
            "candles": {"1m": _frame(), "5m": _frame(), "15m": _frame()},
            "local_1m_session_continuity": {
                "recent_expected_minutes": 30, "recent_missing_minutes": 0,
            },
        },
        "B": {
            "candles": {
                "1m": _frame(age=300),
                "5m": _frame(quality="INVALID"),
                "15m": _frame(coverage="PARTIAL"),
            },
            "local_1m_session_continuity": {
                "recent_expected_minutes": 30, "recent_missing_minutes": 4,
            },
        },
        "C": {
            "candles": {
                "1m": {"completed_candles": 0},
                "5m": {"completed_candles": 0},
                "15m": {"completed_candles": 0},
            },
            "local_1m_session_continuity": {
                "recent_expected_minutes": 0, "recent_missing_minutes": 0,
            },
        },
    }
    result = _candle_quality_coverage(symbols, ["A", "B", "C"])
    assert result["1m"]["symbols_with_any_completed_candle"] == 2
    assert result["1m"]["symbols_with_recent_valid_candle"] == 1
    assert result["1m"]["symbols_with_continuous_source"] == 1
    assert result["5m"]["symbols_with_any_completed_candle"] == 2
    assert result["5m"]["symbols_with_recent_valid_candle"] == 1
    assert result["5m"]["symbols_with_continuous_source"] == 1
    assert result["15m"]["symbols_with_any_completed_candle"] == 2
    assert result["15m"]["symbols_with_recent_valid_candle"] == 1
    assert result["15m"]["symbols_with_continuous_source"] == 1
