from routers.api import _candle_quality_coverage


def _frame(*, age=30, quality="VALID", coverage="COMPLETE", provenance="OBSERVED"):
    return {
        "completed_candles": 1,
        "socket_completed_candles": 1,
        "latest_observed_age_seconds": age,
        "all_constituents_socket_observed": True,
        "latest_socket_quality": {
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
                "1m": {"completed_candles": 0, "socket_completed_candles": 0},
                "5m": {"completed_candles": 0, "socket_completed_candles": 0},
                "15m": {"completed_candles": 0, "socket_completed_candles": 0},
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


def test_unobserved_1m_clock_intervals_remain_diagnostic_not_a_continuity_gate():
    symbols = {
        "A": {
            "candles": {"1m": _frame()},
            "local_1m_session_continuity": {
                "completed_minutes": 9,
                "recent_expected_minutes": 30,
                "recent_missing_minutes": 21,
                "coverage_status": "UNOBSERVED_INTERVALS",
            },
        },
        "B": {
            "candles": {"1m": {"completed_candles": 0}},
            "local_1m_session_continuity": {
                "completed_minutes": 0,
                "recent_expected_minutes": 30,
                "recent_missing_minutes": 30,
                "coverage_status": "NO_OBSERVATIONS",
            },
        },
    }
    result = _candle_quality_coverage(symbols, ["A", "B"])
    assert result["1m"]["symbols_with_continuous_source"] == 1
    assert result["1m"]["symbols_missing_continuous_source"] == ["B"]
    assert result["1m"]["symbols_missing_continuous_source_reasons"] == {
        "B": "NO_OBSERVED_1M_CANDLES",
    }
    assert "missing clock minutes remain diagnostics" in result["1m"]["continuity_definition"]


def test_derived_continuity_requires_observed_complete_source_chain():
    symbols = {
        "A": {
            "candles": {"5m": {
                **_frame(),
                "latest_socket_quality": {
                    "price_quality": "VALID",
                    "coverage_status": "COMPLETE",
                    "source_provenance": "OBSERVED",
                    "freshness": "FRESH",
                    "reasons": [],
                },
                "construction_diagnostic": {"status": "READY", "reason": "COMPLETED_LOCAL_CANDLE_BUILT"},
            }},
        },
        "B": {
            "candles": {"5m": {
                **_frame(),
                "latest_socket_quality": {
                    "price_quality": "VALID",
                    "coverage_status": "PARTIAL",
                    "source_provenance": "MIXED_OR_UNVERIFIED",
                    "freshness": "FRESH",
                    "reasons": ["CONSTITUENT_COVERAGE_INCOMPLETE"],
                },
                "construction_diagnostic": {"status": "BLOCKED", "reason": "MISSING_1M_INTERVALS"},
            }},
        },
    }
    result = _candle_quality_coverage(symbols, ["A", "B"])
    assert result["5m"]["symbols_with_continuous_source"] == 1
    assert result["5m"]["symbols_missing_continuous_source_reasons"]["B"] == "MISSING_1M_INTERVALS"


def test_candle_coverage_handles_missing_and_malformed_frames():
    result = _candle_quality_coverage(
        {"A": {"candles": {"1m": None}}, "B": None},
        ["A", "B", "MISSING"],
    )
    assert result["1m"]["symbols_with_any_completed_candle"] == 0
    assert result["1m"]["symbols_with_continuous_source"] == 0
    assert result["1m"]["symbols_missing_continuous_source_reasons"]["MISSING"] == "NO_OBSERVED_1M_CANDLES"
