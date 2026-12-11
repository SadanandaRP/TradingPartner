from services.candle_integrity import (
    classify_candle, classify_interval_gap, confirmed_recovery_candidates,
)


def _bar(**overrides):
    row = {
        "timestamp": 600, "open": 100.0, "high": 102.0, "low": 99.0,
        "close": 101.0, "volume": 250, "ticks": 3, "complete": True,
        "source": "FYERS_SOCKET_1M", "volume_baseline_valid": True,
        "volume_integrity_invalidated": False, "volume_source": "FYERS_LAST_TRADE_QTY_VERIFIED",
    }
    row.update(overrides)
    return row


def test_price_quality_is_independent_from_volume_confidence():
    result = classify_candle(
        _bar(volume_baseline_valid=False, volume_source="FYERS_LAST_TRADE_QTY_PARTIAL"),
        1, now_epoch=661, max_age_seconds=120,
    )
    assert result["price_quality"] == "VALID"
    assert result["volume_quality"] == "PARTIAL"
    assert result["coverage_status"] == "COMPLETE"
    assert result["price_only_usable"] is True
    assert result["strategy_eligible"] is False


def test_verified_volume_and_observed_complete_candle_can_be_strategy_eligible():
    result = classify_candle(_bar(), 1, now_epoch=661, max_age_seconds=120)
    assert result["price_quality"] == "VALID"
    assert result["volume_quality"] == "VERIFIED"
    assert result["strategy_eligible"] is True


def test_invalid_ohlc_is_rejected_even_when_volume_is_verified():
    result = classify_candle(_bar(high=98.0), 1, now_epoch=661)
    assert result["price_quality"] == "INVALID"
    assert result["strategy_eligible"] is False


def test_derived_candle_requires_exact_constituent_coverage():
    row = _bar(
        timestamp=600, complete=True, source="LOCAL_1M_AGGREGATION",
        expected_constituent_count=5, constituent_count=4,
        socket_observed_constituent_count=4, all_constituents_socket_observed=False,
        history_constituent_count=0, volume_baseline_valid=True,
    )
    result = classify_candle(row, 5, now_epoch=901, max_age_seconds=360)
    assert result["coverage_status"] == "PARTIAL"
    assert result["strategy_eligible"] is False


def test_index_volume_is_not_applicable_not_unknown():
    result = classify_candle(_bar(volume=0, volume_baseline_valid=False), 1,
                              now_epoch=661, is_index=True)
    assert result["volume_quality"] == "NOT_APPLICABLE"


def test_absence_does_not_prove_no_trade_or_feed_loss():
    assert classify_interval_gap() == "UNOBSERVED_UNCONFIRMED"
    assert classify_interval_gap(no_trade_confirmed=True) == "NO_TRADE_CONFIRMED"
    assert classify_interval_gap(known_feed_loss=True) == "MISSING_UNRESOLVED"


def test_recovery_candidates_are_provider_confirmed_and_idempotent():
    assert confirmed_recovery_candidates([60, 120, 180, 240], [60, 180], [240]) == [120]


def test_misaligned_timestamp_cannot_be_price_only_usable():
    result = classify_candle(_bar(timestamp=601), 1, now_epoch=662)
    assert result["price_quality"] == "VALID"
    assert result["coverage_status"] == "UNKNOWN"
    assert result["price_only_usable"] is False


def test_mixed_socket_and_history_constituents_are_not_mislabeled_as_observed():
    row = _bar(
        timestamp=600, source="LOCAL_1M_AGGREGATION", complete=True,
        expected_constituent_count=5, constituent_count=5,
        socket_observed_constituent_count=3, history_constituent_count=2,
        all_constituents_socket_observed=False,
        constituent_diagnostics=[
            {"timestamp": stamp} for stamp in (600, 660, 720, 780, 840)
        ],
    )
    result = classify_candle(row, 5, now_epoch=901, max_age_seconds=360)
    assert result["source_provenance"] == "MIXED_OR_UNVERIFIED"
    assert result["strategy_eligible"] is False
