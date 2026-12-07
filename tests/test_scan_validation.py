from datetime import datetime
from zoneinfo import ZoneInfo

from services.scan_validation import validate_candles, verify_indicators
from services.strategy_engine import aggregate_15m


def bars(n=90):
    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    return [
        {"timestamp": base + i * 300, "open": str(100 + i * .1),
         "high": str(101 + i * .1), "low": str(99 + i * .1),
         "close": str(100.5 + i * .1), "volume": "1000"}
        for i in range(n)
    ]


def test_candle_integrity_accepts_valid_ordered_series():
    rows = bars(12)
    result = validate_candles(rows, interval_seconds=300, require_contiguous=True)
    assert result["valid"] is True
    assert result["candles_checked"] == 12


def test_candle_integrity_rejects_bad_ohlc_duplicate_and_gap():
    bad_ohlc = bars(4)
    bad_ohlc[2] = {**bad_ohlc[2], "high": "1"}
    assert validate_candles(bad_ohlc)["valid"] is False

    duplicate = bars(4)
    duplicate[2] = {**duplicate[2], "timestamp": duplicate[1]["timestamp"]}
    assert validate_candles(duplicate)["valid"] is False

    gap = bars(4)
    gap[2] = {**gap[2], "timestamp": gap[2]["timestamp"] + 300}
    assert validate_candles(gap, interval_seconds=300, require_contiguous=True)["valid"] is False


def test_independent_indicator_reference_matches_engine_calculations():
    five = bars(120)
    fifteen = aggregate_15m(five)
    result = verify_indicators(five, fifteen, None)
    assert result["valid"] is True
    assert all(row["status"] == "PASS" for row in result["checks"].values())


def test_indicator_validation_fails_closed_on_corrupt_input():
    five = bars(120)
    five[-1] = {**five[-1], "close": "NaN"}
    result = verify_indicators(five, aggregate_15m(bars(120)), None)
    assert result["valid"] is False


def test_non_signal_decisions_are_not_misreported_as_validated_signals():
    from services.scan_validation import validate_setup_decision
    result = validate_setup_decision({"status": "NO_SIGNAL"}, bars(5),
        minimum_score=75, tick_size=".05")
    assert result["status"] == "NOT_APPLICABLE"
    assert result["valid"] is True


def test_malformed_signal_is_rejected_by_independent_decision_check():
    from services.scan_validation import validate_setup_decision
    result = validate_setup_decision({"status": "SIGNAL", "side": "LONG"}, bars(5),
        minimum_score=75, tick_size=".05")
    assert result["status"] == "FAIL"
    assert result["valid"] is False
