from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

from services.regime import classify_regime
from services.strategy_primitives import (
    candle_window_indices, trigger_valid, round_to_tick, structural_stop,
    obstacle_runway,
)
from monitoring.degradation_detector import detect_degradation
from monitoring.strategy_health import classify_health
from release.evidence_registry import REQUIRED, FIELDS, validate_package
from services.session_guard import session_policy


def test_regime_fail_closed_precedence_and_hysteresis():
    assert classify_regime(feed_healthy=False)["regime"] == "ABNORMAL_MARKET"
    assert classify_regime(broker_connected=False)["entries_allowed"] is False
    assert classify_regime(broker_connected=True, atr_percentile=92)["regime"] == "HIGH_VOLATILITY"
    assert classify_regime(broker_connected=True, completed_candles=1)["reason"] == "two_candle_hysteresis"


@pytest.mark.parametrize("kwargs,expected", [
    ({"broker_connected": True}, "STRONG_BULLISH"),
    ({"broker_connected": True, "adx": 20, "breadth": .51}, "WEAK_BULLISH"),
    ({"broker_connected": True, "adx": 24, "breadth": .51}, "WEAK_BULLISH"),
    ({"broker_connected": True, "price_above_open": False, "price_above_ema": False,
      "di_bullish": False, "adx": 24, "breadth": .46}, "STRONG_BEARISH"),
    ({"broker_connected": True, "price_above_open": False, "price_above_ema": False,
      "di_bullish": False, "adx": 20, "breadth": .49}, "WEAK_BEARISH"),
    ({"broker_connected": True, "price_above_open": False, "price_above_ema": False,
      "di_bullish": False, "adx": 24, "breadth": .48}, "WEAK_BEARISH"),
    ({"broker_connected": True, "price_above_ema": False}, "SIDEWAYS"),
])
def test_regime_directional_and_sideways_branches(kwargs, expected):
    result = classify_regime(**kwargs)
    assert result["regime"] == expected
    assert result["entries_allowed"] is (expected != "SIDEWAYS")


def test_candle_window_indices_and_validation():
    assert candle_window_indices(10, 3, 2) == {
        "impulse": [5, 6, 7], "pullback": [8, 9], "trigger": [10]
    }
    with pytest.raises(ValueError, match="k must"):
        candle_window_indices(10, 2, 2)
    with pytest.raises(ValueError, match="insufficient"):
        candle_window_indices(4, 3, 2)


def test_trigger_valid_long_short_and_invalid_conditions():
    assert trigger_valid(side="LONG", open_price="100", high="102", low="99",
                         close="101.8", previous_high="101", previous_low="99",
                         atr14="1", vwap="101.5")
    assert trigger_valid(side="SHORT", open_price="100", high="101", low="98",
                         close="98.2", previous_high="101", previous_low="99",
                         atr14="1", vwap="98.5")
    assert not trigger_valid(side="LONG", open_price="100", high="100", low="100",
                             close="100", previous_high="99", previous_low="98",
                             atr14="1", vwap="100")
    assert not trigger_valid(side="LONG", open_price="100", high="102", low="99",
                             close="101.8", previous_high="101", previous_low="99",
                             atr14="0", vwap="101.5")
    with pytest.raises(ValueError, match="side must"):
        trigger_valid(side="BUY", open_price="100", high="102", low="99",
                      close="101.8", previous_high="101", previous_low="99",
                      atr14="1", vwap="101.5")


def test_tick_rounding_and_validation():
    assert round_to_tick("100.27", "0.05", "FLOOR") == "100.25"
    assert round_to_tick("100.27", "0.05", "CEILING") == "100.30"
    with pytest.raises(ValueError, match="positive"):
        round_to_tick("100", "0", "FLOOR")
    with pytest.raises(ValueError, match="rounding"):
        round_to_tick("100", "0.05", "NEAREST")


def test_structural_stop_long_short_and_rejections():
    long_stop = structural_stop(side="LONG", entry="100", pullback_low="99.5",
                                pullback_high=None, atr14="1", tick="0.1")
    assert long_stop["valid"] is True and long_stop["stop"] == "99.0"
    short_stop = structural_stop(side="SHORT", entry="100", pullback_low=None,
                                 pullback_high="100.5", atr14="1", tick="0.1")
    assert short_stop["valid"] is True and short_stop["stop"] == "101.0"
    assert structural_stop(side="LONG", entry="100", pullback_low="98.4",
                           pullback_high=None, atr14="1", tick="0.1")["reason"] == "ROUNDED_STOP_OUTSIDE_BOUNDS"
    assert structural_stop(side="LONG", entry="100", pullback_low="99",
                           pullback_high=None, atr14="2", tick="0.1")["reason"] == "MIN_STOP_EXCEEDS_MAX"
    with pytest.raises(ValueError, match="positive"):
        structural_stop(side="LONG", entry="100", pullback_low="99",
                        pullback_high=None, atr14="0", tick="0.1")
    with pytest.raises(ValueError, match="matching pullback"):
        structural_stop(side="LONG", entry="100", pullback_low=None,
                        pullback_high="101", atr14="1", tick="0.1")


def test_obstacle_runway_valid_and_rejection_paths():
    result = obstacle_runway(side="LONG", entry="100", obstacles=["105"],
                              adr14_abs="10", directional_range_from_open="1",
                              actual_1r="2")
    assert result["valid"] is True
    assert result["r_available"] == "2.5"
    assert obstacle_runway(side="LONG", entry="100", obstacles=[],
                           adr14_abs="10", directional_range_from_open="1",
                           actual_1r="2")["reason"] == "NO_FORWARD_OBSTACLE"
    assert obstacle_runway(side="LONG", entry="100", obstacles=["105"],
                           adr14_abs="10", directional_range_from_open="9",
                           actual_1r="2")["reason"] == "INSUFFICIENT_RUNWAY"
    assert obstacle_runway(side="LONG", entry="100", obstacles=["105"],
                           adr14_abs="10", directional_range_from_open="1",
                           actual_1r="0")["reason"] == "INVALID_1R"


def test_strategy_health_all_classification_outcomes():
    base = dict(trades=50, expectancy_r="0.2", profit_factor="1.5",
                drawdown_pct="5", expected_drawdown_pct="5",
                rejection_rate="0.05", slippage_deterioration_bps="2",
                data_quality_valid=True)
    assert classify_health(**{**base, "trades": 49})["reason"] == "INSUFFICIENT_OBSERVATIONS"
    assert classify_health(**{**base, "data_quality_valid": False})["reason"] == "DATA_QUALITY_FAILURE"
    assert classify_health(**{**base, "drawdown_pct": "16"})["reason"] == "RISK_OR_REJECTION_LIMIT"
    assert classify_health(**{**base, "rejection_rate": "0.16"})["reason"] == "RISK_OR_REJECTION_LIMIT"
    assert classify_health(**{**base, "expectancy_r": "0"})["reason"] == "NEGATIVE_EDGE_DIAGNOSTIC"
    assert classify_health(**{**base, "profit_factor": "0.9"})["reason"] == "NEGATIVE_EDGE_DIAGNOSTIC"
    assert classify_health(**{**base, "slippage_deterioration_bps": "11"})["reason"] == "SLIPPAGE_DETERIORATION"
    assert classify_health(**base)["reason"] == "THRESHOLDS_MET"


def test_degradation_detector_minimum_frequency_and_normal_path():
    short = detect_degradation(rolling_r=[1, -1], expected_drawdown_pct=5,
        current_drawdown_pct=2, signal_frequency_ratio=1, rejection_rate=.05,
        slippage_deterioration_bps=2, long_expectancy_r=.2, short_expectancy_r=.1,
        regime_metrics={}, data_quality_valid=True, minimum_trades=50)
    assert short["reason"] == "MINIMUM_OBSERVATIONS_NOT_MET"
    balanced = [1] * 30 + [-.5] * 20
    normal = detect_degradation(rolling_r=balanced, expected_drawdown_pct=5,
        current_drawdown_pct=2, signal_frequency_ratio=1, rejection_rate=.05,
        slippage_deterioration_bps=2, long_expectancy_r=.2, short_expectancy_r=.1,
        regime_metrics={"trend": 1}, data_quality_valid=True, minimum_trades=50)
    assert normal["strategy_health"] == "HEALTHY"
    assert normal["risk_increase_allowed"] is False
    assert normal["regime_metrics"] == {"trend": 1}
    shifted = detect_degradation(rolling_r=balanced, expected_drawdown_pct=5,
        current_drawdown_pct=2, signal_frequency_ratio=.4, rejection_rate=.05,
        slippage_deterioration_bps=2, long_expectancy_r=.2, short_expectancy_r=.1,
        regime_metrics={}, data_quality_valid=True, minimum_trades=50)
    assert shifted["reason"] == "SIGNAL_FREQUENCY_SHIFT"
    high = detect_degradation(rolling_r=balanced, expected_drawdown_pct=5,
        current_drawdown_pct=2, signal_frequency_ratio=2.1, rejection_rate=.05,
        slippage_deterioration_bps=2, long_expectancy_r=.2, short_expectancy_r=.1,
        regime_metrics={}, data_quality_valid=True, minimum_trades=50)
    assert high["reason"] == "SIGNAL_FREQUENCY_SHIFT"


def _write_package(root: Path, *, missing_fields: bool = False):
    for name in REQUIRED:
        payload = {field: "evidence" for field in FIELDS}
        if missing_fields and name == REQUIRED[0]:
            payload.pop(FIELDS[0])
        (root / name).write_text(json.dumps(payload), encoding="utf-8")


def test_evidence_registry_missing_invalid_missing_fields_and_complete(tmp_path):
    missing = validate_package(tmp_path)
    assert missing["status"] == "INCOMPLETE"
    assert missing["live_authorized"] is False
    (tmp_path / REQUIRED[0]).write_text("{invalid", encoding="utf-8")
    (tmp_path / REQUIRED[1]).write_text(json.dumps({"test_date": "today"}), encoding="utf-8")
    invalid = validate_package(tmp_path)
    assert any(x["status"] == "INVALID_JSON" for x in invalid["artifacts"])
    assert any(x["status"] == "MISSING_FIELDS" for x in invalid["artifacts"])
    _write_package(tmp_path)
    complete = validate_package(tmp_path)
    assert complete["status"] == "EVIDENCE_COMPLETE"
    assert complete["live_authorized"] is False
    assert len(complete["manifest_hash"]) == 64
    assert all(x["status"] == "PRESENT" for x in complete["artifacts"])


@pytest.mark.parametrize("clock,activity,entries", [
    ("08:00", "PRE_WAKE", False),
    ("08:20", "WAKE_AND_HOLIDAY_CHECK", False),
    ("09:00", "WARMUP_AND_DATA_INTEGRITY", False),
    ("09:30", "OPENING_OBSERVATION_AND_REGIME_CONFIRMATION", False),
    ("10:00", "PRIMARY_ENTRY_WINDOW", True),
    ("12:00", "MIDDAY_CONFIRMATION_NO_NEW_ENTRIES", False),
    ("14:00", "SECONDARY_ENTRY_WINDOW", True),
    ("15:00", "ENTRY_FREEZE_AND_CANCEL_SWEEP", False),
    ("15:13", "EOD_SQUARE_OFF_AND_RECONCILIATION", False),
    ("15:20", "LEDGER_AND_DUAL_RECONCILED_SHUTDOWN", False),
    ("16:00", "POST_SESSION", False),
])
def test_session_policy_all_clock_windows(clock, activity, entries):
    moment = datetime.fromisoformat(f"2026-12-07T{clock}:00+05:30")
    result = session_policy(moment)
    assert result["activity"] == activity
    assert result["new_entries_allowed_by_clock"] is entries
    assert result["timezone"] == "Asia/Kolkata"


def test_session_policy_rejects_naive_datetime():
    with pytest.raises(ValueError, match="timezone-aware"):
        session_policy(datetime(2026, 12, 7, 10, 0))
