"""Boundary and branch tests for independent scan validation."""
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from services.scan_validation import (
    _number, _reference_atr, _reference_vwap, _reference_adx,
    validate_candles, verify_indicators, validate_setup_decision,
    verify_decision_replay,
)


IST = ZoneInfo("Asia/Kolkata")


def candle(stamp, *, o="100", h="102", low="99", c="101", v="1000"):
    return {"timestamp": stamp, "open":o, "high":h, "low":low, "close":c, "volume":v}


def series(n=60, day=7, start="09:15"):
    hour, minute = map(int, start.split(":"))
    base = int(datetime(2026, 12, day, hour, minute, tzinfo=IST).timestamp())
    return [candle(base+i*300, o=str(100+i/10), h=str(102+i/10),
                   low=str(99+i/10), c=str(101+i/10)) for i in range(n)]


@pytest.mark.parametrize("value,field,reason", [
    (True,"PX","PX_NOT_NUMERIC"), ("bad","PX","PX_NOT_NUMERIC"),
    (None,"PX","PX_NOT_NUMERIC"), ("NaN","PX","PX_NOT_FINITE"),
    ("Infinity","PX","PX_NOT_FINITE"),
])
def test_number_rejects_boolean_invalid_and_non_finite_values(value, field, reason):
    with pytest.raises(ValueError, match=reason):
        _number(value, field)


def test_number_accepts_integer_and_decimal_strings():
    assert _number(12, "PX") == Decimal(12)
    assert _number("1.25", "PX") == Decimal("1.25")


def test_validate_candles_empty_and_invalid_rows_and_caps_error_samples():
    assert validate_candles([])["valid"] is False
    rows = [candle(1) for _ in range(7)]
    rows[0] = {"timestamp":1}
    result = validate_candles(rows)
    assert result["valid"] is False
    assert result["error_count"] == 7
    assert len(result["errors"]) == 5


@pytest.mark.parametrize("changes,reason", [
    ({"open":"0"}, "NON_POSITIVE_OHLC"),
    ({"volume":"-1"}, "NEGATIVE_VOLUME"),
    ({"high":"100"}, "INCONSISTENT_OHLC"),
    ({"low":"101"}, "INCONSISTENT_OHLC"),
    ({"close":"bad"}, "CLOSE_NOT_NUMERIC"),
    ({"timestamp":None}, "epoch timestamp is missing or invalid"),
])
def test_validate_candles_rejects_numeric_and_ohlcv_corruption(changes, reason):
    row = candle(1796634300)
    row.update(changes)
    result = validate_candles([row])
    assert not result["valid"]
    assert reason in result["errors"][0]["reason"]


def test_validate_candles_rejects_irregular_and_cross_session_series():
    rows = series(3)
    gap = [dict(x) for x in rows]
    gap[2]["timestamp"] += 60
    assert "MISSING_OR_IRREGULAR_INTERVAL" in validate_candles(
        gap, interval_seconds=300, require_contiguous=True)["errors"][0]["reason"]
    cross = [candle(int(datetime(2026,12,7,15,25,tzinfo=IST).timestamp())),
             candle(int(datetime(2026,12,8,9,15,tzinfo=IST).timestamp()))]
    result = validate_candles(cross, require_contiguous=True)
    assert "CROSS_SESSION_SERIES" in result["errors"][0]["reason"]


def test_reference_indicator_helpers_cover_short_and_full_series():
    assert _reference_atr(series(5), 14) is None
    assert _reference_atr(series(20), 14) is not None
    assert _reference_vwap([candle(1796634300, v="0")]) is None
    two_days = [candle(int(datetime(2026,12,7,15,25,tzinfo=IST).timestamp())),
                candle(int(datetime(2026,12,8,9,15,tzinfo=IST).timestamp()))]
    assert _reference_vwap(two_days) == Decimal("302") / Decimal(3)
    assert _reference_adx(series(20), 14) is None
    assert _reference_adx(series(40), 14) is not None


def test_reference_adx_handles_intermediate_series_shortfall():
    assert _reference_adx(series(27), 14) is None


def test_reference_atr_and_adx_handle_flat_ranges_without_division_errors():
    rows = [candle(int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())+i*300,
                   o="100",h="100",low="100",c="100") for i in range(40)]
    assert _reference_atr(rows,14) == 0
    assert _reference_adx(rows,14) == 0


def test_verify_indicators_reports_unavailable_and_catches_engine_input_errors():
    short = series(5)
    result = verify_indicators(short, short)
    assert not result["valid"]
    assert set(result["checks"]) == {"ema20", "atr14", "vwap", "relative_volume20", "adx14_15m"}
    assert result["checks"]["atr14"]["status"] == "UNAVAILABLE"
    assert result["checks"]["atr14"]["status"] == "UNAVAILABLE"
    assert result["checks"]["adx14_15m"]["status"] == "UNAVAILABLE"
    assert result["checks"]["vwap"]["status"] in {"PASS", "UNAVAILABLE"}
    malformed = series(60)
    malformed[-1] = {**malformed[-1], "high":"NaN"}
    result = verify_indicators(malformed, series(30))
    assert not result["valid"]
    assert result["failure_reason"]


def _structure_evidence(rows):
    from services.scan_validation import _independent_intraday_structure_evidence
    observed = sorted(_independent_intraday_structure_evidence(rows, None))
    evidence = [{"timeframe": tf, "kind": kind, "timestamp": stamp, "price": str(price)}
                for tf, kind, stamp, price in observed]
    return evidence, [str(price) for _tf, _kind, _stamp, price in observed]


def _valid_signal(side="LONG"):
    rows = series(60)
    if side == "LONG":
        rows[-2].update({"high":"106","low":"104","close":"105","open":"104.5"})
        rows[-1].update({"open":"105.50","high":"108.00","low":"105.00","close":"107.50"})
        entry, stop, target = "107.50","106.50","109.50"
    else:
        rows[-2].update({"high":"106","low":"104","close":"105","open":"105.5"})
        rows[-1].update({"open":"105.50","high":"106.00","low":"102.00","close":"102.50"})
        entry, stop, target = "102.50","103.50","100.50"
    modules = {"adx_momentum":"100","dual_relative_strength":"100",
               "time_of_day_rvol":"100","golden_retracement":"100",
               "candle_conviction_spread":"100"}
    session_high=max(Decimal(str(row["high"])) for row in rows)
    session_low=min(Decimal(str(row["low"])) for row in rows)
    from services.scan_validation import _reference_atr
    atr14 = _reference_atr(rows, 14)
    pullback_low = (Decimal("106.50") + Decimal("0.5") * atr14
                    if side == "LONG" else Decimal("101.50"))
    pullback_high = (Decimal("108.00") if side == "LONG"
                     else Decimal("103.50") - Decimal("0.5") * atr14)
    structure_evidence, structure_obstacles = _structure_evidence(rows)
    signal = {"status":"SIGNAL","side":side,"trigger_bar_timestamp":rows[-1]["timestamp"],
              "entry_reference":entry,"stop_loss":stop,"target_price":target,
              "one_r":"1.00","runway_r":"2.45","score":"100","module_scores":modules,
              "runway_constraints":{
                  "pullback_low":str(pullback_low),
                  "pullback_high":str(pullback_high),
                  "atr14":str(atr14),"adr_abs":"20.00","day_open":"100.00",
                  "session_high":str(session_high),"session_low":str(session_low),
                  "spread_pct":"0.00",
                  "obstacles":structure_obstacles + (["110.00"] if side=="LONG" else ["100.00"]),
                  "intraday_obstacle_evidence":structure_evidence}}
    return rows, signal


@pytest.mark.parametrize("signal,rows,reason", [
    ({"status":"SIGNAL","side":"SIDE"}, series(5), "INVALID_SIGNAL_SIDE"),
    ({"status":"SIGNAL","side":"LONG"}, series(1), "INSUFFICIENT_TRIGGER_CANDLES"),
])
def test_decision_validation_rejects_invalid_side_and_short_series(signal, rows, reason):
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size="0.05")
    assert not result["valid"] and result["failure_reason"] == reason


@pytest.mark.parametrize("field,value,reason", [
    ("trigger_bar_timestamp", "mismatch", "TRIGGER_TIMESTAMP_NOT_LATEST_COMPLETED_BAR"),
    ("entry_reference", "999", "ENTRY_REFERENCE_DIFFERS_FROM_TRIGGER_CLOSE"),
    ("one_r", "2", "ONE_R_DOES_NOT_MATCH_STOP_DISTANCE"),
    ("runway_r", "1.9", "RUNWAY_BELOW_TWO_R"),
    ("stop_loss", "108", "LONG_STOP_ENTRY_TARGET_ORDER_INVALID"),
    ("target_price", "107.4", "LONG_STOP_ENTRY_TARGET_ORDER_INVALID"),
    ("tick_size", "0", "PRICE_NOT_ALIGNED_TO_INSTRUMENT_TICK"),
    ("tick_size", "0.03", "PRICE_NOT_ALIGNED_TO_INSTRUMENT_TICK"),
])
def test_long_signal_arithmetic_and_tick_guards(field, value, reason):
    rows, signal = _valid_signal()
    if field == "tick_size":
        tick = value
    else:
        signal[field] = (rows[-1]["timestamp"] - 300 if value == "mismatch" else value)
        tick = "0.05"
    if field == "stop_loss":
        signal["one_r"] = "0.50"
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size=tick)
    assert not result["valid"]
    assert result["failure_reason"] == reason


@pytest.mark.parametrize("mutate,reason", [
    ("modules","INCOMPLETE_SCORE_COMPONENTS"),
    ("score","COMPOSITE_SCORE_MISMATCH"),
    ("minimum","SCORE_BELOW_REQUIRED_MINIMUM"),
    ("far","TRIGGER_TOO_FAR_FROM_VWAP"),
    ("trigger","TRIGGER_CANDLE_CONDITIONS_NOT_MET"),
])
def test_signal_decision_rejects_score_and_trigger_failures(mutate, reason):
    rows, signal = _valid_signal()
    minimum = 75
    if mutate == "modules":
        signal["module_scores"].pop("adx_momentum")
    elif mutate == "score":
        signal["score"] = "99"
    elif mutate == "minimum":
        minimum = 101
    elif mutate == "far":
        rows[-1].update({"open":"200","high":"203","low":"199","close":"202"})
        signal.update({"entry_reference":"202","stop_loss":"201","target_price":"204"})
    elif mutate == "trigger":
        rows[-1].update({"open":"107","high":"108","low":"105","close":"106"})
        signal.update({"entry_reference":"106","stop_loss":"105","target_price":"108"})
    result = validate_setup_decision(signal, rows, minimum_score=minimum, tick_size="0.05")
    assert not result["valid"]
    assert result["failure_reason"] == reason


def test_short_signal_rejects_invalid_stop_target_order():
    rows, signal = _valid_signal("SHORT")
    signal["stop_loss"] = "102.00"
    signal["one_r"] = "0.50"
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size="0.05")
    assert result["failure_reason"] == "SHORT_STOP_ENTRY_TARGET_ORDER_INVALID"


def test_signal_rejects_unavailable_trigger_indicators():
    rows, signal = _valid_signal()
    for row in rows:
        row["volume"] = "0"
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size="0.05")
    assert result["failure_reason"] == "TRIGGER_INDICATORS_UNAVAILABLE"


def test_short_signal_path_and_non_signal_applicability():
    rows, signal = _valid_signal("SHORT")
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size="0.05")
    assert result["valid"] is True
    assert validate_setup_decision({"status":"NO_SIGNAL"}, rows,
        minimum_score=75, tick_size="0.05")["status"] == "NOT_APPLICABLE"


def test_decision_replay_reports_every_changed_decision_field():
    original = {key: "a" for key in (
        "status","reason","side","score","module_scores","setup_diagnostics",
        "setup_window","entry_reference","stop_loss","target_price","one_r","runway_r")}
    replay = {key: "b" for key in original}
    result = verify_decision_replay(original, replay)
    assert not result["valid"]
    assert set(result["mismatched_fields"]) == set(original)
