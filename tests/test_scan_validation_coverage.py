"""Boundary and branch tests for independent scan validation."""
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from services.scan_validation import (
    _number, _reference_atr, _reference_vwap, _reference_adx,
    _independent_intraday_structure_evidence, evaluate_two_r_outcome,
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
    for index, row in enumerate(rows):
        base = (Decimal("106.50") if side == "LONG" else Decimal("103.00")) + Decimal(index) * Decimal("0.01")
        row.update({"open": str(base), "high": str(base + Decimal("0.20")),
                    "low": str(base - Decimal("0.20")), "close": str(base + Decimal("0.10"))})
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



def test_independent_structure_evidence_rejects_misaligned_intraday_rows():
    rows = series(5)
    rows[3]["timestamp"] += 60
    with pytest.raises(ValueError, match="INDEPENDENT_INTRADAY_STRUCTURE_CANDLE_ALIGNMENT_FAILED"):
        _independent_intraday_structure_evidence(rows, None)


@pytest.mark.parametrize("signal,future,reason", [
    ({"side": "SIDE", "entry_price": "100", "stop_loss": "99"}, [], "INVALID_SIGNAL_SIDE"),
    ({"side": "LONG", "entry_price": "100", "stop_loss": "100"}, [], "INVALID_OUTCOME_RISK_OR_COSTS"),
    ({"side": "LONG", "entry_price": "100", "stop_loss": "101"}, [], "INITIAL_STOP_ON_WRONG_SIDE"),
])
def test_two_r_outcome_rejects_invalid_side_risk_and_stop(signal, future, reason):
    with pytest.raises(ValueError, match=reason):
        evaluate_two_r_outcome(signal, future, costs_per_share="-0.01" if reason.endswith("COSTS") else "0")


def test_two_r_outcome_handles_no_future_bars_and_no_touch():
    rows = series(2)
    stamp = rows[-1]["timestamp"]
    signal = {"symbol": "AAA", "side": "LONG", "entry_price": "100",
              "stop_loss": "99", "trigger_bar_timestamp": stamp}
    no_future = evaluate_two_r_outcome(signal, [candle(stamp)], costs_per_share="0")
    assert no_future["outcome"] == "NO_TOUCH"
    no_touch = evaluate_two_r_outcome(signal, [candle(stamp + 300, h="101.5", low="100.5")])
    assert no_touch["outcome"] == "NO_TOUCH"
    assert no_touch["bars_to_event"] is None


def test_two_r_outcome_classifies_long_first_touch_and_same_bar_ambiguity():
    rows = series(2)
    signal = {"side": "LONG", "entry_price": "100", "stop_loss": "99",
              "trigger_bar_timestamp": rows[-1]["timestamp"]}
    future_stamp = rows[-1]["timestamp"] + 300
    target = evaluate_two_r_outcome(signal, [candle(future_stamp, h="102", low="100")])
    assert target["outcome"] == "TWO_R_FIRST"
    stop = evaluate_two_r_outcome(signal, [candle(future_stamp, h="101", low="99")])
    assert stop["outcome"] == "STOP_FIRST"
    ambiguous = evaluate_two_r_outcome(signal, [candle(future_stamp, h="102", low="99")])
    assert ambiguous["outcome"] == "AMBIGUOUS_SAME_BAR"


def test_two_r_outcome_covers_short_cost_and_invalid_future_range():
    rows = series(2)
    signal = {"side": "SHORT", "entry_price": "100", "stop_loss": "101",
              "trigger_bar_timestamp": rows[-1]["timestamp"]}
    stamp = rows[-1]["timestamp"] + 300
    result = evaluate_two_r_outcome(signal, [candle(stamp, h="100.5", low="97.8")],
                                    costs_per_share="0.1")
    assert result["outcome"] == "TWO_R_FIRST"
    with pytest.raises(ValueError, match="INVALID_FUTURE_CANDLE_RANGE"):
        evaluate_two_r_outcome(signal, [candle(stamp, h="99", low="100")])


def _optional_setup_fixture():
    from services.scan_validation import _independent_intraday_structure_evidence

    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    rows = [
        candle(base, o="105.8", h="106.0", low="105.0", c="105.9"),
        candle(base + 300, o="105.9", h="106.2", low="105.2", c="106.1"),
        candle(base + 600, o="106.1", h="106.4", low="104.8", c="106.3"),
        candle(base + 900, o="106.3", h="106.4", low="105.7", c="106.0"),
        candle(base + 1200, o="106.0", h="106.6", low="105.9", c="106.5"),
    ]
    fifteen_base = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    fifteen = [
        candle(fifteen_base + index * 900,
               o=str(90 + index / 100), h=str(91 + index / 100),
               low=str(89 + index / 100), c=str(90.5 + index / 100))
        for index in range(30)
    ]
    evidence = sorted(_independent_intraday_structure_evidence(rows, fifteen))
    reported = [
        {"timeframe": tf, "kind": kind, "timestamp": stamp, "price": str(price)}
        for tf, kind, stamp, price in evidence
    ]
    obstacles = [str(price) for _tf, _kind, _stamp, price in evidence]
    pullback_low, pullback_high = Decimal("105.7"), Decimal("106.4")
    atr = Decimal("1")
    entry, stop, target = Decimal("106.5"), Decimal("105.2"), Decimal("109.1")
    one_r = entry - stop
    session_high = max(Decimal(row["high"]) for row in rows)
    session_low = min(Decimal(row["low"]) for row in rows)
    available = Decimal("0.85") * Decimal("30") - (session_high - session_low)
    signal = {
        "status": "SIGNAL", "side": "LONG",
        "trigger_bar_timestamp": rows[-1]["timestamp"],
        "entry_reference": str(entry), "stop_loss": str(stop),
        "target_price": str(target), "one_r": str(one_r),
        "runway_r": str(available / one_r), "score": "100",
        "module_scores": {
            "adx_momentum": "100", "dual_relative_strength": "100",
            "time_of_day_rvol": "100", "golden_retracement": "100",
            "candle_conviction_spread": "100",
        },
        "setup_window": {"impulse_bars": 3, "pullback_bars": 1},
        "runway_constraints": {
            "pullback_low": str(pullback_low), "pullback_high": str(pullback_high),
            "atr14": str(atr), "adr_abs": "30", "day_open": "100",
            "session_high": str(session_high), "session_low": str(session_low),
            "spread_pct": "0", "obstacles": obstacles,
            "intraday_obstacle_evidence": reported,
        },
    }
    reference = {"atr14": "1", "vwap": "105", "adx14_15m": "22"}
    return rows, fifteen, signal, reference


def test_setup_decision_reconstructs_impulse_pullback_15m_and_runway():
    rows, fifteen, signal, reference = _optional_setup_fixture()
    result = validate_setup_decision(
        signal, rows, candles_15m=fifteen, reference_indicators=reference,
        minimum_score=75, tick_size="0.05",
    )
    assert result["valid"] is True
    assert result["checks"]["impulse_pullback_reconstruction"] == "PASS"
    assert result["checks"]["independent_15m_adx"] == "PASS"
    assert result["checks"]["independent_2r_runway"] == "PASS"


@pytest.mark.parametrize("mutation,reason", [
    ("window_length", "INVALID_IMPULSE_PULLBACK_WINDOW_LENGTH"),
    ("window_missing", "SETUP_WINDOW_NOT_IN_CURRENT_SESSION_CANDLES"),
    ("window_gap", "INDEPENDENT_SETUP_WINDOW_GAP_OR_LENGTH_MISMATCH"),
    ("impulse_direction", "IMPULSE_DIRECTION_DOES_NOT_MATCH_SIGNAL_SIDE"),
    ("impulse_range", "IMPULSE_RANGE_INVALID"),
    ("retracement", "INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"),
    ("adx_input", "INDEPENDENT_15M_ADX_INPUT_UNAVAILABLE"),
    ("adx_low", "INDEPENDENT_15M_ADX_BELOW_18"),
    ("runway_missing", "RUNWAY_CONSTRAINT_INPUTS_MISSING"),
    ("pullback_extremes", "REPORTED_PULLBACK_EXTREMES_DO_NOT_MATCH_COMPLETED_CANDLES"),
    ("atr_mismatch", "REPORTED_RUNWAY_ATR_DIFFERS_FROM_INDEPENDENT_ATR"),
    ("structure_mismatch", "INTRADAY_STRUCTURE_EVIDENCE_DOES_NOT_MATCH_COMPLETED_CANDLES"),
    ("obstacle_missing", "INTRADAY_STRUCTURE_MISSING_FROM_RUNWAY_OBSTACLES"),
    ("invalid_runway", "RUNWAY_CONSTRAINT_INPUT_INVALID"),
    ("session_range", "SESSION_RANGE_DOES_NOT_MATCH_COMPLETED_CANDLES"),
    ("stop_mismatch", "STRUCTURAL_STOP_DOES_NOT_MATCH_PULLBACK_ATR_AND_MINIMUM_DISTANCE"),
    ("runway_short", "INDEPENDENT_MINIMUM_2R_RUNWAY_FAILED"),
    ("runway_report", "REPORTED_RUNWAY_R_DOES_NOT_MATCH_INDEPENDENT_RECALCULATION"),
    ("target_boundary", "TARGET_OUTSIDE_INDEPENDENT_2R_RUNWAY_BOUNDARY"),
])
def test_setup_decision_rejects_independent_setup_and_runway_mutations(mutation, reason):
    rows, fifteen, signal, reference = _optional_setup_fixture()
    if mutation == "window_length":
        signal["setup_window"]["impulse_bars"] = 2
    elif mutation == "window_missing":
        signal["setup_window"] = {"impulse_bars": 5, "pullback_bars": 4}
    elif mutation == "window_gap":
        rows[1]["timestamp"] += 60
    elif mutation == "impulse_direction":
        rows[2]["close"] = "99"
    elif mutation == "impulse_range":
        for row in rows[:3]:
            row.update({"open": "100", "high": "100", "low": "100", "close": "101"})
    elif mutation == "retracement":
        rows[3]["low"] = "100.5"
    elif mutation == "adx_input":
        fifteen = fifteen[:29]
    elif mutation == "adx_low":
        reference["adx14_15m"] = "17.9"
    elif mutation == "runway_missing":
        signal.pop("runway_constraints")
    elif mutation == "pullback_extremes":
        signal["runway_constraints"]["pullback_low"] = "103.6"
    elif mutation == "atr_mismatch":
        signal["runway_constraints"]["atr14"] = "1.1"
    elif mutation == "structure_mismatch":
        signal["runway_constraints"]["intraday_obstacle_evidence"] = []
    elif mutation == "obstacle_missing":
        signal["runway_constraints"]["obstacles"] = []
    elif mutation == "invalid_runway":
        signal["runway_constraints"]["adr_abs"] = "0"
    elif mutation == "session_range":
        signal["runway_constraints"]["session_high"] = "105.9"
    elif mutation == "stop_mismatch":
        available = Decimal(signal["runway_r"]) * Decimal(signal["one_r"])
        signal["stop_loss"] = "102.95"
        signal["one_r"] = "3.55"
        signal["target_price"] = "113.60"
        signal["runway_r"] = str(available / Decimal("3.55"))
    elif mutation == "runway_short":
        signal["runway_constraints"]["adr_abs"] = "3"
    elif mutation == "runway_report":
        signal["runway_r"] = "2.5"
    elif mutation == "target_boundary":
        signal["target_price"] = "131"
    result = validate_setup_decision(
        signal, rows, candles_15m=fifteen, reference_indicators=reference,
        minimum_score=75, tick_size="0.05",
    )
    assert result["valid"] is False
    assert result["failure_reason"] == reason



def _optional_short_setup_fixture():
    from services.scan_validation import _independent_intraday_structure_evidence

    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    rows = [
        candle(base, o="108.0", h="108.2", low="106.5", c="107.5"),
        candle(base + 300, o="107.5", h="107.7", low="106.0", c="106.5"),
        candle(base + 600, o="106.5", h="106.7", low="105.5", c="106.0"),
        candle(base + 900, o="106.0", h="106.2", low="105.6", c="106.0"),
        candle(base + 1200, o="106.2", h="106.2", low="104.6", c="105.0"),
    ]
    fifteen_base = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())
    fifteen = [
        candle(fifteen_base + index * 900,
               o=str(120 + index / 100), h=str(121 + index / 100),
               low=str(119 + index / 100), c=str(120.5 + index / 100))
        for index in range(30)
    ]
    evidence = sorted(_independent_intraday_structure_evidence(rows, fifteen))
    reported = [
        {"timeframe": tf, "kind": kind, "timestamp": stamp, "price": str(price)}
        for tf, kind, stamp, price in evidence
    ]
    obstacles = [str(price) for _tf, _kind, _stamp, price in evidence]
    pullback_low, pullback_high = Decimal("105.6"), Decimal("106.2")
    atr = Decimal("0.5")
    entry, stop, target = Decimal("105.0"), Decimal("106.45"), Decimal("102.1")
    one_r = stop - entry
    session_high = max(Decimal(row["high"]) for row in rows)
    session_low = min(Decimal(row["low"]) for row in rows)
    available = Decimal("0.85") * Decimal("30") - (session_high - session_low)
    signal = {
        "status": "SIGNAL", "side": "SHORT",
        "trigger_bar_timestamp": rows[-1]["timestamp"],
        "entry_reference": str(entry), "stop_loss": str(stop),
        "target_price": str(target), "one_r": str(one_r),
        "runway_r": str(available / one_r), "score": "100",
        "module_scores": {
            "adx_momentum": "100", "dual_relative_strength": "100",
            "time_of_day_rvol": "100", "golden_retracement": "100",
            "candle_conviction_spread": "100",
        },
        "setup_window": {"impulse_bars": 3, "pullback_bars": 1},
        "runway_constraints": {
            "pullback_low": str(pullback_low), "pullback_high": str(pullback_high),
            "atr14": str(atr), "adr_abs": "30", "day_open": "110",
            "session_high": str(session_high), "session_low": str(session_low),
            "spread_pct": "0", "obstacles": obstacles,
            "intraday_obstacle_evidence": reported,
        },
    }
    reference = {"atr14": "0.5", "vwap": "106", "adx14_15m": "22"}
    return rows, fifteen, signal, reference


def test_setup_decision_reconstructs_short_impulse_pullback_and_runway():
    rows, fifteen, signal, reference = _optional_short_setup_fixture()
    result = validate_setup_decision(
        signal, rows, candles_15m=fifteen, reference_indicators=reference,
        minimum_score=75, tick_size="0.05",
    )
    assert result["valid"] is True
    assert result["checks"]["impulse_pullback_reconstruction"] == "PASS"
    assert result["checks"]["independent_15m_adx"] == "PASS"
    assert result["checks"]["independent_2r_runway"] == "PASS"


def test_two_r_outcome_rejects_negative_costs_with_positive_risk():
    rows = series(2)
    signal = {"side": "LONG", "entry_price": "100", "stop_loss": "99",
              "trigger_bar_timestamp": rows[-1]["timestamp"]}
    with pytest.raises(ValueError, match="INVALID_OUTCOME_RISK_OR_COSTS"):
        evaluate_two_r_outcome(signal, [], costs_per_share="-0.01")


@pytest.mark.parametrize("side", ["LONG", "SHORT"])
def test_structural_stop_beyond_entry_is_rejected_before_minimum_distance_widening(side):
    from decimal import Decimal
    rows, signal = _valid_signal(side)
    atr14 = Decimal(signal["runway_constraints"]["atr14"])
    entry = Decimal(signal["entry_reference"])
    if side == "LONG":
        invalid_raw_stop = entry + Decimal("0.06")
        pullback_low = invalid_raw_stop + Decimal("0.5") * atr14
        signal["runway_constraints"]["pullback_low"] = str(pullback_low)
        signal["runway_constraints"]["pullback_high"] = str(pullback_low + Decimal("0.01"))
    else:
        invalid_raw_stop = entry - Decimal("0.06")
        pullback_high = invalid_raw_stop - Decimal("0.5") * atr14
        signal["runway_constraints"]["pullback_high"] = str(pullback_high)
        signal["runway_constraints"]["pullback_low"] = str(pullback_high - Decimal("0.01"))
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size="0.05")
    assert result["valid"] is False
    assert result["failure_reason"] == "STOP_NOT_BEYOND_SETUP_INVALIDATION"


def test_stop_policy_rejects_minimum_distance_above_maximum(monkeypatch):
    from decimal import Decimal
    from services import paper_risk_config
    rows, fifteen, signal, reference = _optional_setup_fixture()
    monkeypatch.setattr(paper_risk_config, "MINIMUM_STOP_DISTANCE_PCT", Decimal("2.0"))
    monkeypatch.setattr(paper_risk_config, "MAX_STOP_DISTANCE_PCT", Decimal("1.5"))
    result = validate_setup_decision(
        signal, rows, candles_15m=fifteen, reference_indicators=reference,
        minimum_score=75, tick_size="0.05",
    )
    assert result["valid"] is False
    assert result["failure_reason"] == "STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"


def test_stop_policy_rejects_structural_stop_above_maximum_distance(monkeypatch):
    from decimal import Decimal
    from services import paper_risk_config
    rows, fifteen, signal, reference = _optional_setup_fixture()
    monkeypatch.setattr(paper_risk_config, "MINIMUM_STOP_DISTANCE_PCT", Decimal("0.1"))
    monkeypatch.setattr(paper_risk_config, "MAX_STOP_DISTANCE_PCT", Decimal("1.0"))
    result = validate_setup_decision(
        signal, rows, candles_15m=fifteen, reference_indicators=reference,
        minimum_score=75, tick_size="0.05",
    )
    assert result["valid"] is False
    assert result["failure_reason"] == "STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM"
