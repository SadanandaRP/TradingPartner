from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo
from services.strategy_engine import ema,atr,rsi,vwap,relative_volume,score_signal,size_position,target_stop_r,evaluate_setup

def bars(n=60):
    base=int(datetime(2026,12,7,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    return [{"timestamp":base+i*300,"open":str(100+i*.1),"high":str(101+i*.1),"low":str(99+i*.1),"close":str(100.5+i*.1),"volume":"1000"} for i in range(n)]

def test_indicators_are_computed_from_supplied_bars():
    c=bars()
    assert ema([Decimal("1"),Decimal("2"),Decimal("3")],2)[1] == Decimal("1.5")
    assert atr(c,14)[-1] is not None
    assert rsi([Decimal(str(100+i)) for i in range(20)],14)[-1] == Decimal("100")
    assert vwap(c)[-1] is not None
    assert relative_volume(c,20)[-1] == Decimal("1")

def test_score_and_risk_sizing():
    parts={"adx_momentum":100,"dual_relative_strength":100,"time_of_day_rvol":100,"golden_retracement":100,"candle_conviction_spread":100}
    assert score_signal(parts)==Decimal("100")
    s=size_position("5000","100","99",risk_pct=".5")
    assert s["quantity"]==25 and Decimal(s["estimated_stop_risk"])==Decimal("25")

def test_profit_lock_ladder():
    assert target_stop_r("1.55","100","1","LONG")["locked_r"]==0
    assert target_stop_r("2","100","1","LONG")["locked_r"]==Decimal("1.80")
    assert target_stop_r("2.5","100","1","SHORT")["locked_r"]==Decimal("2.15")
    uncapped = target_stop_r("12","100","1","LONG")
    assert uncapped["peak_r"] == Decimal("12")
    assert uncapped["lock_peak_r"] == Decimal("12")
    assert uncapped["locked_r"] == Decimal("11.55")
    capped = target_stop_r("12","100","1","LONG",peak_cap_r="10")
    assert capped["peak_r"] == Decimal("12")
    assert capped["lock_peak_r"] == Decimal("10")
    assert capped["locked_r"] == Decimal("9.55")
    further = target_stop_r("25","100","1","LONG",peak_cap_r="10")
    assert further["peak_r"] == Decimal("25")
    assert further["lock_peak_r"] == Decimal("10")
    assert further["locked_r"] == Decimal("9.55")

def test_insufficient_bars_fail_closed():
    assert evaluate_setup("TEST",bars(20),bars(20),tick_size=".05",obstacles=["110"],adr_abs="10",day_range="1")["status"]=="REJECTED"


def test_strategy_runway_requires_two_full_risk_units():
    from services.strategy_engine import stop_and_runway
    accepted=stop_and_runway("LONG","100",{"low":"99","high":"100"}, "1","0.05",
        ["105"],"10","0")
    assert accepted is not None and accepted["r_available"] >= Decimal("2")
    rejected=stop_and_runway("LONG","100",{"low":"99","high":"100"}, "1","0.05",
        ["101.5"],"10","0")
    assert rejected is None

def test_cost_inclusive_sizing_and_non_finite_values_fail_closed():
    from services.strategy_engine import dec
    import pytest
    sized=size_position("5000","100","99",risk_pct=".5",fee_rate=".0005",fixed_cost="40")
    assert sized["quantity"]==0
    assert sized["reason"]=="FIXED_COST_EXCEEDS_RISK_BUDGET"
    with pytest.raises(ValueError,match="finite"):
        dec("NaN")
    with pytest.raises(ValueError,match="LONG or SHORT"):
        target_stop_r("2","100","1","SIDEWAYS")

def test_adr_runway_uses_consumed_session_high_low_range_not_net_directional_travel():
    from services.strategy_engine import stop_and_runway_diagnostic
    levels, reason = stop_and_runway_diagnostic(
        "LONG", "100", {"low":"99","high":"100"}, "1", "0.05", ["120"], "10", "8", None)
    assert levels is None and reason == "MINIMUM_2R_RUNWAY_NOT_AVAILABLE"


def test_obstacle_buffer_uses_observed_spread_and_one_tick_floor():
    from services.strategy_engine import stop_and_runway_diagnostic
    levels, reason = stop_and_runway_diagnostic(
        "LONG", "100", {"low":"99.5","high":"100"}, "1", "0.05", ["103"], "10", "0", "0.20")
    assert reason is None
    assert levels["obstacle_buffer"] == Decimal("0.20")
    assert levels["runway"] == Decimal("2.80")


def test_directional_session_travel_uses_side_and_session_open():
    from services.strategy_engine import directional_session_travel
    assert directional_session_travel("LONG","102","100")==Decimal("2")
    assert directional_session_travel("SHORT","98","100")==Decimal("2")
    assert directional_session_travel("LONG","98","100")==Decimal("0")
    assert directional_session_travel("SHORT","102","100")==Decimal("0")


def test_fixed_fifty_rupee_round_levels_do_not_create_artificial_obstacles():
    from services.strategy_engine import stop_and_runway
    long_result=stop_and_runway("LONG","149",{"low":"148.5","high":"149"},
        "1","0.05",["200"],"100","0")
    short_result=stop_and_runway("SHORT","151",{"low":"151","high":"152.5"},
        "1","0.05",["100"],"100","0")
    assert long_result is not None and long_result["r_available"] >= Decimal("2")
    assert short_result is not None and short_result["r_available"] >= Decimal("2")


def test_impulse_pullback_windows_cover_all_disjoint_allowed_lengths():
    from services.strategy_engine import disjoint_impulse_pullback_windows
    rows=[{"i":i} for i in range(10)]
    windows=list(disjoint_impulse_pullback_windows(rows))
    assert {(k,m) for k,m,_,_ in windows}=={
        (k,m) for k in range(3,6) for m in range(1,5) if k+m+1<=len(rows)}
    for k,m,impulse,pullback in windows:
        assert len(impulse)==k and len(pullback)==m
        assert impulse[-1]["i"]+1==pullback[0]["i"]
        assert pullback[-1]["i"]==rows[-2]["i"]

def test_retracement_uses_deepest_pullback_extreme():
    from services.strategy_engine import pullback_retracement
    pull=[{"low":"96","high":"99"},{"low":"90","high":"100"}]
    assert pullback_retracement("LONG","110","90",pull)==Decimal("1")
    short=[{"low":"101","high":"104"},{"low":"100","high":"108"}]
    assert pullback_retracement("SHORT","110","90",short)==Decimal(".9")


def test_v219_score_weights_match_five_specified_components():
    assert score_signal({"adx_momentum":100,"dual_relative_strength":0,
        "time_of_day_rvol":0,"golden_retracement":0,"candle_conviction_spread":0})==25
    assert score_signal({"adx_momentum":0,"dual_relative_strength":100,
        "time_of_day_rvol":0,"golden_retracement":0,"candle_conviction_spread":0})==25
    assert score_signal({"adx_momentum":0,"dual_relative_strength":0,
        "time_of_day_rvol":100,"golden_retracement":0,"candle_conviction_spread":0})==20

def test_candle_conviction_spread_score_is_bounded_and_directional():
    from services.strategy_engine import candle_conviction_spread_score
    long_score=candle_conviction_spread_score("LONG",
        {"open":"100","high":"102","low":"99","close":"101.8"},"0.02")
    short_score=candle_conviction_spread_score("SHORT",
        {"open":"102","high":"103","low":"100","close":"100.2"},"0.02")
    assert 0<=long_score<=100 and 0<=short_score<=100
    assert long_score>50 and short_score>50

def test_targets_are_rounded_conservatively_to_instrument_tick():
    from services.strategy_engine import round_target_to_tick
    assert round_target_to_tick("101.03",".05","LONG")==Decimal("101.00")
    assert round_target_to_tick("98.97",".05","SHORT")==Decimal("99.00")


def test_aggregate_15m_uses_only_three_real_contiguous_five_minute_bars():
    from services.strategy_engine import aggregate_15m
    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    rows = [
        {"timestamp": base + i * 300, "open": str(100+i), "high": str(102+i),
         "low": str(99+i), "close": str(101+i), "volume": "100"}
        for i in range(6)
    ]
    aggregated = aggregate_15m(rows)
    assert len(aggregated) == 2
    assert aggregated[0]["timestamp"] == base
    assert aggregated[0]["open"] == rows[0]["open"]
    assert aggregated[0]["close"] == rows[2]["close"]
    assert aggregated[0]["high"] == max(Decimal(x["high"]) for x in rows[:3])
    assert aggregated[0]["low"] == min(Decimal(x["low"]) for x in rows[:3])
    assert aggregated[0]["volume"] == sum(Decimal(x["volume"]) for x in rows[:3])
    assert aggregate_15m(rows[:2]) == []


def test_strategy_uses_batch_indicators_when_rolling_snapshot_is_not_synchronized(monkeypatch):
    import services.strategy_engine as engine
    candles5 = bars(60)
    candles15 = bars(30)
    called = []
    original_ema = engine.ema
    def tracked_ema(*args, **kwargs):
        called.append(True)
        return original_ema(*args, **kwargs)
    monkeypatch.setattr(engine, "ema", tracked_ema)
    snapshot = {
        "status": "READY", "rolling_sync_status": "PENDING_BUILDER_UPDATE",
        "latest_5m_timestamp": candles5[-1]["timestamp"],
        "latest_15m_timestamp": candles15[-1]["timestamp"],
        "feed_generation": 7, "ema20": "999", "atr14": "999",
        "vwap": "999", "relative_volume20": "999", "adx14": "999",
    }
    engine.evaluate_setup(
        "TEST", candles5, candles15, tick_size=".05", obstacles=["120"],
        adr_abs="10", day_range="1", indicator_snapshot=snapshot,
        feed_generation=7,
    )
    assert called


def test_no_signal_returns_setup_stage_diagnostics():
    candles = bars(60)
    session = bars(10)
    result = evaluate_setup("TEST", candles, candles, tick_size=".05",
        obstacles=["120"], adr_abs="10", day_range="1",
        session_candles=session, time_of_day_rvol="1.5")
    assert result["status"] == "NO_SIGNAL"
    diagnostic = result["setup_diagnostics"]
    assert diagnostic["windows_tested"] > 0
    assert diagnostic["directional_impulses"] > 0
    assert diagnostic["session_bars"] == 10



def test_stop_and_runway_diagnostics_distinguish_stop_distance_from_2r_runway():
    from services.strategy_engine import stop_and_runway_diagnostic, setup_no_signal_reason

    stop_levels, stop_reason = stop_and_runway_diagnostic(
        "LONG", "100", {"low": "99.2", "high": "100"}, "1", ".05",
        ["110"], "10", "0")
    assert stop_levels is not None
    assert stop_reason is None

    runway_levels, runway_reason = stop_and_runway_diagnostic(
        "LONG", "100", {"low": "99", "high": "100"}, "1", ".05",
        ["101.5"], "10", "0")
    assert runway_levels is None
    assert runway_reason == "MINIMUM_2R_RUNWAY_NOT_AVAILABLE"

    assert setup_no_signal_reason({
        "valid_triggers": 7, "score_passes": 7,
        "stop_distance_failures": 0, "runway_failures": 7,
        "level_validation_failures": 0}) == "MINIMUM_2R_RUNWAY_NOT_AVAILABLE"
    assert setup_no_signal_reason({
        "valid_triggers": 7, "score_passes": 7,
        "stop_distance_failures": 7, "runway_failures": 0,
        "level_validation_failures": 0}) == "STOP_DISTANCE_OUT_OF_RANGE"
    assert setup_no_signal_reason({
        "valid_triggers": 0, "score_passes": 0,
        "windows_tested": 2,
        "window_records": [
            {"rejection_stage": "IMPULSE", "rejection_reason": "IMPULSE_NOT_DIRECTIONAL"},
            {"attempts": [{
                "rejection_stage": "PULLBACK_RETRACEMENT",
                "rejection_reason": "PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"}]},
        ],
        "stop_distance_failures": 0, "runway_failures": 0,
        "level_validation_failures": 0}) == "PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"


def test_setup_no_signal_reason_reports_actual_trigger_failure():
    from services.strategy_engine import setup_no_signal_reason

    diagnostics = {
        "valid_triggers": 0, "score_passes": 0, "windows_tested": 1,
        "window_records": [{"attempts": [{
            "rejection_stage": "TRIGGER_CONFIRMATION",
            "rejection_reason": "TRIGGER_CLOSE_NOT_ABOVE_PREVIOUS_HIGH,BODY_BELOW_50_PERCENT",
        }]}],
    }
    assert setup_no_signal_reason(diagnostics) == (
        "TRIGGER_CLOSE_NOT_ABOVE_PREVIOUS_HIGH,BODY_BELOW_50_PERCENT"
    )


def test_setup_no_signal_reason_reports_gap_when_no_setup_window_is_valid():
    from services.strategy_engine import setup_no_signal_reason

    assert setup_no_signal_reason({
        "valid_triggers": 0, "score_passes": 0, "windows_tested": 1,
        "window_records": [{
            "rejection_stage": "SETUP_WINDOW",
            "rejection_reason": "GAP_IN_SETUP_WINDOW",
        }],
    }) == "GAP_IN_SETUP_WINDOW"


def test_setup_diagnostics_record_every_window_and_latest_candle_evidence():
    candles = bars(60)
    session = bars(10)
    result = evaluate_setup("TRACE", candles, candles, tick_size=".05",
        obstacles=["120"], adr_abs="10", day_range="1",
        session_candles=session, time_of_day_rvol="1.5")
    diagnostic = result["setup_diagnostics"]
    assert len(diagnostic["window_records"]) == diagnostic["windows_tested"]
    assert diagnostic["latest_5m_candle"]["timestamp"] == session[-1]["timestamp"]
    assert diagnostic["previous_5m_candle"]["timestamp"] == session[-2]["timestamp"]
    first = diagnostic["window_records"][0]
    assert first["impulse_candles"] and first["pullback_candles"]
    assert first["trigger_candle"]["timestamp"] == session[-1]["timestamp"]
    assert first["attempts"]
    assert all("pullback_in_25_60_band" in item for item in first["attempts"])


def test_trigger_diagnostic_exposes_exact_existing_long_comparisons():
    from services.strategy_engine import trigger_diagnostic
    current = {"open":"100","high":"103","low":"99","close":"102.5"}
    previous = {"open":"99","high":"101","low":"98","close":"100"}
    diagnostic = trigger_diagnostic("LONG", current, previous, "1", "101")
    assert diagnostic["passed"] is True
    assert diagnostic["checks"] == {
        "candle_range_valid": True,
        "atr_available": True,
        "vwap_available": True,
        "previous_bar_break": True,
        "body_at_least_50pct": True,
        "close_location": True,
        "vwap_distance_within_2_2_atr": True,
    }
    failed = trigger_diagnostic("LONG", current, previous, "1", "100")
    assert failed["checks"]["previous_bar_break"] is True
    assert failed["checks"]["vwap_distance_within_2_2_atr"] is False
    assert "vwap_distance_within_2_2_atr" in failed["failed_checks"]


def test_missing_spread_uses_neutral_score_without_fabricating_a_value():
    from services.strategy_engine import candle_conviction_spread_score
    candle = {"open":"100", "high":"102", "low":"99", "close":"101.8"}
    score = candle_conviction_spread_score("LONG", candle, None)
    assert Decimal("0") <= score <= Decimal("100")


def test_observed_spread_above_one_percent_is_scored_smoothly():
    from services.strategy_engine import candle_conviction_spread_score
    candle = {"open":"100", "high":"102", "low":"99", "close":"101.8"}
    low = candle_conviction_spread_score("LONG", candle, "0.5")
    high = candle_conviction_spread_score("LONG", candle, "1.5")
    assert high < low


def test_strategy_signal_preserves_tick_size_for_executable_entry_contract(monkeypatch):
    import services.strategy_engine as engine

    session = bars(10)
    # A rising impulse followed by a 50% retracement and bullish trigger.
    session[-5].update({"open":"100", "high":"101", "low":"99", "close":"100.5"})
    session[-4].update({"open":"100.5", "high":"102", "low":"100", "close":"101.5"})
    session[-3].update({"open":"101.5", "high":"103", "low":"101", "close":"102.5"})
    session[-2].update({"open":"102.5", "high":"102.8", "low":"101.7", "close":"101.8"})
    session[-1].update({"open":"101.5", "high":"103", "low":"101.2", "close":"102.5"})
    impulse = session[-5:-2]
    pullback = session[-2:-1]
    monkeypatch.setattr(engine, "disjoint_impulse_pullback_windows",
        lambda rows: [(3, 1, impulse, pullback)])
    monkeypatch.setattr(engine, "ema", lambda values, period: [Decimal("100")] * len(values))
    monkeypatch.setattr(engine, "atr", lambda candles, period=14: [Decimal("1")] * len(candles))
    monkeypatch.setattr(engine, "vwap", lambda candles: [Decimal("100")] * len(candles))
    monkeypatch.setattr(engine, "relative_volume", lambda candles, lookback=20: [Decimal("2")] * len(candles))
    monkeypatch.setattr(engine, "adx", lambda candles, period=14: [Decimal("25")] * len(candles))
    monkeypatch.setattr(engine, "trigger_diagnostic", lambda *args: {"passed": True, "failed_checks": []})
    monkeypatch.setattr(engine, "score_signal", lambda parts: Decimal("90"))
    monkeypatch.setattr(engine, "stop_and_runway_diagnostic", lambda *args: (
        {"stop": Decimal("101.2"), "one_r": Decimal("1.3"), "runway": Decimal("6"),
         "r_available": Decimal("4.6"), "target": Decimal("105.1")}, None))

    result = engine.evaluate_setup("TEST", bars(60), bars(60), tick_size="0.05",
        obstacles=["110"], adr_abs="20", day_range="3", day_open="100",
        session_candles=session, time_of_day_rvol="2")

    assert result["status"] == "SIGNAL"
    assert result["tick_size"] == "0.05"
    assert result["runway_constraints"]["travel_basis"] == "DIRECTIONAL_FROM_SESSION_OPEN_DIAGNOSTIC_ONLY"
    assert result["runway_constraints"]["adr_basis"] == "14_COMPLETED_SESSION_AVERAGE_HIGH_LOW_RANGE_MINUS_CURRENT_SESSION_HIGH_LOW"
    # The exact signal payload must be accepted by the executable order contract.
    from services.execution_contract import build_executable_order_terms
    terms = build_executable_order_terms(result, {
        "quote_valid": True, "quote_fresh": True, "source": "FYERS",
        "bid": "102.45", "ask": "102.50",
    })
    assert terms["tick_size"] == "0.05"


def test_relative_strength_score_is_mirrored_for_short_direction():
    from services.strategy_engine import directional_relative_strength_score
    assert directional_relative_strength_score("80", "LONG") == Decimal("80")
    assert directional_relative_strength_score("80", "SHORT") == Decimal("20")
    assert directional_relative_strength_score("50", "LONG") == Decimal("50")
    assert directional_relative_strength_score("50", "SHORT") == Decimal("50")
