from datetime import datetime
from zoneinfo import ZoneInfo

from services.scan_validation import (
    _independent_intraday_structure_evidence,
    validate_candles,
    verify_indicators,
)
from services.strategy_engine import aggregate_15m


def bars(n=90):
    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    return [
        {"timestamp": base + i * 300, "open": str(100 + i * .1),
         "high": str(101 + i * .1), "low": str(99 + i * .1),
         "close": str(100.5 + i * .1), "volume": "1000"}
        for i in range(n)
    ]


def _structure_evidence(rows):
    observed = sorted(_independent_intraday_structure_evidence(rows, None))
    evidence = [{"timeframe": tf, "kind": kind, "timestamp": stamp, "price": str(price)}
                for tf, kind, stamp, price in observed]
    obstacles = ["110.00"] + [str(price) for _tf, _kind, _stamp, price in observed]
    return evidence, obstacles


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


def test_rolling_indicator_snapshot_matches_independent_reference_calculations():
    from services.strategy_engine import atr, vwap, adx, ema, relative_volume
    five = bars(120)
    fifteen = aggregate_15m(five)
    snapshot = {
        "status": "READY", "rolling_sync_status": "SYNCED",
        "indicator_source": "CANDLE_STORE_COMPLETED_CANDLES",
        "generation": 7, "indicator_source_generation": 7,
        "indicator_source_timestamps": {"5m": five[-1]["timestamp"], "15m": fifteen[-1]["timestamp"]},
        "latest_5m_timestamp": five[-1]["timestamp"],
        "latest_15m_timestamp": fifteen[-1]["timestamp"],
        "ema20": str(ema([row["close"] for row in five], 20)[-1]),
        "atr14": str(atr(five, 14)[-1]),
        "vwap": str(vwap(five)[-1]),
        "relative_volume20": str(relative_volume(five, 20)[-1]),
        "adx14": str(adx(fifteen, 14)[-1]),
    }
    result = verify_indicators(five, fifteen, indicator_snapshot=snapshot)
    assert result["valid"] is True
    assert all(row["status"] == "PASS" for row in result["checks"].values())


def test_indicator_validation_rejects_unsynchronized_rolling_snapshot():
    five = bars(120)
    fifteen = aggregate_15m(five)
    result = verify_indicators(five, fifteen)
    assert result["valid"] is False
    assert all(row["status"] == "UNAVAILABLE" for row in result["checks"].values())


def test_indicator_validation_fails_closed_on_corrupt_input():
    five = bars(120)
    five[-1] = {**five[-1], "close": "NaN"}
    result = verify_indicators(five, aggregate_15m(bars(120)))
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


def test_valid_long_signal_passes_independent_trigger_score_and_risk_checks():
    from services.scan_validation import validate_setup_decision
    from services.scan_validation import _reference_atr
    from decimal import Decimal, ROUND_FLOOR
    rows = bars(60)
    for index, row in enumerate(rows):
        base = Decimal("106.50") + Decimal(index) * Decimal("0.01")
        row.update({"open": str(base), "high": str(base + Decimal("0.20")),
                    "low": str(base - Decimal("0.20")), "close": str(base + Decimal("0.10"))})
    rows[-1] = {**rows[-1], "open": "105.50", "high": "108.00",
                "low": "105.00", "close": "107.50"}
    atr14 = _reference_atr(rows, 14)
    entry = Decimal("107.50")
    minimum_distance = max(atr14, entry * Decimal("0.0045"))
    expected_stop = ((entry - minimum_distance) / Decimal("0.05")).to_integral_value(rounding=ROUND_FLOOR) * Decimal("0.05")
    one_r = entry - expected_stop
    target = entry + Decimal("2") * one_r
    runway_r = Decimal("2.45") / one_r
    pullback_low = Decimal("107.20") + Decimal("0.5") * atr14
    modules = {"adx_momentum": "100", "dual_relative_strength": "100",
               "time_of_day_rvol": "100", "golden_retracement": "100",
               "candle_conviction_spread": "100"}
    structure_evidence, structure_obstacles = _structure_evidence(rows)
    signal = {"status": "SIGNAL", "side": "LONG",
              "trigger_bar_timestamp": rows[-1]["timestamp"],
              "entry_reference": str(entry), "stop_loss": str(expected_stop),
              "target_price": str(target), "one_r": str(one_r),
              "runway_r": str(runway_r), "score": "100",
              "runway_constraints": {"pullback_low": str(pullback_low),
                  "pullback_high": str(pullback_low + Decimal("0.50")), "atr14": str(atr14),
                  "adr_abs": "20.00", "day_open": "107.50", "session_high": "108.00", "session_low": "105.00", "spread_pct": "0.00",
                  "obstacles": structure_obstacles,
                  "intraday_obstacle_evidence": structure_evidence},
              "module_scores": modules}
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size=".05")
    assert result["valid"] is True
    assert result["checks"] == {
        "price_and_risk_arithmetic": "PASS",
        "session_range_adr_consumption": "PASS",
        "spread_adjusted_obstacle_buffer": "PASS",
        "composite_score": "PASS",
        "trigger_candle": "PASS",
        "independent_2r_runway": "PASS",
        "target_within_runway_boundary": "PASS",
    }


def test_historical_two_r_outcome_distinguishes_stop_target_and_same_bar_ambiguity():
    from services.scan_validation import evaluate_two_r_outcome, summarize_two_r_outcomes
    from datetime import datetime
    from zoneinfo import ZoneInfo
    stamp=int(datetime(2026,12,7,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    signal={"symbol":"TEST","side":"LONG","entry_price":"100","stop_loss":"98","trigger_bar_timestamp":stamp}
    target=evaluate_two_r_outcome(signal,[{"timestamp":stamp+300,"high":"104.10","low":"99.50"}],costs_per_share="0.10")
    stopped=evaluate_two_r_outcome(signal,[{"timestamp":stamp+300,"high":"101","low":"97.90"}],costs_per_share="0.10")
    ambiguous=evaluate_two_r_outcome(signal,[{"timestamp":stamp+300,"high":"105","low":"97"}],costs_per_share="0.10")
    assert target["outcome"]=="TWO_R_FIRST"
    assert stopped["outcome"]=="STOP_FIRST"
    assert ambiguous["outcome"]=="AMBIGUOUS_SAME_BAR"
    summary=summarize_two_r_outcomes([target,stopped,ambiguous])
    assert summary["resolved_sample_size"]==2
    assert summary["two_r_first_rate"]==0.5
    assert summary["AMBIGUOUS_SAME_BAR"]==1


def test_decision_replay_accepts_identical_engine_output():
    from services.scan_validation import verify_decision_replay
    row = {"status": "NO_SIGNAL", "reason": "ADX_BELOW_18",
           "setup_diagnostics": {"windows_tested": 0}}
    result = verify_decision_replay(row, dict(row))
    assert result["valid"] is True
    assert result["status"] == "PASS"


def test_decision_replay_rejects_changed_decision_or_score():
    from services.scan_validation import verify_decision_replay
    original = {"status": "SIGNAL", "side": "LONG", "score": "82.5"}
    replay = {"status": "NO_SIGNAL", "side": "LONG", "score": "82.5"}
    result = verify_decision_replay(original, replay)
    assert result["valid"] is False
    assert "status" in result["mismatched_fields"]


def test_research_quote_falls_back_to_completed_fyers_candles_without_entry_authority():
    from routers.strategy import _research_quote_context
    from datetime import datetime
    from zoneinfo import ZoneInfo
    stamp = int(datetime(2026, 12, 7, 13, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    candles = [
        {"timestamp": stamp - 300, "open": "100", "high": "102", "low": "99", "close": "101", "volume": "1000"},
        {"timestamp": stamp, "open": "101", "high": "103", "low": "100", "close": "102", "volume": "1200"},
    ]
    context, reason = _research_quote_context(None, candles)
    assert reason is None
    assert context["price"] == 102
    assert context["open"] == 100
    assert context["execution_quote_ready"] is False
    assert context["spread_pct"] is None
    assert context["spread_basis"] == "UNAVAILABLE"


def test_research_quote_uses_observed_spread_only_for_valid_quote():
    from routers.strategy import _research_quote_context
    quote = {"quote_valid": True, "breadth_valid": True, "breadth_fresh": True,
             "ltp": 102, "open": 101, "spread_pct": 0.04}
    context, reason = _research_quote_context(quote, [])
    assert reason is None
    assert context["execution_quote_ready"] is True
    assert context["spread_pct"] == 0.04
    assert context["spread_basis"] == "OBSERVED"


def test_research_quote_accepts_observed_spread_above_old_soft_reference():
    from routers.strategy import _research_quote_context
    quote = {"quote_valid": True, "breadth_valid": True, "breadth_fresh": True,
             "ltp": 102, "open": 101, "spread_pct": 0.11}
    context, reason = _research_quote_context(quote, [])
    assert reason is None
    assert context["execution_quote_ready"] is True
    assert context["spread_pct"] == 0.11
    assert context["spread_basis"] == "OBSERVED"


def test_independent_adx_reference_matches_wilder_engine_on_varied_series():
    from services.scan_validation import _reference_adx
    from services.strategy_engine import adx
    from decimal import Decimal

    base = int(datetime(2026, 12, 7, 9, 15, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    patterns = [
        [2, -1, 3, -2, 1, -3, 2, 1, -2, 3, -1, 2, -3, 1, 2, -2],
        [-2, 1, -3, 2, -1, 3, -2, -1, 2, -3, 1, -2, 3, -1, -2, 2],
        [1, 1, -1, -1, 2, -2, 3, -3, 1, -1, 2, -2, 1, -1, 3, -3],
    ]
    for pattern_index, pattern in enumerate(patterns):
        rows = []
        close = 250 + pattern_index * 20
        for index in range(100):
            open_price = close
            close += pattern[index % len(pattern)] * (1 + (index % 3) * 0.15)
            spread = 0.8 + (index % 5) * 0.17
            high = max(open_price, close) + spread
            low = min(open_price, close) - spread * (0.7 + (index % 4) * 0.1)
            rows.append({
                "timestamp": base + index * 900, "open": str(open_price),
                "high": str(high), "low": str(low), "close": str(close),
                "volume": "1000",
            })
        engine_value = adx(rows, 14)[-1]
        reference_value = _reference_adx(rows, 14)
        assert engine_value is not None
        assert reference_value is not None
        tolerance = max(Decimal("0.00000001"), abs(reference_value) * Decimal("0.0000000001"))
        assert abs(engine_value - reference_value) <= tolerance


def test_independent_adx_reference_handles_insufficient_history():
    from services.scan_validation import _reference_adx
    assert _reference_adx(bars(28), 14) is None


def test_valid_research_quote_without_spread_keeps_ltp_but_is_not_execution_ready():
    from routers.strategy import _research_quote_context
    quote = {
        "quote_valid": True, "breadth_valid": True, "breadth_fresh": True,
        "ltp": 102, "open": 101, "spread_pct": None,
    }
    context, reason = _research_quote_context(quote, [])
    assert reason is None
    assert context["price"] == 102
    assert context["spread_pct"] is None
    assert context["spread_basis"] == "UNAVAILABLE"
    assert context["execution_quote_ready"] is False


def test_independent_runway_validation_rejects_falsified_runway_r():
    from services.scan_validation import validate_setup_decision, _reference_atr
    from decimal import Decimal
    rows = bars(60)
    for index, row in enumerate(rows):
        base = Decimal("106.50") + Decimal(index) * Decimal("0.01")
        row.update({"open": str(base), "high": str(base + Decimal("0.20")),
                    "low": str(base - Decimal("0.20")), "close": str(base + Decimal("0.10"))})
    rows[-1] = {**rows[-1], "open": "105.50", "high": "108.00",
                "low": "105.00", "close": "107.50"}
    atr14 = _reference_atr(rows, 14)
    pullback_low = Decimal("106.50") + Decimal("0.5") * atr14
    modules = {key: "100" for key in (
        "adx_momentum", "dual_relative_strength", "time_of_day_rvol",
        "golden_retracement", "candle_conviction_spread")}
    structure_evidence, structure_obstacles = _structure_evidence(rows)
    signal = {
        "status": "SIGNAL", "side": "LONG",
        "trigger_bar_timestamp": rows[-1]["timestamp"],
        "entry_reference": "107.50", "stop_loss": "106.50",
        "target_price": "109.50", "one_r": "1.00", "runway_r": "2.40",
        "score": "100", "module_scores": modules,
        "runway_constraints": {
            "pullback_low": str(pullback_low), "pullback_high": str(pullback_low + Decimal("0.5")),
            "atr14": str(atr14), "adr_abs": "20.00",
            "day_open": "107.50", "session_high": "108.00", "session_low": "105.00", "spread_pct": "0.00",
            "obstacles": structure_obstacles,
            "intraday_obstacle_evidence": structure_evidence,
        },
    }
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size=".05")
    assert result["valid"] is False
    assert result["failure_reason"] == (
        "REPORTED_RUNWAY_R_DOES_NOT_MATCH_INDEPENDENT_RECALCULATION"
    )


def test_independent_runway_validation_rejects_target_beyond_obstacle():
    from services.scan_validation import validate_setup_decision, _reference_atr
    from decimal import Decimal
    rows = bars(60)
    for index, row in enumerate(rows):
        base = Decimal("106.50") + Decimal(index) * Decimal("0.01")
        row.update({"open": str(base), "high": str(base + Decimal("0.20")),
                    "low": str(base - Decimal("0.20")), "close": str(base + Decimal("0.10"))})
    rows[-1] = {**rows[-1], "open": "105.50", "high": "108.00",
                "low": "105.00", "close": "107.50"}
    atr14 = _reference_atr(rows, 14)
    pullback_low = Decimal("106.50") + Decimal("0.5") * atr14
    modules = {key: "100" for key in (
        "adx_momentum", "dual_relative_strength", "time_of_day_rvol",
        "golden_retracement", "candle_conviction_spread")}
    structure_evidence, structure_obstacles = _structure_evidence(rows)
    signal = {
        "status": "SIGNAL", "side": "LONG",
        "trigger_bar_timestamp": rows[-1]["timestamp"],
        "entry_reference": "107.50", "stop_loss": "106.50",
        "target_price": "110.50", "one_r": "1.00", "runway_r": "2.45",
        "score": "100", "module_scores": modules,
        "runway_constraints": {
            "pullback_low": str(pullback_low), "pullback_high": str(pullback_low + Decimal("0.5")),
            "atr14": str(atr14), "adr_abs": "20.00",
            "day_open": "107.50", "session_high": "108.00", "session_low": "105.00", "spread_pct": "0.00",
            "obstacles": structure_obstacles,
            "intraday_obstacle_evidence": structure_evidence,
        },
    }
    result = validate_setup_decision(signal, rows, minimum_score=75, tick_size=".05")
    assert result["valid"] is False
    assert result["failure_reason"] == "TARGET_OUTSIDE_INDEPENDENT_2R_RUNWAY_BOUNDARY"


def test_liquidity_score_uses_turnover_and_requires_observed_spread():
    from routers.strategy import _research_liquidity_score
    low_turnover = _research_liquidity_score("10000000", "0.10")
    high_turnover = _research_liquidity_score("1000000000", "0.10")
    wider_spread = _research_liquidity_score("100000000", "0.50")
    tighter_spread = _research_liquidity_score("100000000", "0.10")
    assert high_turnover > low_turnover
    assert tighter_spread == wider_spread
    assert _research_liquidity_score("100000000", None) == _research_liquidity_score("100000000", "0.10")


def test_market_regime_gate_allows_only_directional_regimes_with_permission():
    from routers.strategy import _market_signal_gate
    for regime in ("STRONG_BULLISH", "WEAK_BULLISH", "STRONG_BEARISH", "WEAK_BEARISH"):
        decision = _market_signal_gate({"regime": regime, "entries_allowed": True})
        assert decision["allowed"] is True
        assert decision["minimum_score"] == (82 if regime.startswith("WEAK_") else 75)
    for regime in ("SIDEWAYS", "HIGH_VOLATILITY", "ABNORMAL_MARKET"):
        decision = _market_signal_gate({"regime": regime, "entries_allowed": False})
        assert decision["allowed"] is False
        assert decision["reason"] == "MARKET_REGIME_BLOCKED"
    assert _market_signal_gate({"regime": "STRONG_BULLISH", "entries_allowed": False})["allowed"] is False
    assert _market_signal_gate({})["allowed"] is False


def test_independent_validator_rejects_retracement_outside_strategy_band():
    from services.scan_validation import validate_setup_decision
    rows = bars(100)
    rows[-5].update({"open":"100", "high":"101", "low":"99", "close":"100.5"})
    rows[-4].update({"open":"100.5", "high":"103", "low":"100", "close":"102"})
    rows[-3].update({"open":"102", "high":"105", "low":"101", "close":"104"})
    rows[-2].update({"open":"104", "high":"104.5", "low":"101", "close":"102"})
    rows[-1].update({"open":"102", "high":"108", "low":"101.5", "close":"107.5"})
    modules = {key: "100" for key in (
        "adx_momentum", "dual_relative_strength", "time_of_day_rvol",
        "golden_retracement", "candle_conviction_spread")}
    structure_evidence, structure_obstacles = _structure_evidence(rows)
    signal = {
        "status": "SIGNAL", "side": "LONG",
        "trigger_bar_timestamp": rows[-1]["timestamp"],
        "entry_reference": "107.5", "stop_loss": "105.0",
        "target_price": "112.5", "one_r": "2.5", "runway_r": "2.5",
        "score": "100", "module_scores": modules,
        "setup_window": {"impulse_bars": 3, "pullback_bars": 1},
    }
    result = validate_setup_decision(signal, rows, minimum_score=75,
        tick_size=".05", candles_15m=aggregate_15m(rows))
    assert result["valid"] is False
    assert result["failure_reason"] == "INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
