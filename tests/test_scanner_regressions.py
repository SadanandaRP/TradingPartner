"""Regression tests for scanner timestamp, accounting and diagnostics fixes."""
from datetime import datetime, timezone
import inspect

from routers import strategy
from services import strategy_engine


def test_candidate_preparation_consumes_shared_data_feed_snapshot(monkeypatch):
    observed_at = datetime(2026, 12, 9, 7, 2, tzinfo=timezone.utc)
    calls = {}

    monkeypatch.setattr(strategy, "_research_quote_context", lambda *args: (
        {"price": 100, "open": 99, "spread_pct": 0.04,
         "execution_quote_ready": True}, None
    ))

    def prepare(symbol, candles, checked_at):
        calls["symbol"] = symbol
        calls["observed_at"] = checked_at
        return {
            "status": "READY",
            "five_minute_validation": {"valid": True, "errors": []},
            "fifteen_minute_candles": [{"timestamp": 1}],
            "feed_generation": "generation-1",
            "feed_sync": {"synchronized": True, "feed_generation": "generation-1"},
            "current_5m_volume_verified": True,
            "current_session_cumulative_volume_valid": True,
            "current_session_cumulative_volume": 1000,
            "current_session_cumulative_volume_timestamp": 123,
            "current_session_cumulative_volume_observation_timestamp": 124,
            "current_5m_volume_diagnostics": [],
        }

    from services import scanner_data_preparation
    monkeypatch.setattr(scanner_data_preparation, "prepare_intraday_feed", prepare)

    result = strategy._prepare_intraday_candidate(
        "RELIANCE", [{"timestamp": 1}], {}, observed_at, observed_at
    )

    assert result["status"] == "READY"
    assert calls["symbol"] == strategy.WATCHLIST["RELIANCE"]
    assert calls["observed_at"] == observed_at
    assert result["feed_generation"] == "generation-1"
    assert result["m15"] == [{"timestamp": 1}]


def test_candidate_evaluation_exception_is_counted_as_validation_failure():
    counts = {"candidate_evaluation_failed": 0}
    failures = []
    skips = {}

    strategy._record_candidate_evaluation_error(
        "HDFCBANK", ValueError("bad candidate input"), counts, failures, skips
    )

    assert counts["candidate_evaluation_failed"] == 1
    assert failures == [{
        "symbol": "HDFCBANK",
        "stage": "CANDIDATE_EVALUATION",
        "details": [{"reason": "ValueError", "message": "bad candidate input"}],
    }]
    assert skips["HDFCBANK"].startswith("INTRADAY_OR_CANDIDATE_EVALUATION_FAILED:")


def test_per_symbol_failure_does_not_degrade_other_eligible_scan_outcomes():
    assert strategy._scan_validation_status(1, True) == "PASS"
    assert strategy._scan_validation_status(0, True) == "PASS"
    assert strategy._scan_validation_status(0, False) == "DEGRADED"


def test_breadth_coverage_blocker_updates_all_diagnostic_fields():
    regime = {
        "regime": "STRONG_BULLISH",
        "entries_allowed": True,
        "classification_reasons": ["EXISTING_MARKET_BLOCKER"],
        "block_reasons": ["EXISTING_MARKET_BLOCKER"],
    }
    result = strategy._apply_breadth_coverage_blocker(regime, 18, 50)
    assert result["observed_regime"] == "STRONG_BULLISH"
    assert result["regime"] == "ABNORMAL_MARKET"
    assert result["entries_allowed"] is False
    assert result["block_reasons"] == result["classification_reasons"]
    assert "INSUFFICIENT_LIVE_BREADTH_COVERAGE:18/50_REQUIRED_20" in result["block_reasons"]



def test_scan_captures_startup_history_preload_snapshot(monkeypatch):
    expected = {"status": "COMPLETE", "ready_equities": 50}
    monkeypatch.setattr(strategy, "_scanner_history_preload_snapshot", lambda: expected)

    # The scan result references this local value as its history_preload field.
    source = inspect.getsource(strategy.scan)
    assert "preload_state = _scanner_history_preload_snapshot()" in source
    assert '"history_preload":preload_state' in source
    assert strategy._scanner_history_preload_snapshot() == expected


def _diagnostic_candles(count, interval_seconds, start_epoch):
    rows = []
    for index in range(count):
        price = 100 + index * 0.1
        rows.append({
            "timestamp": start_epoch + index * interval_seconds,
            "open": str(price),
            "high": str(price + 0.3),
            "low": str(price - 0.2),
            "close": str(price + 0.1),
            "volume": "1000",
        })
    return rows


def _evaluate_with_diagnostic_snapshot(session_rows, adx_value="22"):
    start = int(datetime(2026, 12, 18, 3, 45, tzinfo=timezone.utc).timestamp())
    candles_5m = _diagnostic_candles(40, 300, start)
    candles_15m = _diagnostic_candles(30, 900, start)
    snapshot = {
        "status": "READY",
        "rolling_sync_status": "SYNCED",
        "latest_5m_timestamp": candles_5m[-1]["timestamp"],
        "latest_15m_timestamp": candles_15m[-1]["timestamp"],
        "feed_generation": 7,
        "ema20": "103",
        "atr14": "1.2",
        "vwap": "102.5",
        "relative_volume20": "1.1",
        "adx14": adx_value,
    }
    return strategy_engine.evaluate_setup(
        "TEST", candles_5m, candles_15m, tick_size="0.05",
        obstacles=[], adr_abs="5", day_range="2", day_open="100",
        minimum_score=75, session_candles=session_rows,
        time_of_day_rvol="1.1", indicator_snapshot=snapshot,
        feed_generation=7,
    )


def test_insufficient_same_session_bars_include_counts_and_timestamps():
    start = int(datetime(2026, 12, 18, 3, 45, tzinfo=timezone.utc).timestamp())
    session_rows = _diagnostic_candles(3, 300, start)

    result = _evaluate_with_diagnostic_snapshot(session_rows)

    assert result["reason"] == "INSUFFICIENT_SAME_SESSION_SETUP_BARS"
    details = result["setup_diagnostics"]
    assert details["failed_stage"] == "SAME_SESSION_SETUP"
    assert details["input_bars"]["same_session_5m_available"] == 3
    assert details["input_bars"]["same_session_5m_required"] == 5
    assert details["input_bars"]["first_same_session_timestamp"] == session_rows[0]["timestamp"]
    assert details["input_bars"]["latest_same_session_timestamp"] == session_rows[-1]["timestamp"]
    assert details["indicator_values"]["adx14_15m"] == "22"
    assert details["thresholds"]["minimum_setup_score"] == "75"


def test_adx_rejection_includes_measured_value_and_required_threshold():
    start = int(datetime(2026, 12, 18, 3, 45, tzinfo=timezone.utc).timestamp())
    session_rows = _diagnostic_candles(5, 300, start)

    result = _evaluate_with_diagnostic_snapshot(session_rows, adx_value="16.4")

    assert result["reason"] == "ADX_BELOW_18"
    details = result["setup_diagnostics"]
    assert details["failed_stage"] == "TREND_STRENGTH"
    assert details["indicator_values"]["adx14_15m"] == "16.4"
    assert details["thresholds"]["minimum_adx_15m"] == "18"


def test_single_unrecognized_post_close_bar_keeps_specific_rejection_reason():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from services.scanner import validate_trailing_20_sessions

    ist = ZoneInfo("Asia/Kolkata")
    days = [(datetime(2026, 1, 1, tzinfo=ist).date() + timedelta(days=i)).isoformat()
            for i in range(20)]
    stamps = {}
    counts = {}
    for day in days:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        stamps[day] = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
        counts[day] = 75
    last_day = days[-1]
    stamps[last_day].append(int(datetime.fromisoformat(last_day).replace(
        hour=15, minute=40, tzinfo=ist).timestamp()))
    counts[last_day] += 1
    result = validate_trailing_20_sessions(
        sessions=days, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=days,
    )
    assert result["timestamp_errors"]["ABC"][last_day] == (
        "BAR_OUTSIDE_REGULAR_SESSION_NOT_RECOGNIZED_AS_EXTENDED"
    )


def test_scanner_has_no_arbitrary_share_price_range_filter():
    source = inspect.getsource(strategy.scan)
    assert "150<=price<=3500" not in source
    assert "PRICE_OUTSIDE_CONFIGURED_UNIVERSE_RANGE" not in source
    assert '"price_range_min":150' not in source
    assert '"price_range_max":3500' not in source
    quote_source = inspect.getsource(strategy._research_quote_context)
    assert "math.isfinite(price)" in quote_source
    assert "price<=0" in quote_source



def test_daily_prefilter_does_not_reject_turnover_adr_or_missing_sector():
    import inspect
    source = inspect.getsource(strategy._daily_candidate_prefilter)
    assert "AVERAGE_DAILY_TURNOVER_BELOW_5_CRORE" not in source
    assert "AVERAGE_DAILY_RANGE_BELOW_VOLATILITY_FLOOR" not in source
    assert "SECTOR_CLASSIFICATION_MISSING" not in source
    assert 'SECTOR_MAP.get(symbol,"UNCLASSIFIED")' in source


def test_scanner_ranking_does_not_apply_a_sector_cap():
    source = inspect.getsource(strategy.scan)
    # Volume and RVOL are verified before the only final ranking pass.
    assert "rank_candidates(volume_verified_candidates,limit=len(requested))" in source
    assert "rank_candidates(candidates,limit=len(requested))" not in source
    assert "sector_cap=5" not in source



def test_gap_earlier_in_session_does_not_reject_contiguous_latest_setup_window():
    start = int(datetime(2026, 12, 18, 3, 45, tzinfo=timezone.utc).timestamp())
    session_rows = _diagnostic_candles(7, 300, start)
    offsets = [0, 300, 900, 1200, 1500, 1800, 2100]
    for row, offset in zip(session_rows, offsets):
        row["timestamp"] = start + offset

    result = _evaluate_with_diagnostic_snapshot(session_rows)

    assert result["reason"] != "GAP_IN_SESSION_SETUP_CANDLES"
    assert result["setup_diagnostics"]["windows_tested"] > 0
    assert any(
        item.get("rejection_reason") != "GAP_IN_SETUP_WINDOW"
        for item in result["setup_diagnostics"]["window_records"]
    )



def test_turnover_is_not_a_fixed_rupee_liquidity_score_gate():
    low = strategy._research_liquidity_score("1000000", "0.02")
    high = strategy._research_liquidity_score("500000000", "0.02")
    assert low == high


def test_rank_candidates_can_select_more_than_five_from_one_sector():
    from services.scanner import rank_candidates
    rows = [
        {"symbol": f"S{i}", "sector": "ONE_SECTOR", "liquidity_score": "90",
         "adr_score": "90", "tod_rvol": "1", "spread_pct": "0.02"}
        for i in range(8)
    ]
    selected = rank_candidates(rows, limit=8)
    assert len(selected) == 8


def test_observed_spread_above_old_point_zero_eight_limit_is_not_rejected():
    quote = {
        "quote_valid": True, "breadth_valid": True, "breadth_fresh": True,
        "spread_pct": 0.12, "ltp": 100, "open": 99,
    }
    result, reason = strategy._research_quote_context(quote, [{"timestamp": 1}])
    assert reason is None
    assert result["spread_pct"] == 0.12
    assert result["spread_basis"] == "OBSERVED"


def test_opening_gap_is_diagnostic_and_not_a_candidate_hard_gate():
    source = inspect.getsource(strategy.scan)
    assert "OPENING_GAP_EXCEEDS_CONFIGURED_LIMIT" not in source
    assert '"opening_gap_restriction_enabled":False' in source
    assert "opening_gap_pct_is_diagnostic_only" in source


def test_legacy_screen_does_not_reject_spread_or_opening_gap():
    from services.scanner import screen_equity
    row = {
        "live_margin_per_share": "100",
        "adr14_pct": "1",
        "max_spread_pct": "0.20",
    }
    passed, reasons = screen_equity(
        row, india_vix="15", slot_margin_cap="1000", opening_gap_pct="8"
    )
    assert passed is True
    assert reasons == []


def test_spread_scoring_degrades_smoothly_above_old_point_zero_eight_reference():
    low = strategy._research_liquidity_score("0", "0.08")
    medium = strategy._research_liquidity_score("0", "0.12")
    high = strategy._research_liquidity_score("0", "0.30")
    assert low > medium > high > 0


def test_trigger_spread_score_has_no_fixed_point_zero_eight_cutoff():
    from services.strategy_engine import candle_conviction_spread_score
    candle = {"open": "100", "high": "102", "low": "99", "close": "101.8"}
    at_reference = candle_conviction_spread_score("LONG", candle, "0.08")
    above_reference = candle_conviction_spread_score("LONG", candle, "0.12")
    assert at_reference > above_reference > 0



def test_research_quote_accepts_finite_spread_above_one_percent():
    quote = {
        "quote_valid": True, "breadth_valid": True, "breadth_fresh": True,
        "spread_pct": 1.25, "ltp": 100, "open": 99,
    }
    result, reason = strategy._research_quote_context(quote, [{"timestamp": 1}])
    assert reason is None
    assert result["spread_pct"] == 1.25


def test_research_liquidity_score_remains_smooth_above_one_percent():
    low = strategy._research_liquidity_score("0", "0.8")
    high = strategy._research_liquidity_score("0", "1.25")
    assert low > high > 0


def test_intraday_history_integrity_is_diagnostic_not_candidate_gate():
    source = inspect.getsource(strategy._validate_ranked_candidate_inputs)
    assert "and integrity[\"valid\"]" not in source
    scan_source = inspect.getsource(strategy.scan)
    diagnostic = scan_source.split('if not integrity["valid"]:', 1)[1].split(
        'if not today_validation', 1
    )[0]
    assert "TRAILING_20_SESSION_DIAGNOSTIC" in diagnostic
    assert "continue" not in diagnostic
    assert "results.append" not in diagnostic


def test_current_session_gaps_are_not_a_whole_candidate_gate():
    source = inspect.getsource(strategy._validate_ranked_candidate_inputs)
    assert "require_contiguous=False" in source


def test_relative_strength_missing_history_uses_neutral_score():
    source = inspect.getsource(strategy._daily_candidate_prefilter)
    assert 'relative_strength = (rs20+rs5)/2 if relative_strength_available else Decimal("50")' in source
    assert '"DUAL_RELATIVE_STRENGTH_HISTORY_UNAVAILABLE"' in source


def test_scanner_stage_diagnostic_distinguishes_failure_from_not_reached():
    not_reached = strategy._scanner_stage_diagnostic(
        reached=False, passed=False, reason="SHOULD_NOT_BE_REPORTED"
    )
    failed = strategy._scanner_stage_diagnostic(
        reached=True, passed=False, reason="COMPLETED_5M_FEED_STALE"
    )
    passed = strategy._scanner_stage_diagnostic(reached=True, passed=True)

    assert not_reached == {"status": "NOT_REACHED", "reason": "NOT_REACHED"}
    assert failed == {"status": "FAILED", "reason": "COMPLETED_5M_FEED_STALE"}
    assert passed == {"status": "PASSED", "reason": None}


def test_setup_stage_diagnostics_keep_actual_rejection_reasons():
    diagnostics = {
        "window_records": [
            {
                "rejection_stage": "IMPULSE",
                "rejection_reason": "IMPULSE_NOT_DIRECTIONAL",
                "attempts": [{
                    "rejection_stage": "PULLBACK_RETRACEMENT",
                    "rejection_reason": "PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT",
                }],
            },
            {
                "attempts": [{
                    "rejection_stage": "TRIGGER_CONFIRMATION",
                    "rejection_reason": "TRIGGER_CLOSE_NOT_ABOVE_PREVIOUS_HIGH,BODY_BELOW_50_PERCENT",
                }],
            },
            {
                "attempts": [{
                    "rejection_stage": "TRIGGER_CONFIRMATION",
                    "rejection_reason": "BODY_BELOW_50_PERCENT",
                }],
            },
        ]
    }

    assert strategy._setup_stage_failure_reasons(diagnostics, "IMPULSE") == [
        "IMPULSE_NOT_DIRECTIONAL"
    ]
    assert strategy._setup_stage_failure_reasons(diagnostics, "PULLBACK_RETRACEMENT") == [
        "PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
    ]
    assert strategy._setup_stage_failure_reasons(diagnostics, "TRIGGER_CONFIRMATION") == [
        "TRIGGER_CLOSE_NOT_ABOVE_PREVIOUS_HIGH,BODY_BELOW_50_PERCENT",
        "BODY_BELOW_50_PERCENT",
    ]


def test_scanner_records_intraday_history_failure_without_generic_candidate_error():
    source = inspect.getsource(strategy.scan)
    assert '"INTRADAY_HISTORY_UNAVAILABLE:"' in source
    assert '"stage":"INTRADAY_HISTORY"' in source
    assert "INTRADAY_OR_CANDIDATE_EVALUATION_FAILED" not in source.split(
        "if history_error is not None:", 1
    )[1].split("validation_counts[\"intraday_checked\"]", 1)[0]


def test_scanner_diagnostics_do_not_claim_disabled_price_or_gap_filters_failed():
    source = inspect.getsource(strategy.scan)
    assert '"price_status":"VALID" if observation.get("price_valid") is True' in source
    assert '"opening_gap_status":"DIAGNOSTIC_ONLY"' in source
    assert "NOT_SELECTED_BY_SECTOR_CAP_OR_PRELIMINARY_RANKING" not in source
