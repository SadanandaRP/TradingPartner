"""Regression tests for historical replay valuation and data continuity."""
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

from services.backtest import simulate_trades, _historical_max_drawdown_event
from services.historical_candle_continuity import is_next_historical_bar
from services.historical_market_context import build_historical_regime_timeline
from services.validation import validate_outcomes

IST = ZoneInfo("Asia/Kolkata")


def stamp(day, hour=9, minute=40):
    return int(datetime(2026, 12, day, hour, minute, tzinfo=IST).timestamp())


def bar(timestamp, opening=100, high=100.1, low=99.9, close=100):
    return {"timestamp": timestamp, "open": str(opening), "high": str(high),
            "low": str(low), "close": str(close), "volume": 1000000}


def signal(symbol, timestamp):
    return {"status": "SIGNAL", "symbol": symbol, "side": "LONG",
            "timestamp": timestamp, "entry": "100", "stop": "99.5",
            "tick_size": "0.05", "atr14": "0.2"}


def calendar(monkeypatch):
    from services import exchange_calendar
    monkeypatch.setattr(exchange_calendar, "load_nse_holidays", lambda: {
        "available": True, "holidays": set(), "special_sessions": {}
    })


def test_opening_gap_updates_risk_before_new_entries(monkeypatch):
    calendar(monkeypatch)
    t0, t1, t2 = stamp(7), stamp(7, minute=45), stamp(7, minute=50)
    result = simulate_trades({
        "AAA": [bar(t0), bar(t1), bar(t2, 80, 80.5, 79.5, 80)],
        "BBB": [bar(t0), bar(t1), bar(t2)],
    }, [signal("AAA", t0), signal("BBB", t1)],
       starting_equity="100000", risk_pct="0.5", slippage_per_share="0")
    assert result["closed_trades"] == 1
    assert any(r["symbol"] == "BBB" and r["reason"] == "PAPER_PEAK_DRAWDOWN_LIMIT_REACHED"
               for r in result["rejected_signals"])


def test_later_intrabar_low_does_not_affect_opening_decision(monkeypatch):
    calendar(monkeypatch)
    t0, t1, t2 = stamp(7), stamp(7, minute=45), stamp(7, minute=50)
    result = simulate_trades({
        "AAA": [bar(t0), bar(t1), bar(t2, 100, 100.1, 79.5, 80)],
        "BBB": [bar(t0), bar(t1), bar(t2)],
    }, [signal("AAA", t0), signal("BBB", t1)],
       starting_equity="100000", risk_pct="0.5", slippage_per_share="0")
    assert not any(r["symbol"] == "BBB" for r in result["rejected_signals"])


def test_missing_position_bar_cannot_resume_a_stop_path(monkeypatch):
    calendar(monkeypatch)
    t0, t1, t2, t3 = [stamp(7) + i * 300 for i in range(4)]
    result = simulate_trades({
        "AAA": [bar(t0), bar(t1), bar(t3)],
        "BBB": [bar(t0), bar(t1), bar(t2), bar(t3)],
    }, [signal("AAA", t0), signal("BBB", t1)],
       starting_equity="100000", risk_pct="0.5", slippage_per_share="0")
    assert result["closed_trades"] == 0
    assert result["unresolved_positions"][0]["reason"] == "MISSING_VERIFIED_POSITION_BAR"
    assert any(r["symbol"] == "BBB" and r["reason"] == "UNRESOLVED_POSITION_MARKET_DATA_GAP"
               for r in result["rejected_signals"])


def test_drawdown_peak_timestamp_stays_with_worst_event():
    event = _historical_max_drawdown_event([
        {"equity": "110", "bar_end_timestamp": 1},
        {"equity": "80", "bar_end_timestamp": 2},
        {"equity": "120", "bar_end_timestamp": 3},
        {"equity": "115", "bar_end_timestamp": 4},
    ], "100")
    assert event == (Decimal(30), Decimal(110), Decimal(80), 1, 2)


def test_continuity_requires_complete_session_boundaries():
    friday_close_bar = stamp(4, 15, 25)
    monday_open = stamp(7, 9, 15)
    assert is_next_historical_bar(friday_close_bar, monday_open, set(), {})
    assert not is_next_historical_bar(stamp(4, 15, 20), monday_open, set(), {})
    assert not is_next_historical_bar(monday_open, monday_open + 600, set(), {})
    assert is_next_historical_bar(stamp(4, 15, 25), stamp(8, 9, 15), {"2026-12-07"}, {})


def test_breadth_uses_only_immediately_previous_session_and_resets_index(monkeypatch):
    from services import historical_market_context as context
    calls = []
    def regime(index5, index15, vix, up, down, observations, **kwargs):
        calls.append((len(index5), observations))
        return {"regime": "SIDEWAYS", "entries_allowed": False}
    monkeypatch.setattr(context, "market_regime", regime)
    t0 = stamp(7, 9, 15)
    index = [bar(t0 + i * 300) for i in (0, 1, 2, 6, 7, 8)]
    stocks = {str(i): list(index) for i in range(21)}
    daily = {str(i): [bar(stamp(4, 9, 15))] for i in range(21)}
    daily["0"] = [bar(stamp(3, 9, 15))]
    timeline, diagnostics = build_historical_regime_timeline(
        stocks, daily, index, index, holidays=set(), special_sessions={}
    )
    assert [count for count, _ in calls] == [3, 3]
    assert not timeline[t0 + 8 * 300]["entries_allowed"]
    assert timeline[t0]["breadth_observations"] == 20
    assert diagnostics["breadth_below_minimum_timestamps"] == 0


def test_empirical_tail_uses_fractional_boundary():
    result = validate_outcomes(range(50), minimum_trades=1,
                               bootstrap_samples=1, ruin_simulation_trades=1)
    assert Decimal(result["historical_var_97_5_r"]) == 1
    assert Decimal(result["historical_expected_shortfall_97_5_r"]) == Decimal("0.2")

def test_market_confirmation_cannot_revive_within_one_bucket(monkeypatch):
    from services import historical_market_context as context
    def regime(index5, index15, vix, up, down, observations, **kwargs):
        if len(index5) == 4:
            return {"regime": "SIDEWAYS", "entries_allowed": False}
        return {"regime": "STRONG_BULLISH", "entries_allowed": True}
    monkeypatch.setattr(context, "market_regime", regime)
    t0 = stamp(7, 9, 15)
    index = [bar(t0 + i * 300) for i in range(9)]
    stocks = {str(i): index for i in range(20)}
    daily = {str(i): [bar(stamp(4, 9, 15))] for i in range(20)}
    timeline, _ = build_historical_regime_timeline(
        stocks, daily, index, index, holidays=set(), special_sessions={}
    )
    assert not timeline[t0 + 5 * 300]["entries_allowed"]
    assert not timeline[t0 + 7 * 300]["entries_allowed"]
    assert timeline[t0 + 8 * 300]["entries_allowed"]


def test_walk_forward_purges_overlapping_entry_groups(monkeypatch):
    from services import walk_forward
    monkeypatch.setattr(walk_forward, "validate_outcomes", lambda *a, **kw: {})
    base = stamp(7, 9, 15)
    rows = [{"timestamp": base + i * 300, "entry_timestamp": base + i * 300,
             "r_multiple": "1"} for i in range(180)]
    rows[48]["entry_timestamp"] = base
    rows[144]["entry_timestamp"] = base
    result = walk_forward.chronological_validation(rows, embargo_trades=0)
    assert result["status"] == "CHRONOLOGICAL_RESEARCH_ONLY"
    assert result["folds"][1]["overlap_purged_trades"] == 1
    assert result["holdout_overlap_purged_trades"] == 1
    assert result["locked_holdout_trades"] == 35


def test_signal_prefix_resets_after_gap_and_empty_window_is_empty(monkeypatch):
    from services.historical_validation import generate_point_in_time_signals
    from datetime import timedelta
    t0 = stamp(7, 9, 15)
    rows = [bar(t0 + i * 300) for i in range(43)]
    rows += [bar(t0 + i * 300) for i in range(44, 49)]
    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    daily = [bar(int((day - timedelta(days=i)).timestamp())) for i in range(1, 31)]
    daily.reverse()
    result = generate_point_in_time_signals(
        {"AAA": rows}, {"AAA": daily}, {"AAA": "0.05"}, daily,
        market_context_timeline={}, evaluation_session_dates=set()
    )
    assert result["diagnostics"]["historical_continuity_resets"] == 1
    assert result["diagnostics"]["evaluation_bars_seen"] == 0
    assert not result["signals"]


def test_breadth_excludes_invalid_duplicate_and_stale_daily_rows(monkeypatch):
    from services import historical_market_context as context
    monkeypatch.setattr(context, "market_regime", lambda *a, **kw: {
        "regime": "STRONG_BULLISH", "entries_allowed": True
    })
    t0 = stamp(7, 9, 15)
    index = [bar(t0 + i * 300) for i in range(3)]
    stocks = {str(i): index for i in range(23)}
    daily = {str(i): [bar(stamp(4, 9, 15))] for i in range(23)}
    daily["0"][0]["high"] = "1"
    daily["1"].append(bar(stamp(4, 10, 15)))
    daily["2"] = [bar(stamp(3, 9, 15))]
    timeline, diag = build_historical_regime_timeline(
        stocks, daily, index, index, holidays=set(), special_sessions={}
    )
    assert timeline[t0 + 600]["breadth_observations"] == 20
    assert diag["daily_breadth_input_rejections"]["invalid_rows"] == 1
    assert diag["daily_breadth_input_rejections"]["duplicate_sessions"] == 1


def test_incremental_indicators_and_regime_match_batch():
    from services.historical_indicator_state import HistoricalIndicatorState
    from services.strategy_engine import ema, atr, vwap, relative_volume, adx, aggregate_15m
    from services.market_context import market_regime
    state5, state15 = HistoricalIndicatorState(), HistoricalIndicatorState()
    rows5, rows15 = [], []
    for day in range(7, 12):
        start = stamp(day, 9, 15)
        for i in range(75):
            n = len(rows5)
            close = Decimal("100") + Decimal(n % 41) / 20 + Decimal(n) / 100
            row = bar(start + i * 300, close, close + Decimal(".2"),
                      close - Decimal(".1"), close)
            row["volume"] = str(1000 + n % 17)
            rows5.append(row)
            state5.push_5m(row)
            completed = aggregate_15m(rows5[-3:]) if len(rows5) >= 3 else []
            if completed:
                rows15.extend(completed)
                state15.push_5m(completed[0])
                state15.push_15m(completed[0])
            if n not in (0, 13, 19, 20, 26, 39, 74, 99, 149, 224, 299, 374):
                continue
            snap = state5.snapshot()
            assert snap["ema20"] == ema([Decimal(r["close"]) for r in rows5], 20)[-1]
            assert snap["atr14"] == atr(rows5, 14)[-1]
            assert snap["vwap"] == vwap(rows5)[-1]
            assert snap["relative_volume20"] == relative_volume(rows5, 20)[-1]
            assert state15.adx.value == (adx(rows15, 14)[-1] if rows15 else None)
            batch = market_regime(rows5, rows15, "15", 12, 8, 20)
            incremental = market_regime(
                rows5[-100:], rows15[-55:], "15", 12, 8, 20,
                historical_indicator_evidence=state5.market_evidence(state15),
            )
            assert incremental == batch


def test_holdout_embargo_keeps_timestamp_groups_intact(monkeypatch):
    from services import walk_forward
    monkeypatch.setattr(walk_forward, "validate_outcomes", lambda *a, **kw: {})
    base = stamp(7, 9, 15)
    rows = [{"timestamp": base + i * 300, "entry_timestamp": base + i * 300,
             "r_multiple": "1"} for i in range(180)]
    result = walk_forward.chronological_validation(rows, embargo_trades=3)
    assert result["status"] == "CHRONOLOGICAL_RESEARCH_ONLY"
    assert result["holdout_embargo_trades_applied"] == 3
    assert result["locked_holdout_trades"] == 36
    assert result["development_trades"] + result["locked_holdout_trades"] + 3 == 180


def test_incremental_setup_matches_batch_evaluation():
    from services.historical_indicator_state import HistoricalIndicatorState
    from services.historical_strategy_engine import evaluate_setup
    from services.strategy_engine import aggregate_15m
    state = HistoricalIndicatorState()
    rows, fifteen, session = [], [], []
    for day in range(7, 10):
        session = []
        for i in range(75):
            n = len(rows)
            close = Decimal("100") + Decimal(n % 19) / 25 + Decimal(n) / 100
            row = bar(stamp(day, 9, 15) + i * 300, close, close + Decimal(".2"),
                      close - Decimal(".15"), close + Decimal(".05"))
            row["volume"] = str(1000 + n % 11)
            rows.append(row)
            session.append(row)
            state.push_5m(row)
            completed = aggregate_15m(rows[-3:]) if len(rows) >= 3 else []
            if completed:
                fifteen.extend(completed)
                state.push_15m(completed[0])
            if n in (89, 110, 149, 180, 224):
                kwargs = dict(tick_size=".05", relative_strength=55, liquidity=60,
                              session_candles=session, time_of_day_rvol="1.4")
                assert evaluate_setup("AAA", rows, fifteen, **kwargs) == evaluate_setup(
                    "AAA", rows, fifteen, historical_indicators=state.snapshot(), **kwargs
                )


def test_holdout_purges_entries_during_embargo(monkeypatch):
    from services import walk_forward
    monkeypatch.setattr(walk_forward, "validate_outcomes", lambda *a, **kw: {})
    base = stamp(7, 9, 15)
    rows = [{"timestamp": base + i * 300, "entry_timestamp": base + i * 300,
             "r_multiple": "1"} for i in range(180)]
    rows[144]["entry_timestamp"] = base + 142 * 300
    result = walk_forward.chronological_validation(rows, embargo_trades=3)
    assert result["status"] == "CHRONOLOGICAL_RESEARCH_ONLY"
    assert result["holdout_embargo_trades_applied"] == 3
    assert result["holdout_overlap_purged_trades"] == 1
    assert result["locked_holdout_trades"] == 35


def test_invalid_intraday_candles_cannot_influence_breadth_or_market_state(monkeypatch):
    from services import historical_market_context as context

    t0 = stamp(7, 9, 15)
    index = [bar(t0 + i * 300) for i in range(6)]
    stocks = {str(i): [dict(row) for row in index] for i in range(20)}
    daily = {str(i): [bar(stamp(4, 9, 15))] for i in range(20)}
    stocks["0"][1]["high"] = "1"
    stocks["1"][2]["timestamp"] = "bad"
    vix = [dict(row) for row in index]
    vix[1]["high"] = "1"
    index[4]["high"] = "1"
    observed = []

    def regime(index5, index15, vix_value, up, down, count, **kwargs):
        observed.append((vix_value, count))
        return {"regime": "STRONG_BULLISH", "entries_allowed": vix_value is not None}

    monkeypatch.setattr(context, "market_regime", regime)
    timeline, diag = build_historical_regime_timeline(
        stocks, daily, index, vix, holidays=set(), special_sessions={}
    )
    assert timeline[t0]["breadth_observations"] == 20
    assert timeline[t0 + 300]["breadth_observations"] == 19
    assert not timeline[t0 + 300]["vix_observed"]
    assert timeline[t0 + 600]["breadth_observations"] == 19
    assert t0 + 1200 not in timeline
    assert not timeline[t0 + 1500]["entries_allowed"]
    assert diag["intraday_input_rejections"]["index"] == 1
    assert diag["intraday_input_rejections"]["vix"] == 1
    assert diag["intraday_input_rejections"]["symbols"] == {"0": 1, "1": 1}


def test_simulation_and_sensitivity_use_the_supplied_session_calendar(monkeypatch):
    from services import backtest, exchange_calendar, historical_validation

    def unexpected_calendar_load():
        raise AssertionError("explicit session calendar must be used")

    monkeypatch.setattr(exchange_calendar, "load_nse_holidays", unexpected_calendar_load)
    t0 = stamp(7, 9, 45)
    rows = {"AAA": [bar(t0), bar(t0 + 300)]}
    result = backtest.simulate_trades(
        rows, [], starting_equity="50000", holidays=set(), special_sessions={}
    )
    assert result["signal_diagnostics"]["entered"] == 0

    holiday = {"2026-12-07"}
    try:
        backtest.simulate_trades(
            rows, [], starting_equity="50000", holidays=holiday, special_sessions={}
        )
    except ValueError as exc:
        assert "Out-of-session" in str(exc)
    else:
        raise AssertionError("the supplied holiday must be respected")

    seen = []
    def capture(*args, **kwargs):
        seen.append((kwargs["holidays"], kwargs["special_sessions"]))
        return {}

    monkeypatch.setattr(backtest, "simulate_trades", capture)
    monkeypatch.setattr(historical_validation, "generate_point_in_time_signals", lambda *a, **kw: {
        "signals": [], "diagnostics": {"bars_evaluated": 0, "symbols_valid": 0}
    })
    historical_validation.parameter_sensitivity(
        rows, {}, {}, [], index_5m=[bar(stamp(7, 9, 15))],
        vix_5m=[bar(stamp(7, 9, 15))], holidays=holiday, special_sessions={}
    )
    assert seen == [(holiday, {})] * 4


def test_real_market_timeline_is_prefix_invariant_and_rejects_bad_future_bars():
    from datetime import date

    index, vix = [], []
    daily = {str(i): [] for i in range(20)}
    stocks = {str(i): [] for i in range(20)}
    for day, previous_day in ((3, 2), (4, 3), (7, 4)):
        for symbol in stocks:
            daily[symbol].append(bar(stamp(previous_day, 9, 15)))
        for i in range(75):
            timestamp = stamp(day, 9, 15) + i * 300
            price = Decimal("2000") + Decimal(len(index)) * Decimal(".02")
            index.append(bar(timestamp, price, price + Decimal(".10"),
                             price - Decimal(".10"), price + Decimal(".02")))
            vix.append(bar(timestamp, 15, 15.1, 14.9, 15))
            for symbol in stocks:
                stocks[symbol].append(bar(timestamp, 101, 101.1, 100.9, 101))

    cutoff = 150 + 12
    before, _ = build_historical_regime_timeline(
        {s: rows[:cutoff] for s, rows in stocks.items()}, daily,
        index[:cutoff], vix[:cutoff], holidays=set(), special_sessions={}
    )
    index[-1]["high"] = "1"
    after, _ = build_historical_regime_timeline(
        stocks, daily, index, vix, holidays=set(), special_sessions={}
    )
    assert any(row["entries_allowed"] for row in before.values())
    assert before == {ts: row for ts, row in after.items() if ts <= index[cutoff - 1]["timestamp"]}


def test_incremental_indicators_match_batch_on_varied_volume_and_ranges():
    import random
    from services.historical_indicator_state import HistoricalIndicatorState
    from services.strategy_engine import ema, atr, vwap, relative_volume, adx, aggregate_15m

    for seed in range(3):
        rng = random.Random(seed)
        state5, state15 = HistoricalIndicatorState(), HistoricalIndicatorState()
        rows, fifteen = [], []
        price = Decimal("100")
        for day in (7, 8, 9):
            for i in range(75):
                opening = price
                price += Decimal(rng.randint(-8, 8)) / 100
                high = max(opening, price) + Decimal(rng.randint(0, 5)) / 100
                low = min(opening, price) - Decimal(rng.randint(0, 5)) / 100
                row = bar(stamp(day, 9, 15) + i * 300, opening, high, low, price)
                row["volume"] = rng.choice((0, 10, 100, 1000))
                rows.append(row)
                state5.push_5m(row)
                for completed in aggregate_15m(rows[-3:]):
                    fifteen.append(completed)
                    state15.push_5m(completed)
                    state15.push_15m(completed)
                if len(rows) % 17 == 0:
                    snap = state5.snapshot()
                    assert snap["ema20"] == ema([Decimal(r["close"]) for r in rows], 20)[-1]
                    assert snap["atr14"] == atr(rows, 14)[-1]
                    assert snap["vwap"] == vwap(rows)[-1]
                    assert snap["relative_volume20"] == relative_volume(rows, 20)[-1]
                    assert state15.adx.value == (adx(fifteen, 14)[-1] if fifteen else None)

def test_historical_trigger_requires_vwap_side_and_three_bar_slope():
    from services.historical_strategy_engine import trigger_diagnostic

    previous = {"high": "100", "low": "99"}
    long_bar = {"open": "100", "high": "102", "low": "99.8", "close": "101.8"}
    passed = trigger_diagnostic(
        "LONG", long_bar, previous, Decimal("1"),
        Decimal("101"), Decimal("100.5")
    )
    assert passed["checks"]["vwap_side"] is True
    assert passed["checks"]["vwap_slope"] is True
    assert passed["passed"] is True

    side_failure = trigger_diagnostic(
        "LONG", long_bar, previous, Decimal("1"),
        Decimal("102"), Decimal("100.5")
    )
    assert side_failure["checks"]["vwap_side"] is False

    slope_failure = trigger_diagnostic(
        "LONG", long_bar, previous, Decimal("1"),
        Decimal("101"), Decimal("101")
    )
    assert slope_failure["checks"]["vwap_slope"] is False

    short_bar = {"open": "100", "high": "100.2", "low": "98", "close": "98.2"}
    short_pass = trigger_diagnostic(
        "SHORT", short_bar, {"high": "101", "low": "99"},
        Decimal("1"), Decimal("99"), Decimal("99.5")
    )
    assert short_pass["checks"]["vwap_side"] is True
    assert short_pass["checks"]["vwap_slope"] is True


def test_independent_session_vwap_series_uses_cumulative_typical_price():
    from services.historical_scan_validation import _independent_session_vwap_series

    t0 = stamp(7, 9, 15)
    rows = [
        bar(t0, 99, 102, 98, 101),
        bar(t0 + 300, 100, 103, 99, 102),
        bar(t0 + 600, 101, 104, 100, 103),
        bar(t0 + 900, 102, 105, 101, 104),
    ]
    values = _independent_session_vwap_series(rows)
    expected = sum(
        ((Decimal(row["high"]) + Decimal(row["low"]) + Decimal(row["close"])) / 3)
        * Decimal(row["volume"]) for row in rows
    ) / sum(Decimal(row["volume"]) for row in rows)
    assert values[-1] == expected
    assert values[-1] > values[0]



def test_entry_atr_protection_applies_on_entry_bar_for_long(monkeypatch):
    calendar(monkeypatch)
    t0 = stamp(7, 9, 40)
    t1 = t0 + 300
    entry_signal = {
        **signal("AAA", t0),
        "stop": "99.5",
        "atr14": "0.30",
        "adx14": "15",
    }
    result = simulate_trades(
        {"AAA": [bar(t0), bar(t1, 100, 100.1, 99.50, 99.8)]},
        [entry_signal],
        starting_equity="100000",
        risk_pct="0.5",
        slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    assert result["atr_trailing_stop_exits"] == 1


def test_entry_atr_protection_applies_on_entry_bar_for_short(monkeypatch):
    calendar(monkeypatch)
    t0 = stamp(7, 9, 40)
    t1 = t0 + 300
    entry_signal = {
        **signal("AAA", t0),
        "side": "SHORT",
        "stop": "100.5",
        "atr14": "0.30",
        "adx14": "15",
    }
    result = simulate_trades(
        {"AAA": [bar(t0), bar(t1, 100, 100.50, 99.9, 100.2)]},
        [entry_signal],
        starting_equity="100000",
        risk_pct="0.5",
        slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    assert result["atr_trailing_stop_exits"] == 1

def test_historical_policy_snapshot_matches_entry_and_wide_trailing_phases():
    from services.historical_replay_policy import historical_policy_snapshot

    snapshot = historical_policy_snapshot()
    assert snapshot["trailing_stop_activation_policy"] == (
        "ENTRY_ATR_PROTECTION_AND_BASE_ATR_TRAIL_FROM_FIRST_COMPLETED_5M_BAR;"
        "COST_AWARE_BREAKEVEN_AT_NET_CLOSE_0.85R;"
        "WIDER_ATR_AFTER_BREAKEVEN_AND_NET_PEAK_1R;"
        "TIGHTEN_ONLY_EFFECTIVE_FROM_NEXT_5M_BAR"
    )
    assert snapshot["breakeven_trigger_close_net_r"] == "0.85"
    assert snapshot["atr_trail_activation"] == "ENTRY_PROTECTION_AND_EACH_COMPLETED_5M_BAR"
    assert snapshot["atr_trail_activation_net_peak_r"] == "1.00"
    assert snapshot["post_breakeven_wide_activation_net_peak_r"] == "1.00"
    assert snapshot["post_1r_atr_multiplier_increment"] == "0.50"
    assert snapshot["legacy_atr_trail_activation_net_peak_r"] == "1.50"
    assert snapshot["atr_trail_multiplier_lifecycle"] == (
        "BASE_FIXED_AT_ENTRY;WIDE_INCREMENT_AFTER_BREAKEVEN_AND_1R"
    )
    assert snapshot["atr_trail_stop_ratchet"] == "TIGHTEN_ONLY_NEVER_LOOSEN"


def test_entry_adx_atr_trail_multiplier_boundaries_and_wide_values():
    from services.backtest import _historical_atr_trail_multiplier
    from services.historical_replay_policy import (
        HISTORICAL_ATR_TRAIL_WEAK_MULTIPLIER,
        HISTORICAL_ATR_TRAIL_NORMAL_MULTIPLIER,
        HISTORICAL_ATR_TRAIL_STRONG_MULTIPLIER,
        HISTORICAL_ATR_TRAIL_WIDE_MULTIPLIER_INCREMENT,
    )

    weak, weak_basis = _historical_atr_trail_multiplier("19.99")
    normal_at_boundary, normal_basis = _historical_atr_trail_multiplier("20")
    normal, _ = _historical_atr_trail_multiplier("24.99")
    strong, strong_basis = _historical_atr_trail_multiplier("25")
    unavailable, unavailable_basis = _historical_atr_trail_multiplier(None)

    assert weak == HISTORICAL_ATR_TRAIL_WEAK_MULTIPLIER
    assert weak_basis == "WEAK_ADX_AT_ENTRY"
    assert normal_at_boundary == HISTORICAL_ATR_TRAIL_NORMAL_MULTIPLIER
    assert normal == HISTORICAL_ATR_TRAIL_NORMAL_MULTIPLIER
    assert normal_basis == "NORMAL_ADX_AT_ENTRY"
    assert strong == HISTORICAL_ATR_TRAIL_STRONG_MULTIPLIER
    assert strong_basis == "STRONG_ADX_AT_ENTRY"
    assert unavailable == HISTORICAL_ATR_TRAIL_NORMAL_MULTIPLIER
    assert unavailable_basis == "ADX_UNAVAILABLE_DEFAULT_NORMAL"

    assert weak + HISTORICAL_ATR_TRAIL_WIDE_MULTIPLIER_INCREMENT == Decimal("2.00")
    assert normal + HISTORICAL_ATR_TRAIL_WIDE_MULTIPLIER_INCREMENT == Decimal("2.50")
    assert strong + HISTORICAL_ATR_TRAIL_WIDE_MULTIPLIER_INCREMENT == Decimal("3.00")

def test_intrabar_one_r_peak_without_breakeven_does_not_activate_wide_atr_phase(monkeypatch):
    from services import backtest

    calendar(monkeypatch)
    t0 = stamp(7, 9, 40)
    t1, t2 = t0 + 300, t0 + 600
    monkeypatch.setattr(
        backtest,
        "_historical_atr_series_with_context",
        lambda *args, **kwargs: {
            "AAA": {t1: Decimal("0.10"), t2: Decimal("0.10")}
        },
    )
    entry_signal = {
        **signal("AAA", t0),
        "atr14": "0.30",
        "adx14": "15",
    }

    result = simulate_trades(
        {"AAA": [
            bar(t0),
            bar(t1, 100, 100.60, 99.90, 100.20),
            bar(t2, 100.60, 100.65, 100.42, 100.50),
        ]},
        [entry_signal],
        starting_equity="100000",
        risk_pct="0.5",
        slippage_per_share="0",
    )

    # The intrabar peak exceeds +1R, but the completed close is below +0.85R.
    # The base 1.50x ATR stop is therefore effective on t2; the 2.00x wide
    # stop must not be selected until cost-aware breakeven has been secured.
    assert result["closed_trades"] == 1
    assert result["atr_trailing_stop_exits"] == 1


def test_wide_atr_phase_requires_breakeven_and_one_r_peak(monkeypatch):
    from services import backtest

    calendar(monkeypatch)
    t0 = stamp(7, 9, 40)
    t1, t2 = t0 + 300, t0 + 600
    monkeypatch.setattr(
        backtest,
        "_historical_atr_series_with_context",
        lambda *args, **kwargs: {
            "AAA": {t1: Decimal("0.10"), t2: Decimal("0.10")}
        },
    )
    entry_signal = {
        **signal("AAA", t0),
        "atr14": "0.30",
        "adx14": "15",
    }

    result = simulate_trades(
        {"AAA": [
            bar(t0),
            bar(t1, 100, 100.60, 99.90, 100.60),
            bar(t2, 100.60, 100.65, 100.42, 100.50),
        ]},
        [entry_signal],
        starting_equity="100000",
        risk_pct="0.5",
        slippage_per_share="0",
    )

    # The +0.85R completed close secures BE and the +1R lifetime peak
    # selects the wider 2.00x ATR candidate. The t2 low is below the
    # base-trail stop but remains above the wider stop, so the trade stays open.
    assert result["closed_trades"] == 0
    assert result["open_at_end"] == 1
