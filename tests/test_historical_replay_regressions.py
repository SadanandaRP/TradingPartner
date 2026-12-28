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
    def regime(index5, index15, vix, up, down, observations):
        calls.append((len(index5), observations))
        return {"regime": "SIDEWAYS", "entries_allowed": False}
    monkeypatch.setattr(context, "market_regime", regime)
    t0 = stamp(7, 9, 15)
    index = [bar(t0), bar(t0 + 300), bar(t0 + 900)]
    stocks = {str(i): list(index) for i in range(21)}
    daily = {str(i): [bar(stamp(4, 9, 15))] for i in range(21)}
    daily["0"] = [bar(stamp(3, 9, 15))]
    timeline, diagnostics = build_historical_regime_timeline(
        stocks, daily, index, index, holidays=set(), special_sessions={}
    )
    assert [calls[i][0] for i in range(len(calls))] == [1, 2, 1]
    assert timeline[t0]["breadth_observations"] == 20
    assert diagnostics["breadth_below_minimum_timestamps"] == 0


def test_empirical_tail_uses_fractional_boundary():
    result = validate_outcomes(range(50), minimum_trades=1,
                               bootstrap_samples=1, ruin_simulation_trades=1)
    assert Decimal(result["historical_var_97_5_r"]) == 1
    assert Decimal(result["historical_expected_shortfall_97_5_r"]) == Decimal("0.2")

def test_market_confirmation_cannot_revive_within_one_bucket(monkeypatch):
    from services import historical_market_context as context
    def regime(index5, index15, vix, up, down, observations):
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
        _allow_process_pool=False, market_context_timeline={}, evaluation_session_dates=set()
    )
    assert result["diagnostics"]["historical_continuity_resets"] == 1
    assert result["diagnostics"]["evaluation_bars_seen"] == 0
    assert not result["signals"]
