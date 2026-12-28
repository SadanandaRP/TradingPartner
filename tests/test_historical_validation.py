from datetime import datetime, timedelta
from decimal import Decimal
import os
from zoneinfo import ZoneInfo

from services.historical_validation import (
    generate_point_in_time_signals, regime_breakdown, parameter_sensitivity,
)

IST = ZoneInfo("Asia/Kolkata")


def _daily(symbol_shift=0):
    day = datetime(2026, 9, 1, 9, 15, tzinfo=IST)
    rows = []
    i = 0
    while i < 70:
        if day.weekday() < 5:
            close = 220 + symbol_shift + i * .01
            rows.append({
                "timestamp": int(day.timestamp()),
                "open": str(close - .2), "high": str(close + 2),
                "low": str(close - 2), "close": str(close), "volume": "1000000",
            })
            i += 1
        day += timedelta(days=1)
    return rows


def _intraday():
    rows = []
    day = datetime(2026, 11, 9, 9, 15, tzinfo=IST)
    sessions = 0
    while sessions < 21:
        if day.weekday() < 5:
            for i in range(75):
                close = 220 + (i % 8) * .05
                rows.append({
                    "timestamp": int((day + timedelta(minutes=5 * i)).timestamp()),
                    "open": str(close - .03), "high": str(close + .25),
                    "low": str(close - .25), "close": str(close), "volume": "1000",
                })
            sessions += 1
        day += timedelta(days=1)
    return rows


def _replay(candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, **kwargs):
    # These tests isolate symbol replay from market-regime reconstruction.
    # Supply a known eligible context at each completed candle.
    kwargs.setdefault("market_context_timeline", {
        row["timestamp"]: {"regime": "STRONG_BULLISH", "entries_allowed": True}
        for rows in candles_by_symbol.values() for row in rows
    })
    kwargs.setdefault("evaluation_session_dates", {"2026-12-07"})
    kwargs.setdefault("holidays", set())
    kwargs.setdefault("special_sessions", {})
    kwargs.setdefault("calendar_years", [2026])
    return generate_point_in_time_signals(
        candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, **kwargs
    )


def test_point_in_time_replay_only_returns_timestamped_research_signals():
    daily = _daily()
    index_daily = _daily(-5)
    result = _replay(
        {"TCS": _intraday()}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    assert result["method"] == "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
    assert result["diagnostics"]["bars_evaluated"] > 0
    assert all(row["timestamp"] <= _intraday()[-1]["timestamp"] for row in result["signals"])


def test_regime_breakdown_uses_trade_regime_attribution():
    result = regime_breakdown([
        {"regime_proxy": "BULLISH_DAILY_PROXY", "net_pnl": "100"},
        {"regime_proxy": "BULLISH_DAILY_PROXY", "net_pnl": "-50"},
        {"regime_proxy": "SIDEWAYS_DAILY_PROXY", "net_pnl": "25"},
    ])
    assert result["BULLISH_DAILY_PROXY"]["trades"] == 2
    assert result["BULLISH_DAILY_PROXY"]["net_pnl"] == "50"
    assert result["SIDEWAYS_DAILY_PROXY"]["trades"] == 1


def test_parameter_sensitivity_keeps_production_baseline_explicit():
    result = parameter_sensitivity(
        {"TCS": _intraday()}, {"TCS": _daily()}, {"TCS": ".05"}, _daily(-5),
        index_5m=_intraday(), vix_5m=_intraday(), holidays=set(), special_sessions={},
        calendar_years=[2026],
    )
    assert result["baseline_threshold"] == "75"
    assert set(result["thresholds"]) == {"70", "75", "80", "82"}


def test_future_candle_does_not_change_prior_historical_decisions():
    candles = _intraday()
    daily = _daily()
    index_daily = _daily(-5)
    before = _replay(
        {"TCS": candles}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    future = {
        "timestamp": int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp()),
        "open": "220", "high": "221", "low": "219", "close": "220.5",
        "volume": "1000",
    }
    after = _replay(
        {"TCS": candles + [future]}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    assert before["signals"] == [
        row for row in after["signals"] if row["timestamp"] <= candles[-1]["timestamp"]
    ]


def test_point_in_time_replay_reports_incremental_progress():
    daily = _daily()
    events = []
    result = _replay(
        {"TCS": _intraday()}, {"TCS": daily}, {"TCS": ".05"}, _daily(-5),
        progress_callback=events.append,
    )
    assert result["diagnostics"]["bars_evaluated"] > 0
    assert events
    assert any("evaluated bars" in str(event.get("detail", "")) for event in events)
    assert events[-1]["symbols_completed"] == 1


def test_parameter_sensitivity_reports_threshold_progress():
    events = []
    result = parameter_sensitivity(
        {"TCS": _intraday()}, {"TCS": _daily()}, {"TCS": ".05"}, _daily(-5),
        progress_callback=events.append, index_5m=_intraday(), vix_5m=_intraday(),
        holidays=set(), special_sessions={}, calendar_years=[2026],
    )
    assert set(result["thresholds"]) == {"70", "75", "80", "82"}
    assert {event["threshold"] for event in events} == {70, 75, 80, 82}



def test_historical_replay_filters_weekend_candles_with_diagnostics():
    from services.historical_validation import filter_nse_session_candles

    sunday = int(datetime(2026, 11, 8, 14, 20, tzinfo=IST).timestamp())
    monday = int(datetime(2026, 11, 9, 9, 15, tzinfo=IST).timestamp())
    rows = [
        {"timestamp": sunday, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "10"},
        {"timestamp": monday, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "10"},
    ]

    filtered, diagnostics = filter_nse_session_candles({"RELIANCE": rows}, set())

    assert [row["timestamp"] for row in filtered["RELIANCE"]] == [monday]
    assert diagnostics["input_candles"] == 2
    assert diagnostics["accepted_candles"] == 1
    assert diagnostics["excluded_non_session_candles"] == 1
    assert diagnostics["excluded_samples"][0]["reason"] == "NON_NSE_TRADING_DAY_OR_UNVERIFIED_SPECIAL_SESSION"


def test_historical_replay_reports_misaligned_candles():
    from services.historical_validation import filter_nse_session_candles

    bad = int(datetime(2026, 11, 9, 9, 15, tzinfo=IST).timestamp()) + 60
    rows = [{"timestamp": bad, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "10"}]
    filtered, diagnostics = filter_nse_session_candles({"RELIANCE": rows}, set(), {})
    assert filtered["RELIANCE"] == []
    assert diagnostics["misaligned_by_symbol"] == {"RELIANCE": 1}
    assert diagnostics["excluded_samples"][0]["reason"] == "MISALIGNED_5M_TIMESTAMP"


def test_parameter_sensitivity_generates_one_candidate_set_and_simulates_each_floor(monkeypatch):
    from services import historical_validation as hv
    from services import backtest as bt

    source_signals = [
        {"status": "SIGNAL", "symbol": "A", "score": "70"},
        {"status": "SIGNAL", "symbol": "B", "score": "74.99"},
        {"status": "SIGNAL", "symbol": "C", "score": "75"},
        {"status": "SIGNAL", "symbol": "D", "score": "85"},
    ]
    seen = []
    seen_kwargs = []
    replay_floors = []

    def fake_replay(*args, **kwargs):
        replay_floors.append(kwargs["minimum_score"])
        return {
            "signals": source_signals,
            "diagnostics": {"bars_evaluated": 1200, "symbols_valid": 2},
        }

    def fake_simulate(candles, signals, **kwargs):
        seen.append([row["symbol"] for row in signals])
        seen_kwargs.append(kwargs)
        return {"closed_trades": 0, "ending_equity": os.environ["PAPER_STARTING_CAPITAL"],
                "win_rate_pct": "0", "profit_factor": "0",
                "max_drawdown_pct": "0"}

    monkeypatch.setattr(hv, "generate_point_in_time_signals", fake_replay)
    monkeypatch.setattr(bt, "simulate_trades", fake_simulate)

    result = hv.parameter_sensitivity(
        {}, {}, {}, [], index_5m=[{"timestamp": 1}], vix_5m=[{"timestamp": 1}]
    )

    assert replay_floors == [70]
    assert seen == [["A", "B", "C", "D"], ["C", "D"], ["D"], ["D"]]
    from services.historical_replay_policy import historical_simulation_kwargs
    expected_kwargs = {
        **historical_simulation_kwargs(),
        "fixed_cost": "0",
        "entry_windows": None,
        "atr_candles_by_symbol": None,
    }
    assert seen_kwargs == [expected_kwargs] * 4
    assert result["replay_passes"] == 1
    assert result["signal_generation_passes"] == 1
    assert result["portfolio_simulation_passes"] == 4
    assert result["candidate_generation_score_floor"] == 70
    assert result["candidate_signals_generated"] == len(source_signals)



def test_historical_replay_uses_its_independent_risk_configuration():
    from services.historical_replay_policy import (
        get_historical_starting_capital, historical_simulation_kwargs,
        HISTORICAL_RISK_PER_TRADE_PCT, HISTORICAL_DAILY_LOSS_LIMIT_PCT,
        HISTORICAL_MAX_OPEN_POSITIONS, HISTORICAL_MAX_DAILY_LOSSES,
        HISTORICAL_GLOBAL_ACTIVE_STOP_RISK_PCT,
        HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT,
        HISTORICAL_MIS_MAX_LEVERAGE, HISTORICAL_CASH_UTILIZATION_CAP,
        HISTORICAL_MAX_PARTICIPATION_PCT,
    )
    from services.backtest import simulate_trades
    import inspect

    kwargs = historical_simulation_kwargs()
    assert get_historical_starting_capital() == Decimal(os.environ["PAPER_STARTING_CAPITAL"])
    assert kwargs["starting_equity"] == str(get_historical_starting_capital())
    assert kwargs["risk_pct"] == str(HISTORICAL_RISK_PER_TRADE_PCT)
    assert kwargs["daily_loss_limit_pct"] == str(HISTORICAL_DAILY_LOSS_LIMIT_PCT)
    assert kwargs["max_slots"] == HISTORICAL_MAX_OPEN_POSITIONS == 2
    assert kwargs["max_daily_losses"] == HISTORICAL_MAX_DAILY_LOSSES == 3
    assert str(HISTORICAL_GLOBAL_ACTIVE_STOP_RISK_PCT) == "4.00"
    assert str(HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT) == "1.50"
    assert kwargs["leverage_factor"] == str(HISTORICAL_MIS_MAX_LEVERAGE)
    assert kwargs["cash_utilization_cap"] == str(HISTORICAL_CASH_UTILIZATION_CAP)
    assert kwargs["max_participation_pct"] == str(HISTORICAL_MAX_PARTICIPATION_PCT)
    signature = inspect.signature(simulate_trades)
    assert signature.parameters["starting_equity"].default is None
    assert signature.parameters["max_slots"].default is None
    assert signature.parameters["max_daily_losses"].default is None


def test_historical_replay_slippage_uses_validated_environment_override(monkeypatch):
    from services import historical_replay_policy as policy

    monkeypatch.setenv("HISTORICAL_SLIPPAGE_PER_SHARE", "0.12")
    assert policy.get_historical_slippage_per_share() == Decimal("0.12")
    assert policy.historical_simulation_kwargs()["slippage_per_share"] == "0.12"
    assert policy.historical_policy_snapshot()["slippage_per_share_rupees"] == "0.12"

    monkeypatch.setenv("HISTORICAL_SLIPPAGE_PER_SHARE", "-0.01")
    try:
        policy.get_historical_slippage_per_share()
    except RuntimeError:
        pass
    else:
        raise AssertionError("negative historical slippage must be rejected")



def test_historical_replay_aggregates_only_new_three_bar_windows(monkeypatch):
    from services import historical_validation as hv

    original = hv.aggregate_15m
    observed_lengths = []

    def tracked(rows):
        observed_lengths.append(len(rows))
        return original(rows)

    monkeypatch.setattr(hv, "aggregate_15m", tracked)
    hv.generate_point_in_time_signals(
        {"TCS": _intraday()}, {"TCS": _daily()}, {"TCS": ".05"}, _daily(-5)
    )

    assert observed_lengths
    assert max(observed_lengths) <= 3


def test_parallel_symbol_replay_matches_individual_replays():
    daily_a = _daily()
    daily_b = _daily(3)
    candles_a = _intraday()
    candles_b = _intraday()
    for row in candles_b:
        row["close"] = str(float(row["close"]) + 3)
        row["open"] = str(float(row["open"]) + 3)
        row["high"] = str(float(row["high"]) + 3)
        row["low"] = str(float(row["low"]) + 3)
    index_daily = _daily(-5)
    combined = _replay(
        {"TCS": candles_a, "INFY": candles_b},
        {"TCS": daily_a, "INFY": daily_b},
        {"TCS": ".05", "INFY": ".05"}, index_daily)
    expected = []
    for symbol, candles, daily in (
        ("TCS", candles_a, daily_a), ("INFY", candles_b, daily_b)):
        part = _replay(
            {symbol: candles}, {symbol: daily}, {symbol: ".05"}, index_daily)
        expected.extend(part["signals"])
    expected.sort(key=lambda row: (row["timestamp"], row["symbol"]))
    assert combined["signals"] == expected
    assert combined["diagnostics"]["symbols_requested"] == 2
    assert combined["diagnostics"]["symbols_valid"] == 2
    assert combined["diagnostics"]["bars_evaluated"] > 0



def test_historical_replay_processes_symbols_sequentially():
    from services import historical_validation as hv

    result = hv.generate_point_in_time_signals(
        {"TCS": _intraday(), "INFY": _intraday()},
        {"TCS": _daily(), "INFY": _daily(3)},
        {"TCS": ".05", "INFY": ".05"}, _daily(-5),
    )

    assert result["diagnostics"]["symbols_requested"] == 2
    assert result["diagnostics"]["symbols_valid"] == 2

def test_historical_replay_accepts_full_configured_universe_and_rejects_overflow():
    from services.market_data import WATCHLIST

    symbols = list(WATCHLIST)
    candles = {symbol: [] for symbol in symbols}
    daily = {symbol: [] for symbol in symbols}
    ticks = {symbol: ".05" for symbol in symbols}

    result = _replay(
        candles, daily, ticks, []
    )
    assert result["diagnostics"]["symbols_requested"] == len(WATCHLIST)
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False

    overflow = {**candles, "EXTRA_SYMBOL": []}
    try:
        _replay(
            overflow, {**daily, "EXTRA_SYMBOL": []},
            {**ticks, "EXTRA_SYMBOL": ".05"}, [],
        )
    except ValueError as exc:
        assert f"configured universe ({len(WATCHLIST)} symbols)" in str(exc)
    else:
        raise AssertionError("historical replay must reject symbols outside configured universe")



def test_sensitivity_forwards_market_history_to_single_candidate_replay(monkeypatch):
    from services import historical_validation as hv
    from services import backtest as bt

    captured = []
    def fake_replay(*args, **kwargs):
        captured.append(kwargs)
        return {"signals": [], "diagnostics": {"bars_evaluated": 0, "symbols_valid": 0}}

    monkeypatch.setattr(hv, "generate_point_in_time_signals", fake_replay)
    monkeypatch.setattr(hv, "historical_simulation_kwargs", lambda: {
        "slippage_per_share": "0"
    })
    monkeypatch.setattr(bt, "simulate_trades", lambda *args, **kwargs: {})
    index_bars = [{"timestamp": 1}]
    vix_bars = [{"timestamp": 1}]
    dates = {"2026-01-05"}
    holidays = {"2026-01-26"}
    special = {}
    hv.parameter_sensitivity(
        {}, {}, {}, [], index_5m=index_bars, vix_5m=vix_bars,
        evaluation_session_dates=dates, holidays=holidays, special_sessions=special,
        calendar_years=[2026],
    )
    assert len(captured) == 1
    replay_kwargs = captured[0]
    assert replay_kwargs["index_5m"] is index_bars
    assert replay_kwargs["vix_5m"] is vix_bars
    assert replay_kwargs["evaluation_session_dates"] == dates
    assert replay_kwargs["holidays"] == holidays
    assert replay_kwargs["special_sessions"] == special
    assert replay_kwargs["minimum_score"] == 70


def test_sensitivity_requires_market_history_without_cached_replay():
    import pytest
    from services import historical_validation as hv

    with pytest.raises(ValueError, match="requires index_5m and vix_5m"):
        hv.parameter_sensitivity({}, {}, {}, [])
