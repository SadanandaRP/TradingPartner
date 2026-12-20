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


def test_point_in_time_replay_only_returns_timestamped_research_signals():
    daily = _daily()
    index_daily = _daily(-5)
    result = generate_point_in_time_signals(
        {"TCS": _intraday()}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    assert result["method"] == "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
    assert result["diagnostics"]["bars_evaluated"] > 0
    funnel = result["diagnostics"]["candidate_funnel"]
    assert funnel["bars_seen"] > 0
    assert funnel["setup_evaluations"] > 0
    assert sum(funnel["setup_status_counts"].values()) == funnel["setup_evaluations"]
    assert all(row["timestamp"] <= _intraday()[-1]["timestamp"] for row in result["signals"])


def test_historical_two_r_outcomes_use_next_bar_entry_and_classify_path_events():
    from services.historical_validation import _historical_two_r_outcomes

    base = int(datetime(2026, 12, 7, 9, 45, tzinfo=IST).timestamp())
    candles = [
        {"timestamp": base, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "1000"},
        {"timestamp": base + 300, "open": "100", "high": "102.20", "low": "99.80", "close": "102", "volume": "1000"},
        {"timestamp": base + 600, "open": "102", "high": "103", "low": "101", "close": "102.5", "volume": "1000"},
    ]
    signals = [{
        "symbol": "TCS", "side": "LONG", "timestamp": base,
        "stop": "99", "regime_proxy": "SIDEWAYS_DAILY_PROXY",
    }]
    result = _historical_two_r_outcomes({"TCS": candles}, signals, slippage_per_share="0")
    assert result["signals_evaluated"] == 1
    assert result["TWO_R_FIRST"] == 1
    assert result["STOP_FIRST"] == 0
    assert result["AMBIGUOUS_SAME_BAR"] == 0
    assert result["NO_TOUCH"] == 0
    bucket = result["entry_time_bucket_breakdown"]["09:45-10:15"]
    assert bucket["sample_size"] == 1
    assert bucket["TWO_R_FIRST"] == 1
    assert bucket["two_r_first_rate"] == 1.0
    assert Decimal(bucket["mean_mfe_r_net"]) == Decimal("2.2")
    assert Decimal(bucket["mean_mae_r_cost_inclusive"]) == Decimal("0.2")
    assert result["costs_included"] is False
    assert result["method"] == "NEXT_5M_OPEN_WITH_ADVERSE_ENTRY_SLIPPAGE_PRICE_ONLY"


def test_historical_two_r_outcomes_keep_same_bar_touch_ambiguous():
    from services.historical_validation import _historical_two_r_outcomes

    base = int(datetime(2026, 12, 7, 9, 45, tzinfo=IST).timestamp())
    candles = [
        {"timestamp": base, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "1000"},
        {"timestamp": base + 300, "open": "100", "high": "102.10", "low": "98.90", "close": "100", "volume": "1000"},
    ]
    result = _historical_two_r_outcomes(
        {"TCS": candles}, [{"symbol": "TCS", "side": "LONG", "timestamp": base,
                           "stop": "99", "regime_proxy": "BULLISH_DAILY_PROXY"}],
        slippage_per_share="0")
    assert result["AMBIGUOUS_SAME_BAR"] == 1
    assert result["two_r_first_rate"] is None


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
        {"TCS": _intraday()}, {"TCS": _daily()}, {"TCS": ".05"}, _daily(-5)
    )
    assert result["baseline_threshold"] == "75"
    assert set(result["thresholds"]) == {"70", "75", "80"}


def test_future_candle_does_not_change_prior_historical_decisions():
    candles = _intraday()
    daily = _daily()
    index_daily = _daily(-5)
    before = generate_point_in_time_signals(
        {"TCS": candles}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    future = {
        "timestamp": int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp()),
        "open": "220", "high": "221", "low": "219", "close": "220.5",
        "volume": "1000",
    }
    after = generate_point_in_time_signals(
        {"TCS": candles + [future]}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    assert before["signals"] == [
        row for row in after["signals"] if row["timestamp"] <= candles[-1]["timestamp"]
    ]


def test_point_in_time_replay_reports_incremental_progress():
    daily = _daily()
    events = []
    result = generate_point_in_time_signals(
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
        progress_callback=events.append,
    )
    assert set(result["thresholds"]) == {"70", "75", "80"}
    assert {event["threshold"] for event in events} == {70, 75, 80}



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
    assert diagnostics["excluded_samples"][0]["reason"] == "NON_NSE_TRADING_DAY"


def test_historical_replay_still_rejects_misaligned_candles():
    from services.historical_validation import filter_nse_session_candles

    bad = int(datetime(2026, 11, 9, 9, 15, tzinfo=IST).timestamp()) + 60
    rows = [{"timestamp": bad, "open": "100", "high": "101", "low": "99", "close": "100", "volume": "10"}]

    try:
        filter_nse_session_candles({"RELIANCE": rows}, set())
    except ValueError as exc:
        assert "Misaligned 5-minute candle" in str(exc)
    else:
        raise AssertionError("misaligned candle must not be silently filtered")


def test_parameter_sensitivity_reuses_one_score_70_replay(monkeypatch):
    from services import historical_validation as hv
    from services import backtest as bt

    replay = {
        "signals": [
            {"status": "SIGNAL", "symbol": "A", "score": "70"},
            {"status": "SIGNAL", "symbol": "B", "score": "74.99"},
            {"status": "SIGNAL", "symbol": "C", "score": "75"},
            {"status": "SIGNAL", "symbol": "D", "score": "80"},
        ],
        "diagnostics": {"bars_evaluated": 1200, "symbols_valid": 2},
    }
    seen = []
    seen_kwargs = []
    def fake_simulate(candles, signals, **kwargs):
        seen.append([row["symbol"] for row in signals])
        seen_kwargs.append(kwargs)
        return {"closed_trades": 0, "ending_equity": os.environ["PAPER_STARTING_CAPITAL"],
                "win_rate_pct": "0", "profit_factor": "0",
                "max_drawdown_pct": "0"}
    monkeypatch.setattr(bt, "simulate_trades", fake_simulate)

    result = hv.parameter_sensitivity({}, {}, {}, [], replay_at_70=replay)

    assert seen == [["A", "B", "C", "D"], ["C", "D"], ["D"]]
    assert seen_kwargs == [{
        "starting_equity": os.environ["PAPER_STARTING_CAPITAL"], "risk_pct": "2.00",
        "max_slots": 2, "max_daily_losses": 3, "daily_loss_limit_pct": "6.00",
        "slippage_per_share": "0.05", "fixed_cost": "0",
    }] * 3
    assert result["replay_passes"] == 1



def test_phase_one_historical_risk_configuration_matches_paper_account():
    from services.paper_risk_config import (
        get_starting_capital, RISK_PER_TRADE_PCT, DAILY_LOSS_LIMIT_PCT,
        MAX_OPEN_POSITIONS, MAX_DAILY_LOSSES, GLOBAL_ACTIVE_STOP_RISK_PCT,
        MAX_STOP_DISTANCE_PCT, MINIMUM_REWARD_RISK, historical_simulation_kwargs,
    )
    from services.backtest import simulate_trades
    import inspect

    assert get_starting_capital() == Decimal(os.environ["PAPER_STARTING_CAPITAL"])
    assert str(RISK_PER_TRADE_PCT) == "2.00"
    assert str(DAILY_LOSS_LIMIT_PCT) == "6.00"
    assert MAX_OPEN_POSITIONS == 2
    assert MAX_DAILY_LOSSES == 3
    assert str(GLOBAL_ACTIVE_STOP_RISK_PCT) == "4.00"
    assert str(MAX_STOP_DISTANCE_PCT) == "1.00"
    assert str(MINIMUM_REWARD_RISK) == "2.00"
    kwargs = historical_simulation_kwargs()
    signature = inspect.signature(simulate_trades)
    assert kwargs["starting_equity"] == str(get_starting_capital())
    assert signature.parameters["starting_equity"].default is None
    assert kwargs["risk_pct"] == signature.parameters["risk_pct"].default
    assert kwargs["max_slots"] == signature.parameters["max_slots"].default
    assert kwargs["max_daily_losses"] == signature.parameters["max_daily_losses"].default
    assert kwargs["daily_loss_limit_pct"] == signature.parameters["daily_loss_limit_pct"].default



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
    combined = generate_point_in_time_signals(
        {"TCS": candles_a, "INFY": candles_b},
        {"TCS": daily_a, "INFY": daily_b},
        {"TCS": ".05", "INFY": ".05"}, index_daily)
    expected = []
    for symbol, candles, daily in (
        ("TCS", candles_a, daily_a), ("INFY", candles_b, daily_b)):
        part = generate_point_in_time_signals(
            {symbol: candles}, {symbol: daily}, {symbol: ".05"}, index_daily)
        expected.extend(part["signals"])
    expected.sort(key=lambda row: (row["timestamp"], row["symbol"]))
    assert combined["signals"] == expected
    assert combined["diagnostics"]["symbols_requested"] == 2
    assert combined["diagnostics"]["symbols_valid"] == 2
    assert combined["diagnostics"]["bars_evaluated"] > 0



def test_parallel_replay_falls_back_to_sequential_when_process_pool_cannot_start(monkeypatch):
    from services import historical_validation as hv

    def unavailable_pool(*args, **kwargs):
        raise OSError("process creation unavailable")

    monkeypatch.setattr(hv, "ProcessPoolExecutor", unavailable_pool)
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

    result = generate_point_in_time_signals(
        candles, daily, ticks, [], _allow_process_pool=False
    )
    assert result["diagnostics"]["symbols_requested"] == len(WATCHLIST)
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False

    overflow = {**candles, "EXTRA_SYMBOL": []}
    try:
        generate_point_in_time_signals(
            overflow, {**daily, "EXTRA_SYMBOL": []},
            {**ticks, "EXTRA_SYMBOL": ".05"}, [],
            _allow_process_pool=False,
        )
    except ValueError as exc:
        assert f"configured universe ({len(WATCHLIST)} symbols)" in str(exc)
    else:
        raise AssertionError("historical replay must reject symbols outside configured universe")



def test_historical_regime_proxy_uses_only_daily_rows_completed_before_signal_session():
    from datetime import date
    from services.historical_validation import _classify_daily_regime, _daily_before

    history = _daily()
    session_date = date(2026, 11, 10)
    asof = _daily_before(history, session_date)
    baseline = _classify_daily_regime(asof)
    future_rows = [{
        "timestamp": int(datetime(2026, 12, 20, 9, 15, tzinfo=IST).timestamp()),
        "open": "500", "high": "600", "low": "490", "close": "590",
        "volume": "1000000",
    }]
    with_future_data = _daily_before(history + future_rows, session_date)
    assert _classify_daily_regime(with_future_data) == baseline
