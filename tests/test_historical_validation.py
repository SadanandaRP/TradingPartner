from datetime import datetime, timedelta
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
    def fake_simulate(candles, signals, **kwargs):
        seen.append([row["symbol"] for row in signals])
        return {"closed_trades": 0, "ending_equity": "5000",
                "win_rate_pct": "0", "profit_factor": "0",
                "max_drawdown_pct": "0"}
    monkeypatch.setattr(bt, "simulate_trades", fake_simulate)

    result = hv.parameter_sensitivity({}, {}, {}, [], replay_at_70=replay)

    assert seen == [["A", "B", "C", "D"], ["C", "D"], ["D"]]
    assert result["replay_passes"] == 1
