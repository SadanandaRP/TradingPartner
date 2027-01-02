from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from services.backtest import simulate_trades

IST = ZoneInfo("Asia/Kolkata")


def epoch(hour, minute):
    return int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())


def candle(timestamp, opening, high, low, close):
    return {"timestamp": timestamp, "open": str(opening), "high": str(high),
            "low": str(low), "close": str(close), "volume": 10000}


def signal(timestamp, stop="99.5", entry="100"):
    return {"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
            "timestamp": timestamp, "entry": entry, "stop": stop,
            "tick_size": "0.05", "atr14": "0.2"}


def test_backtest_executes_one_bar_after_signal_not_at_trigger_close():
    t0, t1, t2 = epoch(9, 40), epoch(9, 45), epoch(9, 50)
    result = simulate_trades(
        {"ABC": [candle(t0, 100, 101, 99, 100.5),
                 candle(t1, 102, 102.5, 101.5, 102.2),
                 candle(t2, 102.2, 102.5, 100.9, 101.5)]},
        [signal(t0, stop="101", entry="100.5")],
        starting_equity="50000", risk_pct=".5", slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["signal_timestamp"] == t0
    assert trade["entry_timestamp"] == t1
    assert Decimal(trade["entry"]) == Decimal("102")
    assert trade["entry_reference"] == "100.5"
    assert trade["exit_bar_start_timestamp"] == t2


def test_backtest_rejects_misaligned_or_out_of_session_candles():
    bad = epoch(9, 40) + 60
    try:
        simulate_trades({"ABC": [candle(bad, 100, 101, 99, 100)]}, [],
                        starting_equity="50000")
    except ValueError as exc:
        assert "Out-of-session or misaligned" in str(exc)
    else:
        raise AssertionError("misaligned 5m candle must be rejected")


def test_backtest_does_not_fill_signal_without_next_bar():
    t0 = epoch(9, 40)
    result = simulate_trades({"ABC": [candle(t0, 100, 101, 99, 100.5)]},
                             [signal(t0)], starting_equity="50000")
    assert result["closed_trades"] == 0
    assert result["rejected_signals"][0]["reason"] == "NO_NEXT_COMPLETED_5M_BAR_FOR_EXECUTION"


def test_small_risk_budget_is_not_consumed_by_duplicate_flat_brokerage():
    t0, t1 = epoch(9, 45), epoch(9, 50)
    result = simulate_trades(
        {"ABC": [candle(t0, 100, 100.1, 99.9, 100),
                 candle(t1, 100, 100.1, 99.4, 99.5)]},
        [signal(t0)], starting_equity="5000", risk_pct=".10", slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["qty"] >= 1
    assert Decimal(trade["estimated_stop_risk"]) <= Decimal(trade["risk_budget"])
    assert result["cost_assumptions"]["fixed_round_trip_adjustment"] == "0"
    assert trade["accounting_reconciliation"]["status"] == "PASS"


def test_historical_replay_accepts_entries_at_the_opening_session_bar():
    t0, t1 = epoch(9, 15), epoch(9, 20)
    result = simulate_trades(
        {"ABC": [candle(t0, 100, 101, 99, 100.5), candle(t1, 100, 101, 99, 100.5)]},
        [signal(t0)], starting_equity="5000", risk_pct=".10",
    )
    assert result["signal_diagnostics"]["entered"] == 1
    assert result["closed_trades"] == 1
    assert result["trades"][0]["entry_timestamp"] == t1
    assert result["signal_diagnostics"]["rejections_by_reason"] == {}


def test_backtest_does_not_apply_legacy_fixed_stop_distance_cap():
    t0, t1, t2 = epoch(9, 40), epoch(9, 45), epoch(9, 50)
    result = simulate_trades(
        {"ABC": [candle(t0, 100, 100.2, 99.8, 100),
                 candle(t1, 100, 100.2, 99.8, 100),
                 candle(t2, 100, 100.2, 99.8, 100)]},
        [signal(t0, stop="98.9")], starting_equity="100000", risk_pct=".5",
    )
    assert result["signal_diagnostics"]["entered"] == 1


def test_entry_bar_stop_is_counted_as_a_closed_losing_trade():
    t0, t1 = epoch(9, 40), epoch(9, 45)
    result = simulate_trades(
        {"ABC": [candle(t0, 100, 100.2, 99.8, 100),
                 candle(t1, 100, 100.2, 99.4, 99.6)]},
        [signal(t0)], starting_equity="100000", risk_pct=".5", slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["entry_timestamp"] == t1
    assert trade["exit_bar_start_timestamp"] == t1
    assert trade["exit_timestamp"] == t1 + 300
    assert trade["exit_reason"] == "STOP"
    assert Decimal(trade["exit"]) == Decimal("99.5")
    assert Decimal(trade["net_pnl"]) < 0
    assert result["open_at_end"] == 0
