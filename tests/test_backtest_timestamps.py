from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
from services.backtest import simulate_trades

IST=ZoneInfo("Asia/Kolkata")
def epoch(h,m):
    return int(datetime(2026,12,7,h,m,tzinfo=IST).timestamp())

def candle(ts,open_,high,low,close):
    return {"timestamp":ts,"open":str(open_),"high":str(high),"low":str(low),"close":str(close),"volume":10000}

def test_backtest_executes_one_bar_after_signal_not_at_trigger_close():
    t0=epoch(9,40);t1=epoch(9,45);t2=epoch(9,50)
    result=simulate_trades({"ABC":[candle(t0,100,101,99,100.5),
        candle(t1,102,102.5,101.5,102.2),candle(t2,102.2,108.5,102,108.2)]},
        [{"status":"SIGNAL","symbol":"ABC","side":"LONG","timestamp":t0,"entry":"100.5","stop":"101","target":"104"}],
        starting_equity="50000",risk_pct=".5",fixed_cost="0")
    assert result["closed_trades"]==1
    trade=result["trades"][0]
    assert trade["signal_timestamp"]==t0
    assert trade["entry_timestamp"]==t1
    assert trade["entry"]=="102"
    assert trade["entry_reference"]=="100.5"

def test_backtest_rejects_misaligned_or_out_of_session_candles():
    bad=epoch(9,40)+60
    try:
        simulate_trades({"ABC":[candle(bad,100,101,99,100)]},[])
    except ValueError as exc:
        assert "Out-of-session or misaligned" in str(exc)
    else:
        raise AssertionError("misaligned 5m candle must be rejected")

def test_backtest_does_not_fill_signal_without_next_bar():
    t0=epoch(9,40)
    result=simulate_trades({"ABC":[candle(t0,100,101,99,100.5)]},
        [{"status":"SIGNAL","symbol":"ABC","timestamp":t0,"entry":"100.5","stop":"99","target":"103"}])
    assert result["closed_trades"]==0
    assert result["rejected_signals"][0]["reason"]=="NO_NEXT_COMPLETED_5M_BAR_FOR_EXECUTION"


def test_small_risk_budget_is_not_consumed_by_duplicate_flat_brokerage():
    t0=epoch(9,45);t1=epoch(9,50);t2=epoch(9,55)
    result=simulate_trades(
        {"ABC":[candle(t0,100,101,99.5,100.5),
                candle(t1,100,101,99.5,100.5),
                candle(t2,102,104,101.5,103.5)]},
        [{"status":"SIGNAL","symbol":"ABC","side":"LONG","timestamp":t0,
          "entry":"100.5","stop":"99","target":"103"}],
        starting_equity="5000",risk_pct=".10",
    )
    assert result["closed_trades"] == 1
    trade=result["trades"][0]
    assert trade["qty"] >= 1
    assert trade["exit_reason"] == "TRAILING_STOP_SAME_BAR"
    assert Decimal(trade["costs"]) < Decimal("1")
    assert result["signal_diagnostics"]["entered"] == 1
    assert result["cost_assumptions"]["fixed_round_trip_adjustment"] == "0"


def test_historical_replay_explains_signals_rejected_outside_entry_window():
    t0=epoch(9,15);t1=epoch(9,20)
    result=simulate_trades(
        {"ABC":[candle(t0,100,101,99,100.5),candle(t1,100,101,99,100.5)]},
        [{"status":"SIGNAL","symbol":"ABC","side":"LONG","timestamp":t0,
          "entry":"100.5","stop":"99","target":"104"}],
        starting_equity="5000",risk_pct=".10",
    )
    assert result["closed_trades"] == 0
    assert result["signal_diagnostics"]["rejections_by_reason"] == {"OUTSIDE_ENTRY_WINDOW": 1}



def test_backtest_does_not_apply_legacy_fixed_stop_distance_cap():
    t0=epoch(9,40);t1=epoch(9,45);t2=epoch(9,50)
    result=simulate_trades(
        {"ABC":[candle(t0,100,100.2,99.8,100),
                candle(t1,100,100.2,99.8,100),
                candle(t2,100,100.2,99.8,100)]},
        [{"status":"SIGNAL","symbol":"ABC","side":"LONG","timestamp":t0,
          "entry":"100","stop":"98.9","target":"102.2"}],
        starting_equity="100000",risk_pct=".5",max_slots=2,
        max_daily_losses=3,daily_loss_limit_pct="1.5",
    )
    assert result["signal_diagnostics"]["entered"] == 1
    assert not any(row["reason"] == "PHASE_1_STOP_DISTANCE"
                   for row in result["rejected_signals"])


def test_entry_bar_stop_is_counted_as_a_closed_losing_trade():
    t0=epoch(9,40);t1=epoch(9,45);t2=epoch(9,50)
    result=simulate_trades(
        {"ABC":[candle(t0,100,100.2,99.8,100),
                candle(t1,100,100.2,99.4,99.6),
                candle(t2,99.6,100,99.5,99.8)]},
        [{"status":"SIGNAL","symbol":"ABC","side":"LONG","timestamp":t0,
          "entry":"100","stop":"99.5","target":"103"}],
        starting_equity="100000",risk_pct=".5",fixed_cost="0",
        slippage_per_share="0",
    )
    assert result["closed_trades"] == 1
    trade=result["trades"][0]
    assert trade["entry_timestamp"] == t1
    assert trade["exit_timestamp"] == t1
    assert trade["exit_reason"] == "ENTRY_BAR_STOP"
    assert Decimal(trade["exit"]) == Decimal("99.5")
    assert Decimal(trade["net_pnl"]) < 0
    assert result["open_at_end"] == 0
