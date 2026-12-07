from datetime import datetime
from zoneinfo import ZoneInfo

from services.backtest import ENTRY_WINDOWS, simulate_trades
from services.strategy_diagnostics import run_strategy_diagnostics

IST = ZoneInfo("Asia/Kolkata")


def _epoch(hour, minute):
    return int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())


def _candle(ts, open_, high, low, close):
    return {"timestamp": ts, "open": str(open_), "high": str(high),
            "low": str(low), "close": str(close), "volume": 10000}


def test_entry_windows_are_injectable_without_changing_default_policy():
    t0, t1, t2 = _epoch(12, 55), _epoch(13, 0), _epoch(13, 5)
    candles = {"ABC": [_candle(t0, 100, 101, 99, 100.5),
                       _candle(t1, 100, 101, 99, 100.5),
                       _candle(t2, 102, 105, 101, 104)]}
    signal = [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
               "timestamp": t0, "entry": "100.5", "stop": "99", "target": "104"}]
    baseline = simulate_trades(candles, signal, starting_equity="50000",
                               risk_pct=".5", fixed_cost="0")
    counterfactual = simulate_trades(
        candles, signal, starting_equity="50000", risk_pct=".5", fixed_cost="0",
        entry_windows=((datetime.strptime("09:45", "%H:%M").time(),
                        datetime.strptime("14:45", "%H:%M").time()),))
    assert baseline["signal_diagnostics"]["rejections_by_reason"] == {"OUTSIDE_ENTRY_WINDOW": 1}
    assert counterfactual["signal_diagnostics"]["entered"] == 1
    assert ENTRY_WINDOWS[0][1].strftime("%H:%M") == "11:30"


def test_strategy_diagnostics_keep_risk_and_loss_controls_constant():
    t0, t1, t2 = _epoch(9, 40), _epoch(9, 45), _epoch(9, 50)
    candles = {"ABC": [_candle(t0, 100, 101, 99, 100.5),
                       _candle(t1, 100, 101, 99, 100.5),
                       _candle(t2, 102, 105, 101, 104)]}
    signal = [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
               "timestamp": t0, "entry": "100.5", "stop": "99", "target": "104"}]
    baseline = simulate_trades(candles, signal, starting_equity="5000",
                                risk_pct=".10", max_slots=4, max_daily_losses=3,
                                daily_loss_limit_pct="1.5", fee_rate=".0005",
                                fixed_cost="0", slippage_per_share="0")
    report = run_strategy_diagnostics(candles, signal, baseline_result=baseline)
    assert set(report["capital_sensitivity"]["scenarios"]) == {"5000", "10000", "15000", "25000"}
    assert report["controls_held_constant"]["risk_pct"] == ".10"
    assert report["controls_held_constant"]["daily_loss_limit_pct"] == "1.5"
    assert report["controls_held_constant"]["entry_authorized"] is False
    assert report["entry_window_sensitivity"]["counterfactual"]["signals_entered"] == 1
