from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo

from services.backtest import simulate_trades

IST = ZoneInfo("Asia/Kolkata")


def epoch(hour, minute):
    return int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())


def candle(ts, open_, high, low, close):
    return {"timestamp": ts, "open": str(open_), "high": str(high),
            "low": str(low), "close": str(close), "volume": 10000}


def test_stop_exit_does_not_credit_ambiguous_exit_bar_favourable_extreme():
    t0, t1, t2 = epoch(9, 40), epoch(9, 45), epoch(9, 50)
    result = simulate_trades(
        {"ABC": [
            candle(t0, 100, 100.1, 99.9, 100),
            candle(t1, 100, 100.1, 99.9, 100),
            # Both a large favourable extreme and the stop occur in this bar.
            # OHLC cannot establish their order; the simulator resolves stop first.
            candle(t2, 100, 102, 99.4, 101.8),
        ]},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "100", "stop": "99.5",
          "tick_size": "0.05", "atr14": "0.5"}],
        starting_equity="100000", risk_pct=".5",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    # The 102 high belongs to the ambiguous stop-exit bar and must not inflate MFE.
    assert Decimal(trade["mfe_r"]) < Decimal("1")
    assert Decimal(trade["mae_r"]) < Decimal("0")
    assert "realised_r" in trade
    assert "profit_given_back_r" in trade
    # Only the prior fully observed 5-minute bar contributes time-in-R.
    assert sum(trade["time_in_r_buckets"].values()) == 300.0
    assert result["excursion_summary"]["measured_trades"] == 1
