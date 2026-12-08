from datetime import datetime
from zoneinfo import ZoneInfo

from services.backtest import simulate_trades


IST = ZoneInfo("Asia/Kolkata")


def _epoch(hour, minute):
    return int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())


def _candle(stamp, open_, high, low, close):
    return {
        "timestamp": stamp, "open": str(open_), "high": str(high),
        "low": str(low), "close": str(close), "volume": 10000,
    }


def test_trailing_stop_activated_and_hit_in_same_ohlc_bar_exits_conservatively():
    t0, t1, t2 = _epoch(9, 40), _epoch(9, 45), _epoch(9, 50)
    result = simulate_trades(
        {"ABC": [
            _candle(t0, 102, 102.2, 101.8, 102),
            _candle(t1, 102, 102.2, 101.8, 102.1),
            _candle(t2, 102.1, 105.5, 103.5, 104),
        ]},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "102", "stop": "101.5", "target": "110"}],
        starting_equity="100000", risk_pct=".5",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["exit_reason"] == "TRAILING_STOP_SAME_BAR"
    assert trade["exit"] > trade["entry"]
    assert result["trailing_stop_exits"] == 1


def test_open_position_is_marked_to_market_for_equity_and_drawdown():
    t0, t1, t2 = _epoch(9, 40), _epoch(9, 45), _epoch(9, 50)
    result = simulate_trades(
        {"ABC": [
            _candle(t0, 100, 100.2, 99.8, 100),
            _candle(t1, 100, 100.2, 99.8, 100.1),
            _candle(t2, 100.1, 100.2, 99.8, 99.9),
        ]},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "100", "stop": "99.5", "target": "103.5"}],
        starting_equity="100000", risk_pct=".5",
    )
    assert result["closed_trades"] == 0
    assert result["open_at_end"] == 1
    assert result["ending_equity"] == "100000"
    assert float(result["ending_equity_mark_to_market"]) < 100000
    assert float(result["ending_unrealized_net_pnl"]) < 0
    assert float(result["max_drawdown_pct"]) > 0
    assert result["drawdown_basis"] == "MARK_TO_MARKET_NET_OF_ESTIMATED_EXIT_CHARGES"
