from decimal import Decimal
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
            _candle(t2, 104, 105.5, 103.5, 104),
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



def test_unresolved_prior_session_position_blocks_later_replay_entries():
    day_one_signal = _epoch(9, 40)
    day_one_entry = _epoch(9, 45)
    day_two_signal = int(datetime(2026, 12, 8, 9, 40, tzinfo=IST).timestamp())
    day_two_entry = int(datetime(2026, 12, 8, 9, 45, tzinfo=IST).timestamp())
    result = simulate_trades(
        {
            "AAA": [
                _candle(day_one_signal, 100, 100.2, 99.8, 100),
                _candle(day_one_entry, 100, 100.2, 99.8, 100.1),
            ],
            "BBB": [
                _candle(day_two_signal, 100, 100.2, 99.8, 100),
                _candle(day_two_entry, 100, 100.2, 99.8, 100.1),
            ],
        },
        [
            {"status": "SIGNAL", "symbol": "AAA", "side": "LONG",
             "timestamp": day_one_signal, "entry": "100", "stop": "99.5", "target": "103.5"},
            {"status": "SIGNAL", "symbol": "BBB", "side": "LONG",
             "timestamp": day_two_signal, "entry": "100", "stop": "99.5", "target": "103.5"},
        ],
        starting_equity="100000", risk_pct=".5",
    )
    assert result["open_at_end"] == 1
    assert result["unresolved_overnight"]
    assert any(row["reason"] == "UNRESOLVED_PRIOR_SESSION_POSITION"
               for row in result["rejected_signals"])


def test_trailing_stop_caps_lock_calculation_at_ten_r_without_fixed_target_exit():
    t0, t1, t2, t3, t4 = (_epoch(9, 40), _epoch(9, 45),
                          _epoch(9, 50), _epoch(9, 55), _epoch(10, 0))
    result = simulate_trades(
        {"ABC": [
            _candle(t0, 100, 100.1, 99.9, 100),
            _candle(t1, 100, 100.1, 99.9, 100),
            # Price clears the supplied 2R reference target and advances >10R.
            # The 10R calculation cap locks 9.55R; it is not a take-profit.
            _candle(t2, 106.4, 106.5, 106.4, 106.45),
            # This pullback remains above the capped protective stop.
            _candle(t3, 106.3, 106.4, 105.8, 106.0),
            # A later bar reaches the already-active capped protective stop.
            _candle(t4, 104.7, 104.8, 104.6, 104.65),
        ]},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "100", "stop": "99.5", "target": "101"}],
        starting_equity="100000", risk_pct=".5",
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["exit_reason"] == "STOP"
    assert Decimal(trade["peak_r"]) > Decimal("10")
    assert Decimal(trade["exit"]) > Decimal("104")


def test_no_closed_trades_reports_undefined_performance_metrics():
    t0 = _epoch(9, 40)
    result = simulate_trades(
        {"ABC": [_candle(t0, 100, 100.2, 99.8, 100)]},
        [],
        starting_equity="100000",
    )
    assert result["closed_trades"] == 0
    assert result["win_rate_pct"] is None
    assert result["profit_factor"] is None
    assert result["expectancy_net_per_trade"] is None
    assert result["expectancy_r"] is None
    assert result["max_drawdown_pct"] is None
