from decimal import Decimal
from datetime import datetime
from zoneinfo import ZoneInfo

from services.backtest import (simulate_trades, _final_active_stop_kind,
                               _historical_cost_aware_breakeven_stop)


_raw_simulate_trades = simulate_trades


def simulate_trades(candles, signals, **kwargs):
    """Supply the current mandatory historical execution evidence to legacy fixtures."""
    normalized_signals = []
    for signal in signals:
        row = dict(signal)
        row.setdefault("tick_size", "0.05")
        row.setdefault("atr14", "0.2")
        normalized_signals.append(row)
    return _raw_simulate_trades(candles, normalized_signals, **kwargs)


IST = ZoneInfo("Asia/Kolkata")


def _epoch(hour, minute):
    return int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())


def _candle(stamp, open_, high, low, close):
    return {
        "timestamp": stamp, "open": str(open_), "high": str(high),
        "low": str(low), "close": str(close), "volume": 10000,
    }


def test_cost_aware_breakeven_stop_becomes_active_on_next_ohlc_bar():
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
    assert result["closed_trades"] == 0
    assert result["open_at_end"] == 1
    assert result["trailing_stop_exits"] == 0
    position = result["unresolved_positions"][0]
    trailing_updates = [item for item in position.get("stop_history", [])
                        if item.get("kind") == "BREAKEVEN"]
    assert trailing_updates
    assert trailing_updates[-1]["activation"] == "NEXT_5M_BAR"
    assert trailing_updates[-1]["effective_from_timestamp"] == t2 + 300


def test_atr_trail_activates_from_lifetime_peak_after_retracement():
    warmup = [
        _candle(_epoch(9, 15) + 300 * index, 100, 100.1, 99.9, 100)
        for index in range(14)
    ]
    t0, t1, t2, t3, t4 = (
        _epoch(10, 25), _epoch(10, 30), _epoch(10, 35),
        _epoch(10, 40), _epoch(10, 45),
    )
    evaluation_candles = [
        _candle(t0, 100, 100.1, 99.9, 100),
        _candle(t1, 100, 100.1, 99.9, 100),
        # Reach more than 1.5R intrabar, but close below the BE trigger.
        _candle(t2, 100.2, 101.0, 100.1, 100.2),
        # Retrace: this bar closes above the BE trigger but its own high
        # is below 1.5R. Lifetime peak must still activate ATR trailing.
        _candle(t3, 100.2, 100.65, 100.2, 100.6),
        # ATR stop was published for this next bar and must be executable.
        _candle(t4, 100.7, 100.8, 100.1, 100.3),
    ]
    result = simulate_trades(
        {"ABC": evaluation_candles},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "100", "stop": "99.5",
          "tick_size": "0.05", "atr14": "0.2"}],
        starting_equity="100000", risk_pct=".5",
        atr_candles_by_symbol={"ABC": warmup + evaluation_candles},
    )
    assert result["closed_trades"] == 1
    assert result["equity_curve"][0]["timestamp"] == t0
    trade = result["trades"][0]
    assert Decimal(trade["peak_r"]) >= Decimal("1.5")
    assert any(item["kind"] == "ATR_TRAIL" for item in trade["stop_history"])
    assert trade["exit_reason"] == "STOP"


def test_same_bar_stop_stage_tie_uses_last_published_update():
    trade = {
        "exit_reason": "STOP",
        "exit_bar_start_timestamp": 900,
        "stop_history": [
            {"effective_from_timestamp": 900, "kind": "BREAKEVEN"},
            {"effective_from_timestamp": 900, "kind": "ATR_TRAIL"},
        ],
    }
    assert _final_active_stop_kind(trade) == "ATR_TRAIL"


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


def test_trailing_stop_continues_beyond_ten_r_without_target_exit_model():
    t0, t1, t2, t3 = (_epoch(10, 35), _epoch(10, 40),
                      _epoch(10, 45), _epoch(10, 50))
    warmup = [_candle(t0 - 300 * i, 100, 100.1, 99.9, 100)
              for i in range(14, 0, -1)]
    candles = [
            _candle(t0, 100, 100.1, 99.9, 100),
            _candle(t1, 100, 100.1, 99.9, 100),
            # Price advances beyond 10R; no profit target caps the trade.
            # The bar low remains above the newly calculated trailing stop.
            _candle(t2, 106.4, 106.5, 106.4, 106.45),
            # The next bar hits the already-active uncapped trailing stop.
            _candle(t3, 106.3, 106.4, 104.5, 105.0),
        ]
    result = simulate_trades(
        {"ABC": candles},
        [{"status": "SIGNAL", "symbol": "ABC", "side": "LONG",
          "timestamp": t0, "entry": "100", "stop": "99.5"}],
        starting_equity="100000", risk_pct=".5",
        atr_candles_by_symbol={"ABC": warmup + candles},
    )
    assert result["closed_trades"] == 1
    trade = result["trades"][0]
    assert trade["exit_reason"] == "STOP"
    assert Decimal(trade["peak_r"]) > Decimal("10")
    assert Decimal(trade["exit"]) > Decimal("104")


def test_consecutive_loss_halt_resets_at_next_nse_session():
    day_one = "2026-12-07"
    day_two = "2026-12-08"

    def stamp(day, hour, minute):
        return int(datetime.fromisoformat(day).replace(
            hour=hour, minute=minute, tzinfo=IST
        ).timestamp())

    day_one_signal = stamp(day_one, 9, 40)
    day_one_entry = stamp(day_one, 9, 45)
    day_one_stop = stamp(day_one, 9, 50)
    day_two_signal = stamp(day_two, 9, 40)
    day_two_entry = stamp(day_two, 9, 45)
    day_two_mark = stamp(day_two, 9, 50)

    candles = {}
    signals = []
    for symbol in ("AAA", "BBB", "CCC"):
        candles[symbol] = [
            _candle(day_one_signal, 100, 100.1, 99.9, 100),
            _candle(day_one_entry, 100, 100.1, 99.8, 100),
            _candle(day_one_stop, 100, 100.1, 99.4, 99.5),
        ]
        signals.append({
            "status": "SIGNAL", "symbol": symbol, "side": "LONG",
            "timestamp": day_one_signal, "entry": "100", "stop": "99.5",
        })

    candles["DDD"] = [
        _candle(day_two_signal, 100, 100.1, 99.9, 100),
        _candle(day_two_entry, 100, 100.1, 99.8, 100),
        _candle(day_two_mark, 100, 100.2, 99.8, 100.1),
    ]
    signals.append({
        "status": "SIGNAL", "symbol": "DDD", "side": "LONG",
        "timestamp": day_two_signal, "entry": "100", "stop": "99.5",
    })

    result = simulate_trades(
        candles, signals, starting_equity="100000", risk_pct=".5",
        enforce_slot_limit=False, enforce_daily_loss_count=False,
    )

    assert result["closed_trades"] == 3
    assert all(Decimal(trade["net_pnl"]) < 0 for trade in result["trades"])
    assert result["open_at_end"] == 1
    assert not any(
        row["symbol"] == "DDD" and row["reason"] == "THREE_CONSECUTIVE_LOSSES"
        for row in result["rejected_signals"]
    )


def test_max_open_positions_rejection_records_occupancy_and_next_bar_releases_slot():
    stamps = [_epoch(9, 40), _epoch(9, 45), _epoch(9, 50), _epoch(9, 55)]
    candles = {
        "AAA": [
            _candle(stamps[0], 100, 100.1, 99.9, 100),
            _candle(stamps[1], 100, 100.1, 99.4, 99.5),
            _candle(stamps[2], 100, 100.1, 99.9, 100),
            _candle(stamps[3], 100, 100.1, 99.9, 100),
        ],
        "BBB": [
            _candle(stamps[0], 100, 100.1, 99.9, 100),
            _candle(stamps[1], 100, 100.1, 99.9, 100),
            _candle(stamps[2], 100, 100.1, 99.9, 100),
            _candle(stamps[3], 100, 100.1, 99.9, 100),
        ],
        "CCC": [
            _candle(stamps[0], 100, 100.1, 99.9, 100),
            _candle(stamps[1], 100, 100.1, 99.9, 100),
            _candle(stamps[2], 100, 100.1, 99.9, 100),
            _candle(stamps[3], 100, 100.1, 99.9, 100),
        ],
    }
    signals = [
        {"status": "SIGNAL", "symbol": symbol, "side": "LONG",
         "timestamp": stamps[0], "entry": "100", "stop": "99.5",
         "atr14": "0.2", "tick_size": "0.05"}
        for symbol in ("AAA", "BBB")
    ]
    signals.append({
        "status": "SIGNAL", "symbol": "CCC", "side": "LONG",
        "timestamp": stamps[1], "entry": "100", "stop": "99.5",
        "atr14": "0.2", "tick_size": "0.05",
    })

    result = simulate_trades(
        candles, signals, starting_equity="100000", risk_pct=".5",
        max_slots=1, enforce_daily_loss_count=False,
    )

    rejected = next(
        row for row in result["rejected_signals"]
        if row["reason"] == "MAX_OPEN_POSITIONS"
    )
    assert rejected["symbol"] == "BBB"
    assert rejected["open_position_count"] == 1
    assert rejected["max_open_positions"] == 1
    assert rejected["open_positions_at_decision"][0]["symbol"] == "AAA"
    assert rejected["slot_decision_timestamp"] == stamps[1]
    assert rejected["slot_release_semantics"] == (
        "EXITS_DURING_THIS_BAR_RELEASE_SLOTS_FOR_NEXT_BAR_OPEN"
    )
    assert result["closed_trades"] == 1
    assert any(trade["symbol"] == "AAA" for trade in result["trades"])
    assert result["position_capacity_diagnostics"]["max_open_positions_rejection_count"] == 1
    assert result["position_capacity_diagnostics"]["max_simultaneous_open_positions_observed"] == 1
    assert not any(
        row["symbol"] == "CCC" and row["reason"] == "MAX_OPEN_POSITIONS"
        for row in result["rejected_signals"]
    )



def test_cost_aware_breakeven_search_handles_more_than_ten_thousand_ticks():
    for side in ("LONG", "SHORT"):
        result = _historical_cost_aware_breakeven_stop(
            entry="100", quantity=1, side=side, tick_size="0.000001",
            fixed="0", slippage="0",
        )
        assert result is not None
        assert result["modeled_net_pnl"] >= 0
        assert abs(result["stop_price"] - Decimal("100")) / Decimal("0.000001") > 10000
