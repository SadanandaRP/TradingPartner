from datetime import date
from decimal import Decimal

import services.rolling_indicators as rolling
from services.strategy_engine import adx, atr, ema, relative_volume, vwap


def _candles(count, interval, offset=0):
    base = 1_800_000_000 - (1_800_000_000 % 900)
    rows = []
    for index in range(count):
        close = (Decimal("100") + Decimal(index) / Decimal("100")
                 + Decimal((index * 7) % 11) / Decimal("10"))
        rows.append({
            "timestamp": base + (index + offset) * interval,
            "open": str(close - Decimal("0.05")),
            "high": str(close + Decimal("0.30") + Decimal(index % 3) / Decimal("100")),
            "low": str(close - Decimal("0.25")),
            "close": str(close),
            "volume": str(1000 + index * 7),
            "complete": True,
        })
    return rows


def test_stateful_updates_match_batch_indicator_calculations(monkeypatch):
    historical_five = _candles(40, 300)
    live_five = _candles(20, 300, offset=40)
    historical_fifteen = _candles(30, 900)
    live_fifteen = _candles(5, 900, offset=30)
    five = historical_five + live_five
    fifteen = historical_fifteen + live_fifteen
    monkeypatch.setattr(
        rolling, "_history_seed",
        lambda symbol: ((historical_five, historical_fifteen), None),
    )
    rolling._ROLLING_STATES.pop("NSE:TEST-EQ", None)

    rolling._calculate({
        "symbol": "NSE:TEST-EQ",
        "five": live_five[:10],
        "fifteen": live_fifteen[:3],
        "generation": 6,
    })
    result = rolling._calculate({
        "symbol": "NSE:TEST-EQ",
        "five": live_five,
        "fifteen": live_fifteen,
        "generation": 7,
    })

    expected_ema = ema([Decimal(row["close"]) for row in five], 20)[-1]
    expected_atr = atr(five, 14)[-1]
    expected_vwap = vwap(five)[-1]
    expected_rvol = relative_volume(five, 20)[-1]
    expected_adx = adx(fifteen, 14)[-1]

    assert result["ema20"] == str(expected_ema)
    assert result["atr14"] == str(expected_atr)
    assert result["vwap"] == str(expected_vwap)
    assert result["relative_volume20"] == str(expected_rvol)
    assert result["adx14"] == str(expected_adx)
    assert result["generation"] == 7


def test_live_only_snapshot_stays_warming_until_history_is_seeded(monkeypatch):
    monkeypatch.setattr(rolling, "_history_seed", lambda symbol: (([], []), None))
    rolling._ROLLING_STATES.pop("NSE:TEST-EQ", None)

    result = rolling._calculate({
        "symbol": "NSE:TEST-EQ",
        "five": _candles(60, 300),
        "fifteen": _candles(35, 900),
        "generation": 8,
    })

    assert result["status"] == "WARMING"
    assert result["history_seed_status"] == "INSUFFICIENT"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_feed_generation_change_rebuilds_rolling_state(monkeypatch):
    historical_five = _candles(40, 300)
    historical_fifteen = _candles(30, 900)
    live_five = _candles(2, 300, offset=40)
    live_fifteen = _candles(2, 900, offset=30)
    monkeypatch.setattr(
        rolling, "_history_seed",
        lambda symbol: ((historical_five, historical_fifteen), None),
    )
    symbol = "NSE:GENERATION-EQ"
    rolling._ROLLING_STATES.pop(symbol, None)
    first = rolling._calculate({
        "symbol": symbol, "five": live_five, "fifteen": live_fifteen,
        "generation": 1, "feed_generation": 10,
    })
    old_state = rolling._ROLLING_STATES[symbol]
    second = rolling._calculate({
        "symbol": symbol, "five": live_five, "fifteen": live_fifteen,
        "generation": 2, "feed_generation": 11,
    })
    assert rolling._ROLLING_STATES[symbol] is not old_state
    assert second["feed_generation"] == 11
    assert second["ema20"] == first["ema20"]


def test_new_trading_day_reseeds_indicator_state(monkeypatch):
    historical_five = _candles(40, 300)
    historical_fifteen = _candles(30, 900)
    live_five = _candles(2, 300, offset=40)
    live_fifteen = _candles(2, 900, offset=30)
    symbol = "NSE:NEW-DAY-EQ"
    seed = (historical_five, historical_fifteen)
    monkeypatch.setattr(rolling, "_history_seed", lambda requested: (seed, None))
    rolling._ROLLING_STATES.pop(symbol, None)
    rolling._HISTORY_SEEDS[symbol] = (date(2026, 12, 15), seed)
    rolling._calculate({
        "symbol": symbol, "five": live_five, "fifteen": live_fifteen,
        "generation": 1, "feed_generation": 20,
    })
    old_state = rolling._ROLLING_STATES[symbol]
    rolling._HISTORY_SEEDS[symbol] = (date(2026, 12, 16), seed)
    rolling._calculate({
        "symbol": symbol, "five": live_five, "fifteen": live_fifteen,
        "generation": 2, "feed_generation": 20,
    })
    assert rolling._ROLLING_STATES[symbol] is not old_state
    assert rolling._ROLLING_STATES[symbol].history_seed_date == date(2026, 12, 16)


def test_session_gap_diagnostics_report_missing_completed_intervals_only():
    from datetime import datetime, timedelta
    from core.time_utils import IST

    start = datetime.now(IST).replace(hour=10, minute=0, second=0, microsecond=0)
    first = int(start.timestamp())
    rows = [
        {"timestamp": first, "complete": True},
        {"timestamp": int((start + timedelta(minutes=10)).timestamp()), "complete": True},
        {"timestamp": int((start + timedelta(minutes=15)).timestamp()), "complete": True},
    ]
    result = rolling._session_gap_diagnostics(rows, 300)
    assert result["observed_session_candles"] == 3
    assert result["missing_intervals"] == 1
    assert result["gap_samples"][0]["missing_intervals"] == 1


def test_readiness_requires_ema20_and_relative_volume20_as_scanner_prerequisites():
    from types import SimpleNamespace
    ready = SimpleNamespace(
        ema20=Decimal("100"), relative_volume20=Decimal("1.1"),
        atr14=Decimal("1.2"), vwap=Decimal("100.5"), adx14=Decimal("22.0"))
    assert rolling._required_indicators_available(ready) is True
    assert rolling._required_indicators_available(SimpleNamespace(
        ema20=None, relative_volume20=Decimal("1.1"), atr14=Decimal("1.2"),
        vwap=Decimal("100.5"), adx14=Decimal("22.0"))) is False
    assert rolling._required_indicators_available(SimpleNamespace(
        ema20=Decimal("100"), relative_volume20=None, atr14=Decimal("1.2"),
        vwap=Decimal("100.5"), adx14=Decimal("22.0"))) is False
    assert rolling._required_indicators_available(SimpleNamespace(
        ema20=Decimal("100"), relative_volume20=Decimal("1.1"), atr14=None,
        vwap=Decimal("100.5"), adx14=Decimal("22.0"))) is False


