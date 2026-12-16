from decimal import Decimal

import services.rolling_indicators as rolling
from services.strategy_engine import adx, atr, ema, relative_volume, vwap


def _candles(count, interval, offset=0):
    base = 1_800_000_000 - (1_800_000_000 % 900)
    rows = []
    for index in range(count):
        close = Decimal("100") + Decimal(index) / Decimal("10")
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
    assert result["history_seed_status"] == "WAITING"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
