from decimal import Decimal

import services.rolling_indicators as rolling
from services.strategy_engine import adx, atr, ema, relative_volume, vwap


def _candles(count, interval):
    base = 1_800_000_000 - (1_800_000_000 % 900)
    rows = []
    for index in range(count):
        close = Decimal("100") + Decimal(index) / Decimal("10")
        rows.append({
            "timestamp": base + index * interval,
            "open": str(close - Decimal("0.05")),
            "high": str(close + Decimal("0.30") + Decimal(index % 3) / Decimal("100")),
            "low": str(close - Decimal("0.25")),
            "close": str(close),
            "volume": str(1000 + index * 7),
            "complete": True,
        })
    return rows


def test_rolling_snapshot_matches_batch_indicator_calculations(monkeypatch):
    five = _candles(60, 300)
    fifteen = _candles(35, 900)
    monkeypatch.setattr(rolling, "_history_seed", lambda symbol: (([], []), None))

    result = rolling._calculate({
        "symbol": "NSE:TEST-EQ",
        "five": five,
        "fifteen": fifteen,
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
    five = _candles(60, 300)
    fifteen = _candles(35, 900)
    monkeypatch.setattr(rolling, "_history_seed", lambda symbol: (([], []), None))

    result = rolling._calculate({
        "symbol": "NSE:TEST-EQ",
        "five": five,
        "fifteen": fifteen,
        "generation": 8,
    })

    assert result["status"] == "WARMING"
    assert result["history_seed_status"] == "WAITING"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
