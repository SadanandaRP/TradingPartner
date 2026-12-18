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
    assert result["history_seed_status"] == "WAITING"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_publish_returns_false_while_worker_is_stopped():
    rolling._STOP.set()
    try:
        assert rolling.publish_completed_candles("NSE:TEST-EQ", [], [], 1) is False
    finally:
        rolling._STOP.clear()


def test_publish_retains_newest_payload_when_queue_is_full():
    while True:
        try:
            rolling._QUEUE.get_nowait()
            rolling._QUEUE.task_done()
        except Exception:
            break
    rolling._PENDING_PAYLOADS.clear()
    rolling._QUEUED_SYMBOLS.clear()
    for index in range(rolling._QUEUE.maxsize):
        rolling._QUEUE.put_nowait(f"NSE:OLD-{index}")
    before = rolling.snapshot()["dropped"]
    payload = {
        "symbol": "NSE:NEW-EQ", "five": (), "fifteen": (),
        "generation": 999, "feed_generation": 1,
        "published_at": 1.0,
    }
    assert rolling._enqueue_payload(payload) is False
    assert rolling.snapshot()["dropped"] == before + 1
    # Existing queued work is never evicted; the new symbol remains pending
    # and the worker's queue-drain retry will schedule it when capacity frees.
    assert rolling._PENDING_PAYLOADS["NSE:NEW-EQ"] == payload
    assert rolling._QUEUE.get_nowait() == "NSE:OLD-0"
    rolling._QUEUE.task_done()
    rolling._PENDING_PAYLOADS.clear()
    rolling._QUEUED_SYMBOLS.clear()
    while True:
        try:
            rolling._QUEUE.get_nowait()
            rolling._QUEUE.task_done()
        except Exception:
            break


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



def test_incremental_completed_candle_updates_merge_both_timeframes():
    symbol = "NSE:INCREMENTAL-EQ"
    rolling._STOP.clear()
    rolling._PENDING_PAYLOADS.pop(symbol, None)
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._QUEUED_SYMBOLS.discard(symbol)
    while True:
        try:
            queued_symbol = rolling._QUEUE.get_nowait()
            rolling._QUEUE.task_done()
            rolling._QUEUED_SYMBOLS.discard(queued_symbol)
        except Exception:
            break

    five = _candles(1, 300)
    fifteen = _candles(1, 900)
    assert rolling.publish_completed_candle_updates(
        symbol, five_rows=five, generation=10, feed_generation=3,
    )
    assert rolling.publish_completed_candle_updates(
        symbol, fifteen_rows=fifteen, generation=11, feed_generation=3,
    )
    pending = rolling._PENDING_PAYLOADS[symbol]
    assert len(pending["five"]) == 1
    assert len(pending["fifteen"]) == 1
    assert pending["generation"] == 11
    assert rolling._LATEST_PAYLOADS[symbol]["five"] == pending["five"]
    assert rolling._LATEST_PAYLOADS[symbol]["fifteen"] == pending["fifteen"]

    rolling._PENDING_PAYLOADS.pop(symbol, None)
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._QUEUED_SYMBOLS.discard(symbol)
    while True:
        try:
            rolling._QUEUE.get_nowait()
            rolling._QUEUE.task_done()
        except Exception:
            break


def test_history_preload_queues_seed_calculation_without_live_candle(monkeypatch):
    symbol = "NSE:PRELOAD-SEED-EQ"
    five = _candles(40, 300)
    fifteen = _candles(30, 900)
    monkeypatch.setattr(rolling, "_history_seed", lambda requested: ((five, fifteen), None))
    rolling._STOP.clear()
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._PENDING_PAYLOADS.pop(symbol, None)
    rolling._QUEUED_SYMBOLS.discard(symbol)
    rolling._HISTORY_SEEDS.pop(symbol, None)
    rolling._ROLLING_STATES.pop(symbol, None)
    try:
        assert rolling.notify_history_preload_complete(symbol) is True
        payload = rolling._PENDING_PAYLOADS[symbol]
        assert payload["five"] == ()
        assert payload["fifteen"] == ()
        result = rolling._calculate(payload)
        assert result["ema20"] is not None
        assert result["atr14"] is not None
        assert result["vwap"] is not None
        assert result["relative_volume20"] is not None
        assert result["adx14"] is not None
        assert result["status"] == "WARMING"
        assert result["entry_authorized"] is False
        assert result["live_orders_enabled"] is False
    finally:
        rolling._PENDING_PAYLOADS.pop(symbol, None)
        rolling._LATEST_PAYLOADS.pop(symbol, None)
        rolling._QUEUED_SYMBOLS.discard(symbol)
        rolling._HISTORY_SEEDS.pop(symbol, None)
        rolling._ROLLING_STATES.pop(symbol, None)
        while True:
            try:
                queued = rolling._QUEUE.get_nowait()
                rolling._QUEUE.task_done()
                rolling._QUEUED_SYMBOLS.discard(queued)
            except Exception:
                break
