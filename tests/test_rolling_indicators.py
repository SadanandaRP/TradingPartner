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



def test_incremental_payload_preserves_session_rows_across_feed_generation():
    symbol = "NSE:RECONNECT-SESSION-EQ"
    first_five = _candles(2, 300, offset=40)
    first_fifteen = _candles(2, 900, offset=30)
    next_five = _candles(1, 300, offset=42)
    merged = rolling._merge_payloads(
        {"symbol": symbol, "five": tuple(first_five), "fifteen": tuple(first_fifteen),
         "generation": 10, "feed_generation": 4},
        {"symbol": symbol, "five": tuple(next_five), "fifteen": (),
         "generation": 1, "feed_generation": 5},
    )
    assert merged["feed_generation"] == 5
    assert len(merged["five"]) == 3
    assert len(merged["fifteen"]) == 2
    assert [row["timestamp"] for row in merged["five"]] == sorted(
        row["timestamp"] for row in merged["five"]
    )


def test_corrected_live_candle_rebuild_uses_all_published_session_rows(monkeypatch):
    historical_five = _candles(40, 300)
    historical_fifteen = _candles(30, 900)
    live_five = _candles(3, 300, offset=40)
    live_fifteen = _candles(2, 900, offset=30)
    symbol = "NSE:ROLLING-CORRECTION-EQ"
    monkeypatch.setattr(rolling, "_history_seed",
        lambda requested: ((historical_five, historical_fifteen), None))
    rolling._ROLLING_STATES.pop(symbol, None)
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    first = {"symbol": symbol, "five": tuple(live_five[:2]),
             "fifteen": tuple(live_fifteen), "generation": 1, "feed_generation": 9}
    rolling._LATEST_PAYLOADS[symbol] = rolling._merge_payloads(None, first)
    rolling._calculate(first)
    corrected = dict(live_five[0])
    corrected["close"] = str(Decimal(corrected["close"]) + Decimal("1.25"))
    corrected["high"] = str(max(Decimal(corrected["high"]), Decimal(corrected["close"])))
    update = {"symbol": symbol, "five": (corrected,), "fifteen": (),
              "generation": 2, "feed_generation": 9}
    rolling._LATEST_PAYLOADS[symbol] = rolling._merge_payloads(
        rolling._LATEST_PAYLOADS[symbol], update,
    )
    result = rolling._calculate(update)
    expected_five = [*historical_five, corrected, *live_five[1:2]]
    assert result["ema20"] == str(ema([Decimal(row["close"]) for row in expected_five], 20)[-1])
    assert result["atr14"] == str(atr(expected_five, 14)[-1])
    assert result["vwap"] == str(vwap(expected_five)[-1])
    assert result["relative_volume20"] == str(relative_volume(expected_five, 20)[-1])
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._ROLLING_STATES.pop(symbol, None)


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
    captured = {}
    monkeypatch.setattr(
        rolling, "_enqueue_payload",
        lambda payload: captured.setdefault("payload", dict(payload)) is not None,
    )
    rolling._STOP.clear()
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._HISTORY_SEEDS.pop(symbol, None)
    rolling._ROLLING_STATES.pop(symbol, None)
    try:
        assert rolling.notify_history_preload_complete(symbol) is True
        payload = captured["payload"]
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
        rolling._LATEST_PAYLOADS.pop(symbol, None)
        rolling._HISTORY_SEEDS.pop(symbol, None)
        rolling._ROLLING_STATES.pop(symbol, None)



def test_rolling_sync_diagnostics_compare_builder_and_processed_timestamps():
    symbol = "NSE:SYNC-DIAG-EQ"
    original = rolling._PUBLISH_DIAGNOSTICS.get(symbol)
    try:
        rolling._PUBLISH_DIAGNOSTICS[symbol] = {
            "feed_generation": 12,
            "builder_candle_generation": 7,
            "builder_latest_5m_timestamp": 1_800_000_000,
            "builder_latest_15m_timestamp": 1_800_000_900,
            "duplicate_update_count": 2,
            "corrected_update_count": 1,
            "last_published_at": 1.0,
        }
        processed = {
            "latest_5m_timestamp": 1_800_000_000,
            "latest_15m_timestamp": 1_800_000_900,
            "feed_generation": 12,
            "generation": 7,
        }
        result = rolling._symbol_sync_diagnostics(symbol, processed)
        assert result["rolling_sync_status"] == "SYNCED"
        assert result["duplicate_update_count"] == 2
        assert result["corrected_update_count"] == 1

        processed["latest_5m_timestamp"] -= 300
        result = rolling._symbol_sync_diagnostics(symbol, processed)
        assert result["rolling_sync_status"] == "LAGGING"

        processed["feed_generation"] = 11
        result = rolling._symbol_sync_diagnostics(symbol, processed)
        assert result["rolling_sync_status"] == "FEED_GENERATION_MISMATCH"
    finally:
        if original is None:
            rolling._PUBLISH_DIAGNOSTICS.pop(symbol, None)
        else:
            rolling._PUBLISH_DIAGNOSTICS[symbol] = original


def test_builder_generation_prevents_false_sync_for_same_timestamp_correction():
    symbol = "NSE:CORRECTION-SYNC-EQ"
    original = rolling._PUBLISH_DIAGNOSTICS.get(symbol)
    try:
        rolling._PUBLISH_DIAGNOSTICS[symbol] = {
            "feed_generation": 5,
            "builder_candle_generation": 22,
            "builder_latest_5m_timestamp": 1_800_000_000,
            "builder_latest_15m_timestamp": 1_800_000_900,
        }
        result = rolling._symbol_sync_diagnostics(symbol, {
            "status": "READY",
            "history_seed_status": "READY",
            "generation": 21,
            "feed_generation": 5,
            "latest_5m_timestamp": 1_800_000_000,
            "latest_15m_timestamp": 1_800_000_900,
        })
        assert result["rolling_sync_status"] == "PENDING_BUILDER_UPDATE"
    finally:
        if original is None:
            rolling._PUBLISH_DIAGNOSTICS.pop(symbol, None)
        else:
            rolling._PUBLISH_DIAGNOSTICS[symbol] = original


def test_publish_diagnostics_count_duplicate_and_corrected_candle_updates():
    symbol = "NSE:REPEATED-DIAG-EQ"
    original_latest = rolling._LATEST_PAYLOADS.get(symbol)
    original_pending = rolling._PENDING_PAYLOADS.get(symbol)
    original_diag = rolling._PUBLISH_DIAGNOSTICS.get(symbol)
    rolling._LATEST_PAYLOADS.pop(symbol, None)
    rolling._PENDING_PAYLOADS.pop(symbol, None)
    rolling._PUBLISH_DIAGNOSTICS.pop(symbol, None)
    stamp = 1_800_000_000
    first = {
        "symbol": symbol, "five": ({"timestamp": stamp, "close": "100", "complete": True},),
        "fifteen": (), "generation": 1, "feed_generation": 4, "published_at": 1.0,
    }
    second = {
        **first,
        "five": ({"timestamp": stamp, "close": "101", "complete": True},),
        "generation": 2, "published_at": 2.0,
    }
    try:
        rolling._record_published_updates(first)
        rolling._LATEST_PAYLOADS[symbol] = rolling._merge_payloads(None, first)
        rolling._record_published_updates(second)
        diagnostic = rolling._PUBLISH_DIAGNOSTICS[symbol]
        assert diagnostic["builder_latest_5m_timestamp"] == stamp
        assert diagnostic["duplicate_update_count"] == 1
        assert diagnostic["corrected_update_count"] == 1
    finally:
        for store, original in (
            (rolling._LATEST_PAYLOADS, original_latest),
            (rolling._PENDING_PAYLOADS, original_pending),
            (rolling._PUBLISH_DIAGNOSTICS, original_diag),
        ):
            if original is None:
                store.pop(symbol, None)
            else:
                store[symbol] = original


def test_session_prefix_requires_every_completed_bar_from_market_open():
    from datetime import datetime, timedelta
    from core.time_utils import IST
    start = datetime.now(IST).replace(hour=9, minute=15, second=0, microsecond=0)
    full = [
        {"timestamp": int((start + timedelta(minutes=5 * i)).timestamp()), "complete": True}
        for i in range(4)
    ]
    assert rolling._session_prefix_complete(full, 300, start.date()) is True
    assert rolling._session_prefix_complete(full[1:], 300, start.date()) is False
    assert rolling._session_prefix_complete([full[0], full[2], full[3]], 300, start.date()) is False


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



def test_history_seed_warmup_is_not_reported_as_synchronized():
    symbol = "NSE:SEED-WAIT-SYNC-EQ"
    original = rolling._PUBLISH_DIAGNOSTICS.get(symbol)
    try:
        rolling._PUBLISH_DIAGNOSTICS[symbol] = {
            "feed_generation": 3,
            "builder_latest_5m_timestamp": 1_800_000_000,
            "builder_latest_15m_timestamp": 1_800_000_900,
        }
        result = rolling._symbol_sync_diagnostics(symbol, {
            "status": "WARMING",
            "history_seed_status": "WAITING",
            "latest_5m_timestamp": 1_800_000_000,
            "latest_15m_timestamp": 1_800_000_900,
            "feed_generation": 3,
        })
        assert result["rolling_sync_status"] == "HISTORY_SEED_NOT_READY"
    finally:
        if original is None:
            rolling._PUBLISH_DIAGNOSTICS.pop(symbol, None)
        else:
            rolling._PUBLISH_DIAGNOSTICS[symbol] = original


def test_readiness_does_not_require_diagnostic_ema_or_per_bar_rvol():
    from types import SimpleNamespace
    assert rolling._required_indicators_available(SimpleNamespace(
        ema20=None, relative_volume20=None, atr14=Decimal("1.2"),
        vwap=Decimal("100.5"), adx14=Decimal("22.0"))) is True
    assert rolling._required_indicators_available(SimpleNamespace(
        ema20=Decimal("100"), relative_volume20=Decimal("1.1"),
        atr14=None, vwap=Decimal("100.5"), adx14=Decimal("22.0"))) is False
