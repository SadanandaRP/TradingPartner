"""Mocked tests for the read-only FYERS streaming adapter."""
from datetime import datetime
import copy
from zoneinfo import ZoneInfo
import time
import pytest

from services import fyers_data_socket as stream
from services import market_data

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def reset_socket_lifecycle_events():
    # A prior shutdown test sets this process-wide event. Each test models an
    # independent socket lifecycle, so start from a running-capable state.
    stream._stopping.clear()
    stream._recovery_cancel.clear()
    with stream._LOCK:
        prior_volume_states = dict(stream._five_minute_volume_buckets)
        prior_session_volume_integrity = dict(stream._session_volume_counter_integrity)
        prior_connect_at = stream._socket_diagnostics.get("last_connect_at")
        prior_feed_gap_at = stream._socket_diagnostics.get("last_feed_gap_at")
        stream._five_minute_volume_buckets.clear()
        stream._session_volume_counter_integrity.clear()
        # Direct unit tests model an already-established feed unless a test
        # explicitly overrides this value to exercise uncertain coverage.
        stream._socket_diagnostics["last_connect_at"] = 0.0
        stream._socket_diagnostics["last_feed_gap_at"] = None
    yield
    stream._stopping.clear()
    stream._recovery_cancel.clear()
    with stream._LOCK:
        stream._five_minute_volume_buckets.clear()
        stream._five_minute_volume_buckets.update(prior_volume_states)
        stream._session_volume_counter_integrity.clear()
        stream._session_volume_counter_integrity.update(prior_session_volume_integrity)
        stream._socket_diagnostics["last_connect_at"] = prior_connect_at
        stream._socket_diagnostics["last_feed_gap_at"] = prior_feed_gap_at


def test_socket_volume_observation_calculation_handles_verified_partial_reset_and_index():
    verified = stream._socket_volume_observation_state(
        1000, 100, "2026-12-04", 1200, 161, "2026-12-04", 200, False,
    )
    assert verified[2] is False
    assert verified[3] == 200
    assert verified[4] is True

    partial = stream._socket_volume_observation_state(
        1000, 100, "2026-12-04", 1250, 161, "2026-12-04", 200, False,
    )
    assert partial[4] is False
    assert partial[6] is True

    reset = stream._socket_volume_observation_state(
        1200, 100, "2026-12-04", 50, 161, "2026-12-04", 10, False,
    )
    assert reset[2] is True
    assert reset[3] is None

    index = stream._socket_volume_observation_state(
        None, None, None, 0, 161, "2026-12-04", 0, True,
    )
    assert index[4] is False
    assert index[5] is False
    assert index[6] is False


def test_five_minute_volume_accepts_cumulative_deltas_across_one_minute_boundaries():
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    session = "2026-12-04"

    # The first observed trade in the new 5m bucket exactly matches its
    # cumulative delta from the preceding bucket, establishing the baseline.
    state = stream._socket_five_minute_volume_observation_state(
        None, 1000, bucket - 5, session,
        1050, bucket + 5, session, 50, False, False,
    )
    assert state["baseline_valid"] is True
    assert state["volume"] == 50

    # This next observation crosses a 1m boundary, but both observations are
    # inside the same 5m bucket. The full delta is attributable to this 5m bar.
    state = stream._socket_five_minute_volume_observation_state(
        state, 1050, bucket + 5, session,
        1150, bucket + 65, session, 50, False, False,
    )
    assert state["baseline_valid"] is True
    assert state["volume"] == 150
    assert state["reason"] == "VALIDATED_EXACT_5M_OPENING_DELTA"

    # A repeated quote for the same trade must not add volume or invalidate it.
    duplicate = stream._socket_five_minute_volume_observation_state(
        state, 1150, bucket + 65, session,
        1150, bucket + 65, session, 50, False, True,
    )
    assert duplicate["baseline_valid"] is True
    assert duplicate["volume"] == 150
    assert duplicate["duplicate_observation_count"] == 1


def test_five_minute_volume_rejects_ambiguous_opening_delta_and_quantity_mismatch():
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    session = "2026-12-04"

    ambiguous = stream._socket_five_minute_volume_observation_state(
        None, 1000, bucket - 5, session,
        1150, bucket + 5, session, 50, False, False,
    )
    assert ambiguous["baseline_valid"] is False
    assert ambiguous["integrity_invalidated"] is False
    assert ambiguous["reason"] == "FIVE_MINUTE_CROSS_BUCKET_DELTA_AMBIGUOUS"

    valid = stream._socket_five_minute_volume_observation_state(
        None, 1000, bucket - 5, session,
        1050, bucket + 5, session, 50, False, False,
    )
    mismatch = stream._socket_five_minute_volume_observation_state(
        valid, 1050, bucket + 5, session,
        1055, bucket + 65, session, 10, False, False,
    )
    assert mismatch["baseline_valid"] is False
    assert mismatch["integrity_invalidated"] is True
    assert mismatch["reason"] == "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"


def test_session_cumulative_volume_integrity_does_not_confuse_last_trade_qty_with_counter_reset():
    symbol = "NSE:RELIANCE-EQ"
    session = "2026-12-04"
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    with stream._LOCK:
        stream._last_day_volume[symbol] = 1000
        stream._last_volume_date[symbol] = session
        stream._last_volume_timestamp[symbol] = bucket - 5
        stream._session_volume_counter_integrity[symbol] = {
            "session_date": session, "valid": True, "reason": None,
        }

    # Quote sampling can observe a cumulative delta smaller than last_traded_qty.
    # That makes this 5m bucket's opening attribution ambiguous, but does not
    # establish that the monotonically increasing session counter reset.
    stream._update_candles_locked(symbol, 100.0, 1005, bucket + 5, 10)
    integrity = stream._session_volume_counter_integrity[symbol]
    assert integrity["valid"] is True
    assert integrity["reason"] is None
    bucket_state = stream._five_minute_volume_buckets[(symbol, bucket)]
    assert bucket_state["baseline_valid"] is False
    assert bucket_state["reason"] == "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"

    # A subsequent monotonic cumulative observation remains eligible for the
    # session total. A real decrease still invalidates it until next session.
    stream._update_candles_locked(symbol, 100.1, 1015, bucket + 10, 10)
    assert stream._session_volume_counter_integrity[symbol]["valid"] is True
    reset_stamp = bucket + 15
    stream._update_candles_locked(symbol, 100.2, 900, reset_stamp, 10)
    assert stream._session_volume_counter_integrity[symbol]["valid"] is False
    assert stream._session_volume_counter_integrity[symbol]["reason"] == "SESSION_VOLUME_COUNTER_RESET"


def test_intraday_cumulative_volume_reset_blocks_session_rvol_until_next_session():
    symbol = "NSE:RELIANCE-EQ"
    session = "2026-12-04"
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    with stream._LOCK:
        stream._last_day_volume[symbol] = 1000
        stream._last_volume_date[symbol] = session
        stream._last_volume_timestamp[symbol] = bucket - 5
        stream._session_volume_counter_integrity[symbol] = {
            "session_date": session, "valid": True, "reason": None,
        }

    # The counter falls mid-session. The current bucket is invalidated.
    stream._update_candles_locked(
        symbol, 100.0, 900, bucket + 5, 10,
    )
    reset_state = stream._five_minute_volume_buckets[(symbol, bucket)]
    assert reset_state["baseline_valid"] is False
    assert reset_state["session_cumulative_volume_valid"] is False
    assert reset_state["session_cumulative_volume_reason"] == "SESSION_VOLUME_COUNTER_RESET"

    # A later 5m bucket may have a clean local delta, but the session total
    # remains untrustworthy because the counter lost its earlier-session base.
    next_bucket = bucket + 300
    stream._update_candles_locked(
        symbol, 100.1, 910, next_bucket + 5, 10,
    )
    recovered_state = stream._five_minute_volume_buckets[(symbol, next_bucket)]
    assert recovered_state["baseline_valid"] is True
    assert recovered_state["session_cumulative_volume_valid"] is False

    # A new trading session starts a fresh cumulative counter.
    next_session_stamp = int(datetime(2026, 12, 7, 9, 15, 5, tzinfo=IST).timestamp())
    stream._update_candles_locked(
        symbol, 100.2, 50, next_session_stamp, 50,
    )
    new_session_state = stream._five_minute_volume_buckets[
        (symbol, next_session_stamp - (next_session_stamp % 300))
    ]
    assert new_session_state["session_cumulative_volume_valid"] is True

def test_partial_derived_buckets_are_not_counted_as_completed_symbols(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    stamp = int(datetime(2026, 12, 11, 9, 15, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 20 * 60)
    with stream._LOCK:
        old = {key: dict(rows) for key, rows in stream._candles.items()}
        stream._candles.clear()
        stream._candles[(symbol, 5)] = {
            stamp: {"timestamp": stamp, "complete": False, "ticks": 2}
        }
        stream._candles[(symbol, 15)] = {
            stamp: {"timestamp": stamp, "complete": False, "ticks": 2}
        }
    try:
        state = stream.snapshot()
        # Counts represent canonical Candle Store publications, not private
        # forming rows in the socket's 1m builder cache.
        assert state["local_5m_candle_symbols"] == 0
        assert state["local_15m_candle_symbols"] == 0
        assert state["local_5m_completed_symbols"] == 0
        assert state["local_15m_completed_symbols"] == 0
    finally:
        with stream._LOCK:
            stream._candles.clear()
            stream._candles.update(old)


def test_unknown_or_malformed_socket_messages_are_ignored():
    assert stream.handle_message({"type": "cn", "symbol": "NSE:RELIANCE-EQ"}) is False
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:NOT-SUBSCRIBED-EQ", "ltp": 100,
        "last_traded_time": int(time.time()),
    }) is False
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 0,
        "last_traded_time": int(time.time()),
    }) is False


def test_scanner_uses_fresh_socket_quotes_without_rest_depth_calls(monkeypatch):
    now = int(time.time())
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: (_ for _ in ()).throw(
        AssertionError("REST quotes should not be called when all socket symbols are fresh")
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda symbol: (_ for _ in ()).throw(
        AssertionError("REST depth is reserved for final entry validation")
    ))

    def quote_snapshot(symbol, max_age_seconds=15.0):
        return {
            "symbol": symbol, "ltp": 100.0, "bid": 99.98, "ask": 100.02,
            "volume": 10000, "last_trade_timestamp": now,
            "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
        }

    from services import quote_snapshot_store
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        "NSE:RELIANCE-EQ": quote_snapshot("NSE:RELIANCE-EQ")
    })
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert len(rows) == 1
    assert rows[0]["source"] == "FYERS_QUOTE_SNAPSHOT_STORE"
    assert rows[0]["upstream_source"] == "FYERS_DATA_SOCKET"
    assert rows[0]["quote_valid"] is True
    assert rows[0]["depth_valid"] is False
    assert rows[0]["entry_eligible"] is True
    assert rows[0]["entry_rejection_reasons"] == []


def test_rest_rate_limit_applies_retry_after_backoff(monkeypatch):
    import pytest
    from services import market_data as md

    monkeypatch.setattr(md.time, "time", lambda: 1000.0)
    with md._REST_COOLDOWN_LOCK:
        md._REST_COOLDOWN_UNTIL = 0.0
    md.record_fyers_rate_limit({"code": 429, "message": "Too Many Requests", "retry_after": 25})
    with pytest.raises(md.MarketDataUnavailable, match="paused"):
        md.assert_fyers_rest_available()
    with md._REST_COOLDOWN_LOCK:
        md._REST_COOLDOWN_UNTIL = 0.0


def test_stale_socket_quote_uses_rest_recovery(monkeypatch):
    now = int(time.time())
    from services import quote_snapshot_store
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        "NSE:RELIANCE-EQ": {
            "symbol": "NSE:RELIANCE-EQ", "fyers_symbol": "NSE:RELIANCE-EQ",
            "ltp": 100.0, "bid": 99.98, "ask": 100.02, "volume": 10000,
            "last_trade_timestamp": now - 120, "received_at": time.time(),
            "source": "FYERS_DATA_SOCKET",
        }
    })
    calls = []
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: calls.append(symbols) or [])
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert calls == [["NSE:RELIANCE-EQ"]]
    assert rows[0]["source"] == "FYERS_REST_FALLBACK_UNAVAILABLE"
    assert rows[0]["entry_eligible"] is False


def test_mixed_stream_coverage_rest_recovers_only_missing_symbol(monkeypatch):
    now = int(time.time())
    def quote_snapshot(symbol):
        return {
            "symbol": symbol, "fyers_symbol": symbol, "ltp": 100.0,
            "bid": 99.98, "ask": 100.02, "volume": 10000,
            "last_trade_timestamp": now, "received_at": time.time(),
            "source": "FYERS_DATA_SOCKET",
        }
    calls = []
    from services import quote_snapshot_store
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        "NSE:RELIANCE-EQ": quote_snapshot("NSE:RELIANCE-EQ")
    })
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: (
        calls.append(list(symbols or [])) or [{
            "symbol": "INFY", "fyers_symbol": "NSE:INFY-EQ",
            "entry_rejection_reasons": [], "quality_reasons": [],
        }]
    ))
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda symbol: (_ for _ in ()).throw(
        market_data.MarketDataUnavailable("mock depth unavailable")
    ))
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE", "INFY"])
    assert calls == [["NSE:INFY-EQ"]]
    assert rows[0]["source"] == "FYERS_QUOTE_SNAPSHOT_STORE"
    assert rows[0]["upstream_source"] == "FYERS_DATA_SOCKET"
    assert rows[1]["fyers_symbol"] == "NSE:INFY-EQ"
    assert rows[1]["depth_valid"] is False


def test_socket_shutdown_is_bounded_when_fyers_sdk_close_blocks(monkeypatch):
    import threading
    import time

    close_started = threading.Event()
    release_close = threading.Event()
    worker_release = threading.Event()

    class BlockingSocket:
        def close_connection(self):
            close_started.set()
            release_close.wait(timeout=5)

    worker = threading.Thread(
        target=worker_release.wait,
        kwargs={"timeout": 5},
        name="test-fyers-worker",
        daemon=True,
    )
    worker.start()
    with stream._LOCK:
        stream._socket = BlockingSocket()
        stream._thread = worker

    started = time.monotonic()
    stream.stop_fyers_data_socket()
    elapsed = time.monotonic() - started

    assert close_started.wait(timeout=0.2)
    assert elapsed < 2.5
    assert stream.snapshot()["status"] == "STOPPED"

    # Release test doubles promptly; production shutdown never waits on these.
    release_close.set()
    worker_release.set()
    worker.join(timeout=0.5)


def test_socket_shutdown_does_not_wait_for_data_lock(monkeypatch):
    import threading
    import time

    lock_held = threading.Event()
    release_lock = threading.Event()

    def hold_data_lock():
        with stream._LOCK:
            lock_held.set()
            release_lock.wait(timeout=3)

    holder = threading.Thread(target=hold_data_lock, daemon=True)
    holder.start()
    assert lock_held.wait(timeout=0.5)

    class BlockingSocket:
        def close_connection(self):
            time.sleep(2)

    # Assign references without acquiring the deliberately-held data lock.
    stream._socket = BlockingSocket()
    stream._thread = None
    started = time.monotonic()
    result = stream.stop_fyers_data_socket()
    elapsed = time.monotonic() - started

    assert elapsed < 0.25
    # A worker may still be unwinding; both states are valid after bounded shutdown.
    assert result["status"] in {"STOPPING", "STOPPED"}
    assert stream._state["status"] == "STOPPED"

    release_lock.set()
    holder.join(timeout=0.5)


def test_socket_recovery_does_not_bulk_backfill_rest_history(monkeypatch):
    from services import fyers_history

    def forbidden_history(*args, **kwargs):
        raise AssertionError("socket recovery must not fan out REST history requests")

    monkeypatch.setattr(fyers_history, "fetch_history", forbidden_history)
    stream._recovery_cancel.clear()
    with stream._LOCK:
        stream._state.update(
            status="BOOTSTRAPPING", connected=True, recovery_required=True,
            reconnect_gap_detected=True, last_error=None,
        )
    stream._recover_history_after_connect()
    state = stream.snapshot()
    assert state["status"] == "DEGRADED"
    assert state["connected"] is True
    assert state["recovery_required"] is True
    # A reconnect gap remains visible; it is not silently declared repaired.
    assert state["reconnect_gap_detected"] is True


def test_depth_update_is_normalized_as_live_five_level_book(monkeypatch):
    now = 1796618494.0
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._depth_quotes.clear()
        stream._state["connected"] = True
        stream._state["recovery_required"] = False

    message = {
        "type": "dp", "symbol": "NSE:RELIANCE-EQ",
        "bid_price1": 1322.65, "bid_price2": 1322.60,
        "bid_price3": 1322.55, "bid_price4": 1322.50, "bid_price5": 1322.45,
        "ask_price1": 1322.70, "ask_price2": 1322.75,
        "ask_price3": 1322.80, "ask_price4": 1322.85, "ask_price5": 1322.90,
        "bid_size1": 100, "bid_size2": 200, "bid_size3": 300,
        "bid_size4": 400, "bid_size5": 500,
        "ask_size1": 110, "ask_size2": 210, "ask_size3": 310,
        "ask_size4": 410, "ask_size5": 510,
        "bid_order1": 2, "ask_order1": 3,
    }
    assert stream.handle_message(message) is True
    depth = stream.depth_snapshot("NSE:RELIANCE-EQ")
    assert depth["valid"] is True
    assert depth["bid"] == 1322.65
    assert depth["ask"] == 1322.70
    assert len(depth["bids"]) == 5
    assert len(depth["asks"]) == 5
    assert depth["bids"][0]["size"] == 100
    assert depth["asks"][0]["orders"] == 3
    assert depth["source"] == "FYERS_DEPTH_SOCKET"


def test_depth_update_rejects_invalid_crossed_or_empty_top_of_book(monkeypatch):
    monkeypatch.setattr(stream.time, "time", lambda: 1796618494.0)
    with stream._LOCK:
        stream._depth_quotes.clear()
        stream._state["connected"] = True
        stream._state["recovery_required"] = False
    message = {
        "type": "dp", "symbol": "NSE:RELIANCE-EQ",
        "bid_price1": 100.1, "ask_price1": 100.0,
        "bid_size1": 10, "ask_size1": 10,
    }
    assert stream.handle_message(message) is True
    assert stream.depth_snapshot("NSE:RELIANCE-EQ")["valid"] is False


def test_socket_trace_exposes_rejected_tick_reason_and_does_not_count_empty_cache_keys(monkeypatch):
    stamp = int(datetime(2026, 12, 8, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 2)
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._candle_trace.update(
            messages_by_type={}, accepted_ticks=0, rejected_ticks=0,
            rejections_by_reason={}, bars_created=0, last_event_at=None, symbols={}
        )
        stream._state.update(connected=True, recovery_required=False)
        # Empty cache entries must not inflate the summary counts.
        stream._candles[("NSE:RELIANCE-EQ", 5)] = {}
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100,
        "vol_traded_today": 1000,
    }) is False
    state = stream.snapshot()
    assert state["local_5m_candle_symbols"] == 0
    assert state["local_5m_completed_symbols"] == 0
    assert state["candle_diagnostics"]["rejected_ticks"] == 1
    assert state["candle_diagnostics"]["rejections_by_reason"]["MISSING_OR_INVALID_LAST_TRADE_TIME"] == 1
    assert state["symbol_health"]["NSE:RELIANCE-EQ"]["candle_trace"]["last_reason"] == "MISSING_OR_INVALID_LAST_TRADE_TIME"


def test_socket_trace_distinguishes_forming_from_completed_local_bars(monkeypatch):
    stamp = int(datetime(2026, 12, 8, 12, 0, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 2)
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_volume_timestamp.clear()
        stream._last_trade_timestamp.clear()
        stream._candle_trace.update(
            messages_by_type={}, accepted_ticks=0, rejected_ticks=0,
            rejections_by_reason={}, bars_created=0, last_event_at=None, symbols={}
        )
        stream._state.update(connected=True, recovery_required=False)
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100,
        "last_traded_time": stamp, "vol_traded_today": 1000,
    }) is True
    state = stream.snapshot()
    health = state["symbol_health"]["NSE:RELIANCE-EQ"]
    with stream._LOCK:
        minute_rows = stream._candles[("NSE:RELIANCE-EQ", 1)]
        assert len(minute_rows) == 1
        assert next(iter(minute_rows.values()))["complete"] is False
        assert ("NSE:RELIANCE-EQ", 5) not in stream._candles
        assert ("NSE:RELIANCE-EQ", 15) not in stream._candles
    assert health["candle_trace"]["last_event"] == "accepted"
    assert state["local_5m_candle_symbols"] == 0
    assert state["local_5m_completed_symbols"] == 0
    assert state["candle_diagnostics"]["accepted_ticks"] == 1
    assert state["candle_diagnostics"]["bars_created"] == 1


def test_repeated_socket_updates_are_not_labelled_as_unique_trades(monkeypatch):
    stamp = int(datetime(2026, 12, 9, 12, 0, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._candles.pop(("NSE:RELIANCE-EQ", 1), None)
        stream._last_trade_timestamp.pop("NSE:RELIANCE-EQ", None)
    message = {
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
        "last_traded_time": stamp, "vol_traded_today": 1000,
        "last_traded_qty": 10,
    }
    assert stream.handle_message(message) is True
    assert stream.handle_message(message) is True
    with stream._LOCK:
        bar = dict(stream._candles[("NSE:RELIANCE-EQ", 1)][stamp - stamp % 60])
    assert bar["ticks"] == 2
    assert bar["update_count"] == 2
    assert bar["count_semantics"] == "ACCEPTED_SOCKET_UPDATES_NOT_UNIQUE_TRADES"


def test_feed_gap_inside_minute_invalidates_minute_coverage(monkeypatch):
    start = int(datetime(2026, 12, 9, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: start + 75)
    with stream._LOCK:
        stream._socket_diagnostics["last_connect_at"] = start - 10
        stream._socket_diagnostics["last_feed_gap_at"] = start + 30
        stream._candles.pop(("NSE:RELIANCE-EQ", 1), None)
    stream._update_candles(
        "NSE:RELIANCE-EQ", 100.0, 1000, start + 45, 10,
        timestamp_source="EXCHANGE_LAST_TRADE_TIME",
    )
    with stream._LOCK:
        bar = dict(stream._candles[("NSE:RELIANCE-EQ", 1)][start])
    assert bar["minute_coverage_valid"] is False
    assert bar["minute_coverage_reason"] == "FEED_GAP_DURING_MINUTE"
    assert bar["complete"] is False


@pytest.mark.parametrize("offset,reason", [
    (10, "FUTURE_INDEX_EXCHANGE_FEED_TIME"),
    (-61, "STALE_INDEX_EXCHANGE_FEED_TIME"),
])
def test_index_feed_rejects_future_and_stale_exchange_timestamps(monkeypatch, offset, reason):
    now = int(datetime(2026, 12, 9, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._quotes.pop("NSE:NIFTY50-INDEX", None)
        stream._last_observation_timestamp.pop("NSE:NIFTY50-INDEX", None)
        stream._state.update(connected=True, recovery_required=False)
    assert stream.handle_message({
        "type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 25000,
        "exch_feed_time": now + offset,
    }) is False
    assert stream.quote_snapshot("NSE:NIFTY50-INDEX") is None
    assert stream.snapshot()["candle_diagnostics"]["rejections_by_reason"][reason] == 1


def test_index_feed_rejects_out_of_order_exchange_observations(monkeypatch):
    now = int(datetime(2026, 12, 9, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._quotes.pop("NSE:NIFTY50-INDEX", None)
        stream._candles.pop(("NSE:NIFTY50-INDEX", 5), None)
        stream._last_observation_timestamp.pop("NSE:NIFTY50-INDEX", None)
        stream._state.update(connected=True, recovery_required=False)
    assert stream.handle_message({
        "type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 25000,
        "exch_feed_time": now,
    }) is True
    assert stream.handle_message({
        "type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 24900,
        "exch_feed_time": now - 1,
    }) is False
    assert stream.quote_snapshot("NSE:NIFTY50-INDEX")["ltp"] == 25000
    assert stream.snapshot()["candle_diagnostics"]["rejections_by_reason"]["OUT_OF_ORDER_INDEX_OBSERVATION"] == 1


def test_bulk_subscription_failure_falls_back_per_symbol_and_records_call_status():
    class FakeSocket:
        def __init__(self):
            self.calls = []
        def subscribe(self, *, symbols, data_type):
            self.calls.append((tuple(symbols), data_type))
            if len(symbols) > 1:
                raise RuntimeError("bulk rejected")

    fake = FakeSocket()
    monkeypatch_diag = {
        "subscription_requests": {},
        "symbol_subscriptions": {},
        "symbol_callbacks": {},
    }
    original = stream._socket_diagnostics
    stream._socket_diagnostics = {**original, **monkeypatch_diag}
    try:
        stream._subscribe_feed_symbols(fake, ("NSE:AAA-EQ", "NSE:BBB-EQ"), "SymbolUpdate")
        assert fake.calls[0] == (("NSE:AAA-EQ", "NSE:BBB-EQ"), "SymbolUpdate")
        assert fake.calls[1:] == [
            (("NSE:AAA-EQ",), "SymbolUpdate"),
            (("NSE:BBB-EQ",), "SymbolUpdate"),
        ]
        rows = stream._socket_diagnostics["symbol_subscriptions"]
        assert rows["SymbolUpdate:NSE:AAA-EQ"]["status"] == "CALL_RETURNED"
        assert rows["SymbolUpdate:NSE:AAA-EQ"]["method"] == "INDIVIDUAL_FALLBACK"
        assert rows["SymbolUpdate:NSE:BBB-EQ"]["status"] == "CALL_RETURNED"
        assert stream._socket_diagnostics["subscription_requests"]["SymbolUpdate"] == 2
    finally:
        stream._socket_diagnostics = original


def test_individual_subscription_failures_are_isolated():
    class FakeSocket:
        def subscribe(self, *, symbols, data_type):
            if len(symbols) > 1:
                raise RuntimeError("bulk subscription unavailable")
            if symbols == ["NSE:BAD-EQ"]:
                raise ValueError("bad symbol")
    original = stream._socket_diagnostics
    stream._socket_diagnostics = {
        **original, "subscription_requests": {},
        "symbol_subscriptions": {}, "symbol_callbacks": {},
    }
    try:
        stream._subscribe_feed_symbols(
            FakeSocket(), ("NSE:GOOD-EQ", "NSE:BAD-EQ"), "SymbolUpdate"
        )
        rows = stream._socket_diagnostics["symbol_subscriptions"]
        assert rows["SymbolUpdate:NSE:GOOD-EQ"]["status"] == "CALL_RETURNED"
        assert rows["SymbolUpdate:NSE:BAD-EQ"]["status"] == "CALL_FAILED"
        assert rows["SymbolUpdate:NSE:BAD-EQ"]["error_type"] == "ValueError"
    finally:
        stream._socket_diagnostics = original


def test_socket_message_callback_records_latency_without_retaining_payload(monkeypatch):
    monkeypatch.setattr(stream, "_socket_diagnostics", {
        "raw_messages_received": 0, "callback_errors": 0,
        "callback_duration_ms_last": None, "callback_duration_ms_max": 0.0,
        "reconnect_count": 0, "last_disconnect_at": None,
        "last_connect_at": None, "last_reconnect_duration_seconds": None,
        "subscription_requests": {},
        "subscription_acknowledgement": "NOT_EXPOSED_BY_SDK_CALLBACK",
    })
    monkeypatch.setattr(stream, "_CALLBACK_DIAGNOSTICS", {
        "raw_messages_received": 0, "callback_errors": 0,
        "callback_duration_ms_last": None, "callback_duration_ms_max": 0.0,
        "symbol_callbacks": {},
    })
    stream._stopping.clear()
    stream._pipeline_stop.clear()
    stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ", "sensitive": "never-store"})

    diagnostics = stream.snapshot()["socket_diagnostics"]
    assert diagnostics["raw_messages_received"] == 1
    # Message processing is deliberately deferred to the FIFO worker; callback
    # errors describe enqueue failures, not downstream handler exceptions.
    assert diagnostics["callback_errors"] == 0
    # This enqueue-only callback records bounded counts, not duration or raw payloads.
    assert stream._CALLBACK_DIAGNOSTICS["symbol_callbacks"]["NSE:RELIANCE-EQ"]["count"] == 1
    assert "sensitive" not in str(diagnostics)


def test_socket_disconnect_is_counted_once_and_reconnect_gap_survives_transport_recovery(monkeypatch):
    monkeypatch.setattr(stream, "_socket_diagnostics", {
        "raw_messages_received": 0, "callback_errors": 0,
        "callback_duration_ms_last": None, "callback_duration_ms_max": 0.0,
        "reconnect_count": 0, "last_disconnect_at": None,
        "last_connect_at": None, "last_reconnect_duration_seconds": None,
        "subscription_requests": {},
        "subscription_acknowledgement": "NOT_EXPOSED_BY_SDK_CALLBACK",
    })
    monkeypatch.setattr(stream.time, "time", lambda: 1000.0)
    monkeypatch.setattr(stream, "_recovery_cancel",
        type("RecoveryFlag", (), {"is_set": lambda self: False, "clear": lambda self: None})())
    with stream._LOCK:
        stream._state.update(connected=True, status="CONNECTED",
                             recovery_required=False, reconnect_gap_detected=False)
    stream._on_error(RuntimeError("provider error"))
    stream._on_close(None)
    assert stream.snapshot()["socket_diagnostics"]["reconnect_count"] == 1

    with stream._LOCK:
        stream._state.update(connected=True, status="BOOTSTRAPPING",
                             recovery_required=True, reconnect_gap_detected=True)
    monkeypatch.setattr("routers.api.start_automatic_data_feed_quality_check",
                        lambda: {"status": "RUNNING"})
    stream._recover_history_after_connect()
    snapshot = stream.snapshot()
    assert snapshot["connected"] is True
    # Transport reconnection does not clear the integrity latch. A new
    # feed generation is required before recovery can be considered complete.
    assert snapshot["recovery_required"] is True
    assert snapshot["reconnect_gap_detected"] is True
    assert snapshot["socket_diagnostics"]["reconnect_count"] == 1


def test_sdk_connect_without_reconnect_gap_does_not_reset_candle_generation():
    symbol = "NSE:RELIANCE-EQ"
    row = {"timestamp": 100}
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {100: row}
        stream._state.update(
            connected=False, recovery_required=True,
            reconnect_gap_detected=False, feed_generation=4,
        )

    assert stream._begin_reconnect_generation_if_needed() is False

    with stream._LOCK:
        assert stream._candles[(symbol, 1)][100] is row
        assert stream._state["feed_generation"] == 4


def test_socket_builds_candles_in_memory_without_persistence_hooks(monkeypatch):
    stamp = int(datetime(2026, 12, 9, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 61)
    with stream._LOCK:
        stream._quotes.pop("NSE:NIFTY50-INDEX", None)
        for minutes in (1, 5, 15):
            stream._candles.pop(("NSE:NIFTY50-INDEX", minutes), None)
        stream._last_observation_timestamp.pop("NSE:NIFTY50-INDEX", None)
        stream._state.update(connected=True, recovery_required=False)
    assert not hasattr(stream, "save_completed_candles")
    assert not hasattr(stream, "_persisted_candle_fingerprints")
    message = {
        "type": "if", "symbol": "NSE:NIFTY50-INDEX",
        "ltp": 25000.0, "exch_feed_time": stamp + 1,
    }
    assert stream.handle_message(message) is True
    with stream._LOCK:
        bar = stream._candles[("NSE:NIFTY50-INDEX", 1)][stamp]
        assert bar["close"] == 25000.0
        assert bar["ticks"] == 1


def test_sdk_error_does_not_mark_live_transport_disconnected_or_clear_market_data(monkeypatch):
    now = 1796618494.0
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._quotes["NSE:RELIANCE-EQ"] = {
            "symbol": "NSE:RELIANCE-EQ", "ltp": 100, "received_at": now - 1,
        }
        stream._depth_quotes["NSE:RELIANCE-EQ"] = {
            "symbol": "NSE:RELIANCE-EQ", "received_at": now - 1, "valid": True,
        }
        stream._state.update(
            connected=True, recovery_required=False,
            reconnect_gap_detected=False, status="CONNECTED", feed_generation=7,
        )

    stream._on_error(RuntimeError("subscription warning"))

    state = stream.connection_snapshot()
    assert state["connected"] is True
    assert state["status"] == "CONNECTED"
    assert state["recovery_required"] is False
    assert state["reconnect_gap_detected"] is False
    assert state["feed_generation"] == 7
    assert stream.quote_snapshot("NSE:RELIANCE-EQ") is not None
    assert stream.depth_snapshot("NSE:RELIANCE-EQ") is not None


def test_reconnect_invalidates_old_quote_and_depth_even_inside_freshness_ttl(monkeypatch):
    now = 1796618494.0
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._quotes["NSE:RELIANCE-EQ"] = {
            "symbol": "NSE:RELIANCE-EQ", "ltp": 100, "received_at": now - 1,
        }
        stream._depth_quotes["NSE:RELIANCE-EQ"] = {
            "symbol": "NSE:RELIANCE-EQ", "received_at": now - 1, "valid": True,
        }
        stream._state.update(connected=True, recovery_required=False, status="CONNECTED")
    # A provider error callback alone is not proof that the websocket closed.
    stream._on_error(RuntimeError("subscription warning"))
    assert stream.quote_snapshot("NSE:RELIANCE-EQ") is not None
    assert stream.depth_snapshot("NSE:RELIANCE-EQ") is not None
    assert stream.connection_snapshot()["connected"] is True

    # The explicit close callback is the transport boundary: old snapshots
    # are invalidated and the reconnect integrity latch remains fail-closed.
    stream._on_close(None)
    assert stream.quote_snapshot("NSE:RELIANCE-EQ") is None
    assert stream.depth_snapshot("NSE:RELIANCE-EQ") is None
    state = stream.connection_snapshot()
    assert state["connected"] is False
    assert state["recovery_required"] is True
    assert state["reconnect_gap_detected"] is True


def test_resumed_socket_messages_schedule_fresh_generation_recovery(monkeypatch):
    monkeypatch.setattr(stream, "_state", dict(stream._state))
    monkeypatch.setattr(stream, "_socket_diagnostics", dict(stream._socket_diagnostics))
    monkeypatch.setattr(stream, "_quotes", {})
    monkeypatch.setattr(stream, "_depth_quotes", {})
    monkeypatch.setattr(stream, "_last_day_volume", {})
    monkeypatch.setattr(stream, "_last_volume_date", {})
    monkeypatch.setattr(stream, "_last_volume_timestamp", {})
    monkeypatch.setattr(stream, "_last_trade_timestamp", {})
    monkeypatch.setattr(stream, "_last_observation_timestamp", {})
    fake_socket = object()
    monkeypatch.setattr(stream, "_socket", fake_socket)
    scheduled = []
    monkeypatch.setattr(stream, "_schedule_post_connect_setup", lambda socket: scheduled.append(socket))
    stream._stopping.clear()
    stream._pipeline_stop.clear()
    with stream._LOCK:
        stream._state.update(
            connected=True, status="CONNECTED",
            recovery_required=False, reconnect_gap_detected=False,
        )

    try:
        stream._on_close(None)
        closed = stream.connection_snapshot()
        assert closed["connected"] is False
        assert closed["recovery_required"] is True
        assert closed["reconnect_gap_detected"] is True

        # SDK-managed reconnect can resume messages without on_connect. The
        # callback records liveness and schedules recovery; it does not clear
        # the gap or perform reset/subscription work itself.
        stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ"})

        resumed = stream.connection_snapshot()
        assert resumed["connected"] is True
        assert resumed["status"] == "DEGRADED"
        assert resumed["recovery_required"] is True
        assert resumed["reconnect_gap_detected"] is True
        assert scheduled == [fake_socket]
        assert stream._state["last_transport_callback_at"] is not None
    finally:
        stream._clear_message_queue()


def test_post_connect_setup_clears_reconnect_gap_only_after_fresh_generation(monkeypatch):
    monkeypatch.setattr(stream, "_state", dict(stream._state))
    monkeypatch.setattr(stream, "_CALLBACK_DIAGNOSTICS", {**stream._CALLBACK_DIAGNOSTICS, "symbol_callbacks": dict(stream._CALLBACK_DIAGNOSTICS.get("symbol_callbacks") or {})})
    monkeypatch.setattr(stream, "_socket_diagnostics", dict(stream._socket_diagnostics))
    monkeypatch.setattr(stream, "_quotes", {})
    monkeypatch.setattr(stream, "_depth_quotes", {})
    monkeypatch.setattr(stream, "_last_day_volume", {})
    monkeypatch.setattr(stream, "_last_volume_date", {})
    monkeypatch.setattr(stream, "_last_volume_timestamp", {})
    monkeypatch.setattr(stream, "_last_trade_timestamp", {})
    monkeypatch.setattr(stream, "_last_observation_timestamp", {})
    fake_socket = object()
    monkeypatch.setattr(stream, "_socket", fake_socket)
    calls = []
    def begin_generation():
        calls.append("generation")
        with stream._LOCK:
            stream._state.update(reconnect_gap_detected=False, recovery_required=True)
        return True
    def subscribe(socket, symbols, data_type):
        assert socket is fake_socket
        calls.append(data_type)
    def recover():
        calls.append("recovery")
        with stream._LOCK:
            stream._state.update(status="CONNECTED", connected=True,
                                 reconnect_gap_detected=False, recovery_required=False)
    monkeypatch.setattr(stream, "_begin_reconnect_generation_if_needed", begin_generation)
    monkeypatch.setattr(stream, "_subscribe_feed_symbols", subscribe)
    monkeypatch.setattr(stream, "_recover_history_after_connect", recover)
    stream._stopping.clear()
    with stream._LOCK:
        stream._state.update(connected=True, reconnect_gap_detected=True, recovery_required=True)
    assert stream._post_connect_setup(fake_socket) is True
    state = stream.connection_snapshot()
    assert calls == ["generation", "SymbolUpdate", "DepthUpdate", "recovery"]
    assert state["connected"] is True
    assert state["reconnect_gap_detected"] is False
    assert state["recovery_required"] is False


def test_derived_candle_diagnostic_reports_exact_missing_minute_intervals(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 301
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 101, "low": 99, "close": 100,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in (0, 1, 3, 4)
        }
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)
    assert diagnostic["status"] == "BLOCKED"
    assert diagnostic["reason"] == "MISSING_1M_INTERVALS"
    assert diagnostic["expected_source_count"] == 5
    assert diagnostic["observed_source_count"] == 4
    assert diagnostic["missing_source_timestamps"] == [base + 120]
    assert diagnostic["observed_source_timestamps"] == [base, base + 60, base + 180, base + 240]
    assert diagnostic["completed_source_timestamps"] == [base, base + 60, base + 180, base + 240]


def test_derived_diagnostic_separates_unconfirmed_present_source_from_missing(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 300
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 101, "low": 99, "close": 100,
                "volume": 10, "ticks": 1,
                "complete": offset != 1,
                "minute_coverage_valid": offset != 1,
                "minute_coverage_reason": (
                    "SOCKET_CONNECTED_AFTER_MINUTE_START_OR_UNKNOWN"
                    if offset == 1 else "SOCKET_CONNECTED_BEFORE_MINUTE_START"
                ),
                "source": "FYERS_SOCKET_1M",
            }
            for offset in range(5) if offset != 0
        }
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)
    assert diagnostic["status"] == "BLOCKED"
    assert diagnostic["reason"] == "MISSING_AND_UNCONFIRMED_1M_SOURCES"
    assert diagnostic["observed_source_timestamps"] == [base + 120, base + 180, base + 240]
    assert diagnostic["missing_source_timestamps"] == [base]
    assert diagnostic["unconfirmed_source_timestamps"] == [base + 60]
    assert diagnostic["unconfirmed_source_diagnostics"] == [{
        "timestamp": base + 60,
        "reason": "SOCKET_CONNECTED_AFTER_MINUTE_START_OR_UNKNOWN",
    }]

def test_open_5m_bucket_separates_missing_completed_minutes_from_forming_minute(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 241  # 4 minutes into the 5-minute bucket; minute 5 is still forming.
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 101, "low": 99, "close": 100,
                "volume": 10, "ticks": 1, "complete": True,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in (2, 3, 4)
        }
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)
    assert diagnostic["status"] == "WAITING"
    assert diagnostic["reason"] == "WAITING_FOR_5M_BUCKET_CLOSE"
    assert diagnostic["expected_source_count"] == 5
    assert diagnostic["observed_source_count"] == 2
    assert diagnostic["missing_source_timestamps"] == [base, base + 60]
    assert diagnostic["forming_source_timestamps"] == [base + 240]
    assert diagnostic["pending_source_timestamps"] == [base + 240]
    # Count the contiguous completed suffix (minutes 3-4); earlier missing
    # intervals remain separately visible and block aggregation.
    assert diagnostic["consecutive_completed_source_count"] == 2


def test_open_5m_bucket_does_not_mark_current_minute_missing(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 241
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 101, "low": 99, "close": 100,
                "volume": 10, "ticks": 1, "complete": True,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in range(4)
        }
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)
    assert diagnostic["observed_source_count"] == 4
    assert diagnostic["missing_source_timestamps"] == []
    assert diagnostic["forming_source_timestamps"] == []  # No tick observed in minute 5.
    assert diagnostic["pending_source_timestamps"] == [base + 240]

def test_depth_updates_do_not_overwrite_trade_candle_trace(monkeypatch):
    stamp = int(datetime(2026, 12, 8, 12, 0, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_volume_timestamp.clear()
        stream._last_trade_timestamp.clear()
        stream._candle_trace.update(
            messages_by_type={}, accepted_ticks=0, rejected_ticks=0,
            rejections_by_reason={}, bars_created=0, last_event_at=None, symbols={}
        )
        stream._state.update(connected=True, recovery_required=False)
    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100,
        "last_traded_time": stamp, "vol_traded_today": 1000,
    }) is True
    before = stream.snapshot()["symbol_health"]["NSE:RELIANCE-EQ"]["candle_trace"]
    assert before["last_event"] == "accepted"
    assert stream.handle_message({
        "type": "dp", "symbol": "NSE:RELIANCE-EQ",
        "bid_price1": 99.9, "ask_price1": 100.1,
        "bid_size1": 10, "ask_size1": 10,
    }) is True
    after = stream.snapshot()["symbol_health"]["NSE:RELIANCE-EQ"]["candle_trace"]
    assert after["last_event"] == "accepted"
    assert stream.snapshot()["candle_diagnostics"]["messages_by_type"]["dp"] == 1


def test_one_minute_finalizer_never_promotes_invalid_or_forming_source(monkeypatch):
    start = int(datetime(2026, 12, 8, 12, 0, tzinfo=IST).timestamp())
    now = start + 61
    monkeypatch.setattr(stream.time, "time", lambda: now)
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {
            start: {
                "timestamp": start, "source": "FYERS_SOCKET_1M",
                "complete": False, "minute_coverage_valid": False,
            },
            start + 60: {
                "timestamp": start + 60, "source": "FYERS_SOCKET_1M",
                "complete": False, "minute_coverage_valid": True,
            },
        }
    assert stream._finalize_completed_one_minute_bars(now) == 0
    with stream._LOCK:
        assert stream._candles[(symbol, 1)][start]["complete"] is False
        assert stream._candles[(symbol, 1)][start + 60]["complete"] is False


def test_message_queue_uses_one_fifo_worker_for_all_symbols():
    first_symbol = "NSE:RELIANCE-EQ"
    second_symbol = "NSE:HDFCBANK-EQ"
    assert stream._MESSAGE_QUEUE_WORKERS == 1
    assert stream._message_queue_for_symbol(first_symbol) is stream._message_queue_for_symbol(second_symbol)
    assert len(stream._MESSAGE_QUEUES) == 1


def test_strategy_candle_bundle_requires_matching_canonical_5m_and_15m(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    now = datetime(2026, 12, 10, 10, 0, tzinfo=IST)
    five_stamp = int(datetime(2026, 12, 10, 9, 55, tzinfo=IST).timestamp())
    fifteen_stamp = int(datetime(2026, 12, 10, 9, 45, tzinfo=IST).timestamp())
    five = {
        "timestamp": five_stamp, "open": 100.0, "high": 102.0,
        "low": 99.0, "close": 101.0, "volume": 500,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": True, "ticks": 5,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
        "constituent_diagnostics": [
            {
                "timestamp": five_stamp + offset * 60,
                "source": "FYERS_SOCKET_1M",
                "ticks": 1,
                "volume_baseline_valid": False,
                "volume_baseline_reason": "NO_PRIOR_CUMULATIVE_ANCHOR",
                "volume_integrity_invalidated": False,
                "volume_source": "FYERS_LAST_TRADE_QTY_PARTIAL",
                "volume_observation_diagnostic": {
                    "previous_cumulative_volume": None,
                    "current_cumulative_volume": 1000 + offset * 10,
                    "cumulative_delta": None,
                    "last_trade_quantity": 10,
                    "previous_trade_timestamp": None,
                    "current_trade_timestamp": five_stamp + offset * 60 + 10,
                    "minute_bucket_timestamp": five_stamp + offset * 60,
                    "volume_baseline_reason": "NO_PRIOR_CUMULATIVE_ANCHOR",
                },
            }
            for offset in range(5)
        ],
    }
    fifteen = {
        "timestamp": fifteen_stamp, "open": 99.0, "high": 103.0,
        "low": 98.0, "close": 102.0, "volume": 1500,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": True, "ticks": 15,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
    }
    with stream._LOCK:
        old_5 = stream._candles.get((symbol, 5))
        old_15 = stream._candles.get((symbol, 15))
        old_state = {key: stream._state.get(key) for key in (
            "connected", "recovery_required", "reconnect_gap_detected", "feed_generation"
        )}
        stream._candles[(symbol, 5)] = {five_stamp: dict(five)}
        stream._candles[(symbol, 15)] = {fifteen_stamp: dict(fifteen)}
        stream._state.update(connected=True, recovery_required=False,
                             reconnect_gap_detected=False, feed_generation=7)
    store_bundle = {
        "5m": [five], "15m": [fifteen],
        "store_status": "RUNNING", "store_worker_alive": True,
        "store_queue_depth": 0, "overflow_latched": False,
        "store_last_error": None, "5m_generation": 7, "15m_generation": 7,
    }
    try:
        matched = stream.strategy_candle_bundle(symbol, [dict(five)], now=now, store_bundle=store_bundle)
        assert matched["synchronized"] is True
        assert matched["feed_generation"] == 7
        assert matched["candles_5m"] == [five]
        assert matched["candles_15m"] == [fifteen]
        assert matched["current_5m_volume_verified"] is False
        assert matched["current_5m_volume_unverified_timestamps"] == [five_stamp]
        volume_diagnostic = matched["current_5m_volume_diagnostics"][0]
        assert volume_diagnostic["timestamp"] == five_stamp
        assert volume_diagnostic["volume_baseline_valid"] is False
        assert len(volume_diagnostic["constituents"]) == 5
        first_minute = volume_diagnostic["constituents"][0]
        assert first_minute["timestamp"] == five_stamp
        assert first_minute["volume_baseline_reason"] == "NO_PRIOR_CUMULATIVE_ANCHOR"
        assert first_minute["volume_observation"]["current_cumulative_volume"] == 1000
        assert first_minute["volume_observation"]["last_trade_quantity"] == 10
        # Initial price screening can request a synchronized snapshot without
        # calculating volume eligibility for symbols not yet on the watchlist.
        price_only = stream.strategy_candle_bundle(
            symbol, [dict(five)], now=now, include_volume_diagnostics=False, store_bundle=store_bundle)
        assert price_only["synchronized"] is True
        assert "current_5m_volume_verified" not in price_only
        assert "current_5m_volume_unverified_timestamps" not in price_only
        assert "current_5m_volume_diagnostics" not in price_only
        # Price-valid canonical bars remain available; the scanner applies
        # this symbol's volume gate only after preliminary watchlist selection.

        legacy_changed = {**five, "close": 100.5}
        canonical_only = stream.strategy_candle_bundle(
            symbol, [legacy_changed], now=now, store_bundle=store_bundle,
        )
        assert canonical_only["synchronized"] is True
        assert canonical_only["candles_5m"] == [five]
        assert canonical_only["source"] == "CANDLE_STORE_HISTORY_PLUS_CANONICAL_WEBSOCKET_CANDLES"

        with stream._LOCK:
            stream._state["recovery_required"] = True
        blocked = stream.strategy_candle_bundle(symbol, [dict(five)], now=now, store_bundle=store_bundle)
        assert blocked["synchronized"] is False
        assert blocked["reason"] == "SOCKET_DISCONNECTED_OR_RECOVERY_REQUIRED"
    finally:
        with stream._LOCK:
            if old_5 is None:
                stream._candles.pop((symbol, 5), None)
            else:
                stream._candles[(symbol, 5)] = old_5
            if old_15 is None:
                stream._candles.pop((symbol, 15), None)
            else:
                stream._candles[(symbol, 15)] = old_15
            stream._state.update(old_state)


def test_strategy_candle_bundle_uses_latest_verified_5m_volume_and_keeps_session_total():
    symbol = "NSE:RELIANCE-EQ"
    now = datetime(2026, 12, 10, 10, 5, tzinfo=IST)
    prior_stamp = int(datetime(2026, 12, 10, 9, 55, tzinfo=IST).timestamp())
    latest_stamp = int(datetime(2026, 12, 10, 10, 0, tzinfo=IST).timestamp())
    prior = {
        "timestamp": prior_stamp, "open": 100.0, "high": 102.0,
        "low": 99.0, "close": 101.0, "volume": 0,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": False, "ticks": 5,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
        "constituent_diagnostics": [],
    }
    latest_evidence = {
        "bucket_timestamp": latest_stamp,
        "anchor_cumulative_volume": 123000,
        "last_cumulative_volume": 123456,
        "last_trade_timestamp": latest_stamp + 290,
        "volume": 456,
        "baseline_valid": False,
        "integrity_invalidated": False,
        "reason": "FIVE_MINUTE_CROSS_BUCKET_DELTA_AMBIGUOUS",
        "session_cumulative_volume_valid": True,
        "observation_count": 9,
    }
    latest = {
        "timestamp": latest_stamp, "open": 101.0, "high": 103.0,
        "low": 100.0, "close": 102.0, "volume": 456,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": False, "ticks": 8,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_1M_AGGREGATION",
        "volume_source": "FYERS_CUMULATIVE_5M_VOLUME_VERIFIED",
        "volume_baseline_reason": "VALIDATED_EXACT_5M_OPENING_DELTA",
        "volume_observation_diagnostic": latest_evidence,
        "constituent_diagnostics": [],
    }
    fifteen_stamp = int(datetime(2026, 12, 10, 9, 45, tzinfo=IST).timestamp())
    fifteen = {
        "timestamp": fifteen_stamp, "open": 99.0, "high": 103.0,
        "low": 98.0, "close": 102.0, "volume": 1500,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": False, "ticks": 15,
        "all_constituents_socket_observed": True,
        "source": "LOCAL_5M_AGGREGATION",
    }
    with stream._LOCK:
        old_5 = stream._candles.get((symbol, 5))
        old_15 = stream._candles.get((symbol, 15))
        old_state = {key: stream._state.get(key) for key in (
            "connected", "recovery_required", "reconnect_gap_detected", "feed_generation"
        )}
        stream._candles[(symbol, 5)] = {
            prior_stamp: dict(prior), latest_stamp: dict(latest)
        }
        stream._candles[(symbol, 15)] = {fifteen_stamp: dict(fifteen)}
        stream._state.update(
            connected=True, recovery_required=False,
            reconnect_gap_detected=False, feed_generation=8,
        )
        stream._session_volume_counter_integrity[symbol] = {
            "session_date": "2026-12-10", "valid": True, "reason": None,
            "last_observed_at": now.timestamp(),
        }
        stream._quotes[symbol] = {
            "received_at": now.timestamp(), "volume": 123456,
        }
    store_bundle = {
        "5m": [dict(prior), dict(latest)], "15m": [dict(fifteen)],
        "store_status": "RUNNING", "store_worker_alive": True,
        "store_queue_depth": 0, "overflow_latched": False,
        "store_last_error": None, "5m_generation": 8, "15m_generation": 8,
    }
    try:
        result = stream.strategy_candle_bundle(
            symbol, [dict(prior), dict(latest)], now=now, store_bundle=store_bundle,
        )
        assert result["synchronized"] is True
        assert result["current_5m_volume_verified"] is False
        assert result["current_5m_volume_unverified_timestamps"] == [latest_stamp]
        assert result["current_5m_volume_timestamp"] == latest_stamp
        assert result["current_session_cumulative_volume_valid"] is True
        assert result["current_session_cumulative_volume"] == 123456
        assert result["current_session_cumulative_volume_timestamp"] == latest_stamp
        assert len(result["current_5m_volume_diagnostics"]) == 1
        assert result["current_5m_volume_diagnostics"][0]["timestamp"] == latest_stamp
    finally:
        with stream._LOCK:
            if old_5 is None:
                stream._candles.pop((symbol, 5), None)
            else:
                stream._candles[(symbol, 5)] = old_5
            if old_15 is None:
                stream._candles.pop((symbol, 15), None)
            else:
                stream._candles[(symbol, 15)] = old_15
            stream._state.update(old_state)

def test_missing_minute_classification_requires_minute_specific_evidence():
    minute = int(datetime(2026, 12, 14, 10, 15, tzinfo=IST).timestamp())
    assert stream._classify_missing_minute(
        minute,
        {"symbol_update_count": 2, "latest_trade_timestamp": minute - 10},
    ) == "NO_TRADE"
    assert stream._classify_missing_minute(
        minute,
        {"symbol_update_count": 0, "latest_trade_timestamp": None},
    ) == "UNCONFIRMED"
    # A callback without an exchange trade timestamp cannot prove no trade.
    assert stream._classify_missing_minute(
        minute,
        {"symbol_update_count": 2, "latest_trade_timestamp": None},
    ) == "UNCONFIRMED"
    assert stream._classify_missing_minute(
        minute,
        {},
        disconnect_at=minute + 20,
    ) == "FEED_GAP"
    # A reconnect elsewhere in the session must not label this minute as loss.
    assert stream._classify_missing_minute(
        minute,
        {},
        disconnect_at=minute + 60,
    ) == "UNCONFIRMED"


def test_queue_diagnostics_expose_per_shard_backlog_and_health():
    state = stream.snapshot()
    diagnostics = state["message_queue_diagnostics"]
    assert diagnostics["capacity"] == stream._MESSAGE_QUEUE_MAXSIZE
    assert len(diagnostics["shards"]) == stream._MESSAGE_QUEUE_WORKERS
    assert all("max_pending" in shard and "max_queue_age_ms" in shard
               for shard in diagnostics["shards"].values())
    assert diagnostics["health"] in {"HEALTHY", "DEGRADED", "BLOCKED"}


def test_queue_overflow_latches_and_subsequent_messages_are_counted(monkeypatch):
    import queue

    target = queue.Queue(maxsize=1)
    target.put_nowait((time.perf_counter(), int(stream._state.get("feed_generation") or 0), stream._ACTIVE_SOCKET_INSTANCE_ID, {"type": "sf"}))
    monkeypatch.setattr(stream, "_ensure_pipeline_workers", lambda: None)
    monkeypatch.setattr(stream, "_message_queue_for_symbol", lambda symbol: target)
    monkeypatch.setattr(stream, "_stopping", __import__("threading").Event())
    monkeypatch.setattr(stream, "_pipeline_stop", __import__("threading").Event())
    with stream._LOCK:
        stream._queue_diagnostics.update(
            overflow_count=0, dropped_after_overflow=0,
            overflow_latched=False,
        )
        for shard in stream._queue_shard_diagnostics.values():
            shard["overflow_count"] = 0
    stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ"})
    assert stream._QUEUE_OVERFLOW_EVENT.is_set()
    stream._apply_price_queue_overflow()
    assert stream.snapshot()["message_queue_diagnostics"]["overflow_latched"] is True
    assert stream.snapshot()["message_queue_diagnostics"]["overflow_count"] == 1
    stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ"})
    assert stream._QUEUE_OVERFLOW_EVENT.is_set()
    stream._apply_price_queue_overflow()
    assert stream.snapshot()["message_queue_diagnostics"]["overflow_count"] == 1


def test_trace_captures_per_symbol_message_types_and_rejection_reasons(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setitem(stream._candle_trace["symbols"], symbol, {})
    stream._trace_candle(symbol, "received", message_type="sf")
    stream._trace_candle(symbol, "rejected", "MISSING_OR_INVALID_LAST_TRADE_TIME")
    row = stream._candle_trace["symbols"][symbol]
    assert row["messages_by_type"]["sf"] == 1
    assert row["rejected_ticks"] == 1
    assert row["rejections_by_reason"]["MISSING_OR_INVALID_LAST_TRADE_TIME"] == 1


def test_one_minute_diagnostics_separate_completed_unconfirmed_missing_and_forming():
    now = datetime(2026, 12, 9, 12, 38, 30, tzinfo=IST).timestamp()
    start = int(datetime(2026, 12, 9, 12, 8, tzinfo=IST).timestamp())
    rows = [
        {"timestamp": start, "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": True},
        {"timestamp": start + 60, "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": False,
         "minute_coverage_valid": False, "minute_coverage_reason": "FEED_GAP_DURING_MINUTE"},
        {"timestamp": start + 120, "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": True},
        {"timestamp": int(datetime(2026, 12, 9, 12, 38, tzinfo=IST).timestamp()),
         "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": False},
    ]
    callback_evidence = {
        start + 180: {"symbol_update_count": 1, "latest_trade_timestamp": start + 170},
        start + 240: {"symbol_update_count": 1, "latest_trade_timestamp": start + 245},
    }
    result = stream._one_minute_session_continuity_diagnostic(
        rows, callback_evidence, start + 240 + 10, now,
        calendar_available=True, holidays=set(),
    )

    assert result["recent_expected_minutes"] == 30
    assert result["recent_status"] == "DEGRADED"
    assert result["session_status"] == "DEGRADED"
    assert result["recent_row_unconfirmed_minutes"] == 1
    assert result["recent_unobserved_unconfirmed_minutes"] >= 1
    assert start + 300 in result["recent_unobserved_unconfirmed_timestamps"]
    assert result["recent_completed_minutes"] == 2
    assert result["recent_unconfirmed_minutes"] >= 2
    assert result["recent_missing_minutes"] == 1
    assert result["recent_feed_gap_minutes"] == 1
    assert result["recent_forming_minutes"] == 1
    assert result["recent_forming_timestamps"] == [
        int(datetime(2026, 12, 9, 12, 38, tzinfo=IST).timestamp())
    ]
    assert result["recent_completed_minutes"] + result["recent_unconfirmed_minutes"] + result["recent_missing_minutes"] + result["recent_feed_gap_minutes"] == 30
    assert start + 60 in result["recent_unconfirmed_timestamps"]
    assert any(
        item["timestamp"] == start + 60 and item["reason"] == "FEED_GAP_DURING_MINUTE"
        for item in result["recent_unconfirmed_details"]
    )
    assert any(
        item["timestamp"] == start + 300
        and item["reason"] == "NO_CALLBACK_EVIDENCE_TO_CONFIRM_NO_TRADE_OR_FEED_GAP"
        for item in result["recent_unconfirmed_details"]
    )
    assert start + 180 in result["recent_missing_timestamps"]
    assert start + 240 in result["recent_feed_gap_timestamps"]


def test_one_minute_diagnostics_cap_window_at_nse_close_and_exclude_after_hours_forming():
    now = datetime(2026, 12, 9, 15, 31, 10, tzinfo=IST).timestamp()
    close_minute = int(datetime(2026, 12, 9, 15, 30, tzinfo=IST).timestamp())
    rows = [
        {"timestamp": close_minute, "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": False},
    ]
    result = stream._one_minute_session_continuity_diagnostic(
        rows, {}, None, now, calendar_available=True, holidays=set(),
    )
    assert result["recent_expected_minutes"] == 30
    assert result["recent_window_start"] == int(datetime(2026, 12, 9, 15, 0, tzinfo=IST).timestamp())
    assert result["recent_window_end"] == int(datetime(2026, 12, 9, 15, 29, tzinfo=IST).timestamp())
    assert result["recent_forming_minutes"] == 0
    assert result["recent_expected_minutes"] == (
        result["recent_completed_minutes"] + result["recent_unconfirmed_minutes"]
        + result["recent_missing_minutes"] + result["recent_feed_gap_minutes"]
    )


def test_one_minute_diagnostics_do_not_infer_session_coverage_without_verified_calendar():
    now = datetime(2026, 12, 9, 12, 38, 30, tzinfo=IST).timestamp()
    result = stream._one_minute_session_continuity_diagnostic(
        [], {}, None, now, calendar_available=False, holidays=set(),
    )
    assert result["status"] == "CALENDAR_UNVERIFIED"
    assert result["recent_expected_minutes"] == 0
    assert result["recent_window_status"] == "CALENDAR_UNVERIFIED"


def test_snapshot_exposes_15m_source_chain_while_post_build_validation_is_running(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    bucket = int(datetime(2026, 12, 11, 9, 15, tzinfo=IST).timestamp())
    now = bucket + 901
    monkeypatch.setattr(stream.time, "time", lambda: now)
    monkeypatch.setattr(stream, "_SYMBOLS", (symbol,))
    with stream._LOCK:
        old_candles = dict(stream._candles)
        old_validation = dict(stream._CANDLE_VALIDATION_STATE)
        old_construction_diagnostics = dict(stream._CANDLE_CONSTRUCTION_DIAGNOSTICS)
        stream._candles.clear()
        stream._candles[(symbol, 5)] = {}
        stream._candles[(symbol, 15)] = {}
        stream._CANDLE_CONSTRUCTION_DIAGNOSTICS.clear()
        for offset in (0, 300, 600):
            stamp = bucket + offset
            stream._candles[(symbol, 5)][stamp] = {
                "timestamp": stamp, "open": 100.0, "high": 102.0,
                "low": 99.0, "close": 101.0, "volume": 10,
                "complete": True, "minute_coverage_valid": True,
                "all_constituents_socket_observed": True,
                "constituent_diagnostics": [
                    {"timestamp": stamp + minute * 60} for minute in range(5)
                ],
            }
        stream._candles[(symbol, 15)][bucket] = {
            "timestamp": bucket, "open": 100.0, "high": 102.0,
            "low": 99.0, "close": 101.0, "volume": 30, "complete": True,
        }
        stream._CANDLE_VALIDATION_STATE.update(
            status="RUNNING", results={},
            timeframe_symbols_checked={"1m": 1, "5m": 1, "15m": 0},
        )
    try:
        source_rows = [
            stream._candles[(symbol, 5)][bucket + offset]
            for offset in (0, 300, 600)
        ]
        target_rows = dict(stream._candles[(symbol, 15)])
        diagnostic = stream._derived_candle_diagnostic(
            symbol, 15, now_epoch=now,
            source_rows=source_rows, target_rows=target_rows,
        )
        diagnostic["diagnostic_available"] = True
        diagnostic["required_for_scanner"] = True
        stream._CANDLE_CONSTRUCTION_DIAGNOSTICS[symbol] = {"15m": diagnostic}
        state = stream.snapshot()
        diagnostic = state["symbol_health"][symbol]["candles"]["15m"]["construction_diagnostic"]
        assert diagnostic["status"] == "READY"
        assert diagnostic["source_timeframe"] == "5m"
        assert diagnostic["expected_source_count"] == 3
        assert diagnostic["observed_source_count"] == 3
        assert diagnostic["consecutive_completed_source_count"] == 3
        assert diagnostic["observed_source_timestamps"] == [bucket, bucket + 300, bucket + 600]
        assert diagnostic["required_for_scanner"] is True
        assert state["candle_validation"]["status"] == "RUNNING"
    finally:
        with stream._LOCK:
            stream._candles.clear()
            stream._candles.update(old_candles)
            stream._CANDLE_VALIDATION_STATE.clear()
            stream._CANDLE_VALIDATION_STATE.update(old_validation)
            stream._CANDLE_CONSTRUCTION_DIAGNOSTICS.clear()
            stream._CANDLE_CONSTRUCTION_DIAGNOSTICS.update(old_construction_diagnostics)



def test_initial_15m_builder_pass_completes_with_symbol_isolated_failure(monkeypatch):
    symbols = ("NSE:GOOD-EQ", "NSE:FAILED-EQ")
    now = 1_800_000_000.0
    saved_build = copy.deepcopy(stream._CANDLE_BUILD_STATE)
    saved_validation = copy.deepcopy(stream._CANDLE_VALIDATION_STATE)
    saved_candles = copy.deepcopy(stream._candles)
    saved_boundaries = dict(stream._last_finalized_minute_boundary)
    saved_retry_at = stream._DERIVED_CANDLE_RETRY_SCAN_AT
    stopping_was_set = stream._stopping.is_set()
    pipeline_was_set = stream._pipeline_stop.is_set()
    stream._stopping.clear()
    stream._pipeline_stop.clear()
    try:
        monkeypatch.setattr(stream, "_SYMBOLS", symbols)
        monkeypatch.setattr(stream.time, "time", lambda: now)
        monkeypatch.setattr(stream, "_finalize_completed_one_minute_bars", lambda *a, **k: [])
        monkeypatch.setattr(stream, "_publish_completed_one_minute_store_rows", lambda *a, **k: None)
        monkeypatch.setattr(stream, "_has_ready_derived_candle_work", lambda *a, **k: False)
        monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked", lambda symbol: None)

        def rebuild_15m(symbol):
            if symbol == "NSE:FAILED-EQ":
                raise RuntimeError("isolated symbol construction failure")

        monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked", rebuild_15m)
        monkeypatch.setattr(
            stream, "_symbols_missing_usable_15m_candles",
            lambda *a, **k: ["NSE:FAILED-EQ"],
        )
        monkeypatch.setattr(stream, "_request_candle_validation", lambda: None)
        stream._CANDLE_BUILD_STATE.clear()
        stream._CANDLE_BUILD_STATE.update(copy.deepcopy(saved_build))
        stream._CANDLE_BUILD_STATE.update(
            initial_pass_complete=False,
            initial_15m_builder_pass_complete=False,
            initial_15m_builder_pass_completed_at=None,
            initial_15m_construction_complete=False,
            initial_15m_construction_completed_at=None,
            initial_pass_started_at=None,
            timeframe_symbols_checked={"1m": 0, "5m": 0, "15m": 0},
            timeframe_failures={"1m": 0, "5m": 0, "15m": 0},
            last_pass_failed_symbols={"1m": [], "5m": [], "15m": []},
        )
        stream._CANDLE_VALIDATION_STATE.update(status="PENDING")
        stream._candles.clear()
        for symbol in symbols:
            stream._candles[(symbol, 1)] = {
                1_799_999_880: {
                    "timestamp": 1_799_999_880,
                    "source": "FYERS_SOCKET_1M",
                    "complete": True,
                }
            }
        stream._last_finalized_minute_boundary.clear()
        stream._finalize_due_candles_locked()

        assert stream._CANDLE_BUILD_STATE["initial_15m_builder_pass_complete"] is True
        assert stream._CANDLE_BUILD_STATE["initial_15m_construction_complete"] is False
        assert stream._CANDLE_BUILD_STATE["initial_15m_construction_completed_at"] is None
        assert stream._CANDLE_BUILD_STATE["initial_15m_builder_pass_completed_at"] == now
        assert stream._CANDLE_BUILD_STATE["initial_15m_symbols_missing"] == ["NSE:FAILED-EQ"]
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["15m"] == 2
        assert stream._CANDLE_BUILD_STATE["timeframe_failures"]["15m"] == 1
    finally:
        stream._CANDLE_BUILD_STATE.clear()
        stream._CANDLE_BUILD_STATE.update(saved_build)
        stream._CANDLE_VALIDATION_STATE.clear()
        stream._CANDLE_VALIDATION_STATE.update(saved_validation)
        stream._candles.clear()
        stream._candles.update(saved_candles)
        stream._last_finalized_minute_boundary.clear()
        stream._last_finalized_minute_boundary.update(saved_boundaries)
        stream._DERIVED_CANDLE_RETRY_SCAN_AT = saved_retry_at
        if stopping_was_set:
            stream._stopping.set()
        if pipeline_was_set:
            stream._pipeline_stop.set()


def test_stale_sdk_instance_callbacks_cannot_mutate_or_enqueue_into_new_feed(monkeypatch):
    import queue
    import threading
    monkeypatch.setattr(stream, "_ACTIVE_SOCKET_INSTANCE_ID", 22)
    monkeypatch.setattr(stream, "_state", {**stream._state, "connected": True,
        "status": "CONNECTED", "feed_generation": 9, "recovery_required": False,
        "reconnect_gap_detected": False})
    monkeypatch.setattr(stream, "_socket_diagnostics", dict(stream._socket_diagnostics))
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    target = queue.Queue()
    monkeypatch.setattr(stream, "_message_queue_for_symbol", lambda _symbol: target)
    stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ"}, socket_instance_id=21)
    stream._on_close(None, socket_instance_id=21)
    assert target.empty()
    assert stream._state["connected"] is True
    assert stream._state["feed_generation"] == 9
    assert stream._state["reconnect_gap_detected"] is False


def test_quote_snapshot_store_rejects_old_generation_observations():
    from services import quote_snapshot_store as store
    store.invalidate_feed_generation(31)
    now = time.time()
    stale_quote = {"symbol": "NSE:RELIANCE-EQ", "received_at": now,
        "source": "FYERS_DATA_SOCKET", "feed_generation": 30}
    current_quote = {**stale_quote, "feed_generation": 31}
    stale_depth = {"symbol": "NSE:RELIANCE-EQ", "received_at": now + 2,
        "source": "FYERS_DEPTH_SOCKET", "feed_generation": 30,
        "bids": [], "asks": [], "valid": True}
    assert store.publish_quote(stale_quote) is False
    assert store.publish_quote(current_quote) is True
    assert store.publish_depth(stale_depth) is False
    assert store.read_quotes(["NSE:RELIANCE-EQ"])["NSE:RELIANCE-EQ"]["feed_generation"] == 31
    store.invalidate_feed_generation(32)
    assert store.read_quotes(["NSE:RELIANCE-EQ"]) == {}


def test_delayed_generation_invalidation_cannot_move_quote_store_backwards():
    from services import quote_snapshot_store as store
    store.invalidate_feed_generation(41)
    now = time.time()
    row = {"symbol": "NSE:RELIANCE-EQ", "received_at": now,
           "source": "FYERS_DATA_SOCKET", "feed_generation": 41}
    assert store.publish_quote(row) is True
    stale = store.invalidate_feed_generation(40)
    assert stale["invalidated"] is False
    assert stale["reason"] == "STALE_FEED_GENERATION"
    assert store.read_quotes(["NSE:RELIANCE-EQ"])["NSE:RELIANCE-EQ"]["feed_generation"] == 41
