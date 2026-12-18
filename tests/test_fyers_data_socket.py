"""Mocked tests for the read-only FYERS streaming adapter."""
from datetime import datetime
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


def test_symbol_update_builds_only_observed_one_minute_source_until_five_sources_complete(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    fake_now = [stamp + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._last_volume_timestamp.clear()
        stream._state["messages_received"] = 0
        stream._state["connected"] = True
        stream._state["recovery_required"] = False

    first = {
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
        "bid_price": 99.95, "ask_price": 100.0,
        "last_traded_time": stamp, "exch_feed_time": stamp,
        "vol_traded_today": 1000, "open_price": 99.0,
        "high_price": 100.0, "low_price": 98.5, "prev_close_price": 98.0,
    }
    assert stream.handle_message(first) is True
    fake_now[0] = stamp + 66
    second = {**first, "ltp": 100.2, "last_traded_time": stamp + 61,
              "vol_traded_today": 1200, "last_traded_qty": 200}
    assert stream.handle_message(second) is True

    quote = stream.quote_snapshot("NSE:RELIANCE-EQ")
    assert quote["ltp"] == 100.2
    assert quote["source"] == "FYERS_DATA_SOCKET"

    one_minute = stream.candle_snapshot("NSE:RELIANCE-EQ", 1, completed_only=False)
    assert len(one_minute) == 2
    assert one_minute[0]["timestamp"] == stamp - stamp % 60
    assert one_minute[1]["timestamp"] == stamp + 60 - (stamp + 60) % 60
    assert one_minute[0]["source"] == "FYERS_SOCKET_1M"
    assert one_minute[1]["source"] == "FYERS_SOCKET_1M"
    assert one_minute[1]["volume"] == 200
    # The cumulative delta exactly matches the last trade quantity and its
    # exchange timestamp is inside this minute, so attribution is verified.
    assert one_minute[1]["volume_baseline_valid"] is True

    # Higher timeframes are not built until the completed-source worker runs.
    assert stream.candle_snapshot("NSE:RELIANCE-EQ", 5, completed_only=False) == []
    assert stream.candle_snapshot("NSE:RELIANCE-EQ", 15, completed_only=False) == []

    stale = {**second, "ltp": 99.0, "last_traded_time": stamp + 30, "vol_traded_today": 1100}
    assert stream.handle_message(stale) is False
    assert stream.quote_snapshot("NSE:RELIANCE-EQ")["ltp"] == 100.2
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

def test_five_minute_aggregation_uses_verified_bucket_volume_not_each_minute_baseline():
    symbol = "NSE:RELIANCE-EQ"
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    rows = [
        {
            "timestamp": bucket + offset * 60,
            "open": 100 + offset, "high": 101 + offset,
            "low": 99 + offset, "close": 100.5 + offset,
            "volume": 20, "ticks": 1, "complete": True,
            "volume_baseline_valid": False,
            "volume_integrity_invalidated": False,
            "source": "FYERS_SOCKET_1M",
            "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
        }
        for offset in range(5)
    ]
    volume_state = {
        "bucket_timestamp": bucket,
        "volume": 375,
        "baseline_valid": True,
        "integrity_invalidated": False,
        "reason": "VALIDATED_EXACT_5M_OPENING_DELTA",
        "observation_count": 12,
    }

    result = stream._aggregate_minute_rows(
        symbol, 5, rows, bucket + 301,
        volume_states={bucket: volume_state},
    )
    candle = result[bucket]
    assert candle["complete"] is True
    assert candle["volume"] == 375
    assert candle["volume_baseline_valid"] is True
    assert candle["volume_source"] == "FYERS_CUMULATIVE_5M_VOLUME_VERIFIED"
    assert candle["volume_baseline_reason"] == "VALIDATED_EXACT_5M_OPENING_DELTA"
    assert all(
        item["volume_baseline_valid"] is False
        for item in candle["constituent_diagnostics"]
    )


def test_five_minute_aggregation_fails_closed_when_bucket_volume_evidence_is_missing():
    symbol = "NSE:RELIANCE-EQ"
    bucket = int(datetime(2026, 12, 4, 9, 20, tzinfo=IST).timestamp())
    rows = [
        {
            "timestamp": bucket + offset * 60,
            "open": 100 + offset, "high": 101 + offset,
            "low": 99 + offset, "close": 100.5 + offset,
            "volume": 20, "ticks": 1, "complete": True,
            "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
            "source": "FYERS_SOCKET_1M",
        }
        for offset in range(5)
    ]
    result = stream._aggregate_minute_rows(
        symbol, 5, rows, bucket + 301, volume_states={},
    )
    candle = result[bucket]
    assert candle["volume_baseline_valid"] is False
    assert candle["volume_source"] == "FYERS_CUMULATIVE_5M_VOLUME_PARTIAL"
    assert candle["volume_baseline_reason"] == "FIVE_MINUTE_VOLUME_EVIDENCE_MISSING"

def test_volume_baseline_diagnostics_explain_cross_minute_ambiguity_and_recover_next_minute(monkeypatch):
    start = int(datetime(2026, 12, 4, 9, 19, 50, tzinfo=IST).timestamp())
    fake_now = [start + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_volume_timestamp.clear()
        stream._last_trade_timestamp.clear()
        stream._state["connected"] = True
        stream._state["recovery_required"] = False
        stream._last_day_volume["NSE:RELIANCE-EQ"] = 1000
        stream._last_volume_date["NSE:RELIANCE-EQ"] = "2026-12-04"
        stream._last_volume_timestamp["NSE:RELIANCE-EQ"] = start + 9

    def send(trade_stamp, total_volume, last_qty):
        fake_now[0] = trade_stamp + 1
        return stream.handle_message({
            "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
            "last_traded_time": trade_stamp, "vol_traded_today": total_volume,
            "last_traded_qty": last_qty,
        })

    first_minute_tick = start + 15
    assert send(first_minute_tick, 1150, 50) is True
    first_bar_stamp = first_minute_tick - first_minute_tick % 60
    first_bar = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == first_bar_stamp)
    assert first_bar["volume_baseline_valid"] is False
    assert first_bar["volume_baseline_reason"] == "CROSS_MINUTE_DELTA_AMBIGUOUS"
    diagnostic = first_bar["volume_observation_diagnostic"]
    assert diagnostic["previous_cumulative_volume"] == 1000
    assert diagnostic["current_cumulative_volume"] == 1150
    assert diagnostic["cumulative_delta"] == 150
    assert diagnostic["last_trade_quantity"] == 50
    assert diagnostic["previous_trade_timestamp"] == start + 9
    assert diagnostic["current_trade_timestamp"] == first_minute_tick

    assert send(start + 25, 1200, 50) is True
    first_bar = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == first_bar_stamp)
    assert first_bar["volume_baseline_valid"] is False
    assert first_bar["volume_baseline_reason"] == "CROSS_MINUTE_DELTA_AMBIGUOUS"

    next_minute_tick = first_bar_stamp + 60
    assert send(next_minute_tick, 1250, 50) is True
    next_bar = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == next_minute_tick - next_minute_tick % 60)
    assert next_bar["volume_baseline_valid"] is True
    assert next_bar["volume_baseline_reason"] == "VALIDATED"
    assert next_bar["volume_observation_diagnostic"]["cumulative_delta"] == 50


def test_socket_volume_baseline_requires_matching_cumulative_and_last_trade_quantity(monkeypatch):
    start = int(datetime(2026, 12, 4, 9, 19, 50, tzinfo=IST).timestamp())
    fake_now = [start + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_volume_timestamp.clear()
        stream._last_trade_timestamp.clear()
        stream._state["connected"] = True
        stream._state["recovery_required"] = False

    def send(offset, total_volume, last_qty):
        trade_time = start + offset
        fake_now[0] = trade_time + 1
        return stream.handle_message({
            "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100 + offset / 1000,
            "last_traded_time": trade_time, "vol_traded_today": total_volume,
            "last_traded_qty": last_qty,
        })

    # First observation has no prior cumulative-volume reference, so the
    # opening bar remains partial and cannot be used for time-of-day RVOL.
    assert send(0, 5000, 10) is True
    assert send(15, 5025, 25) is True
    five = stream.candle_snapshot("NSE:RELIANCE-EQ", 1, completed_only=False)
    current = next(row for row in five if row["timestamp"] == start - (start % 60) + 60)
    assert current["volume"] == 25
    assert current["volume_baseline_valid"] is True
    assert current["volume_source"] == "FYERS_LAST_TRADE_QTY_VERIFIED"

    assert send(20, 5035, 10) is True
    current = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == start - (start % 60) + 60)
    assert current["volume"] == 35
    assert current["volume_baseline_valid"] is True

    # Cumulative volume may include multiple trades between socket callbacks.
    # Its delta remains attributable because both observations are in this bar;
    # last_traded_qty describes only the latest trade, not the aggregate delta.
    assert send(25, 5050, 5) is True
    current = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == start - (start % 60) + 60)
    assert current["volume"] == 50
    assert current["volume_baseline_valid"] is True
    assert current["volume_source"] == "FYERS_CUMULATIVE_VOLUME_DELTA_VERIFIED"
    five_state = stream._five_minute_volume_buckets[("NSE:RELIANCE-EQ", start - (start % 300) + 300)]
    assert five_state["baseline_valid"] is True
    assert five_state["volume"] == 50

    # A last-trade quantity larger than the cumulative delta is inconsistent.
    assert send(30, 5055, 10) is True
    five_state = stream._five_minute_volume_buckets[("NSE:RELIANCE-EQ", start - (start % 300) + 300)]
    current = next(row for row in stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    ) if row["timestamp"] == start - (start % 60) + 60)
    assert current["volume_baseline_valid"] is False
    assert current["volume_source"] == "FYERS_CUMULATIVE_DELTA_MISMATCH"
    assert five_state["baseline_valid"] is False
    assert five_state["integrity_invalidated"] is True
    assert five_state["reason"] == "CUMULATIVE_DELTA_BELOW_LAST_TRADE_QTY"





def test_volume_without_an_in_minute_cumulative_anchor_never_becomes_valid(monkeypatch):
    start = int(datetime(2026, 12, 4, 9, 20, 5, tzinfo=IST).timestamp())
    fake_now = [start + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_volume_timestamp.clear()
        stream._last_trade_timestamp.clear()
        stream._state.update(connected=True, recovery_required=False)

    def send(offset, total, qty):
        stamp = start + offset
        fake_now[0] = stamp + 1
        return stream.handle_message({
            "type": "sf", "symbol": symbol, "ltp": 100 + offset / 1000,
            "last_traded_time": stamp, "vol_traded_today": total,
            "last_traded_qty": qty,
        })

    assert send(0, 100, 10) is True
    assert send(15, 130, 20) is True
    bar = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert bar["volume"] == 40
    assert bar["volume_baseline_valid"] is False
    assert bar["volume_anchor_confirmed"] is False


def test_recovery_duplicate_trade_anchor_cannot_validate_full_minute_volume(monkeypatch):
    start = int(datetime(2026, 12, 4, 9, 20, 5, tzinfo=IST).timestamp())
    fake_now = [start + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    symbol = "NSE:RELIANCE-EQ"
    session_date = datetime.fromtimestamp(start, IST).date().isoformat()
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume[symbol] = 100
        stream._last_volume_date[symbol] = session_date
        stream._last_volume_timestamp[symbol] = start
        stream._last_trade_timestamp.clear()
        stream._state.update(connected=True, recovery_required=False)

    assert stream.handle_message({
        "type": "sf", "symbol": symbol, "ltp": 100,
        "last_traded_time": start, "vol_traded_today": 100,
        "last_traded_qty": 10,
    }) is True
    fake_now[0] = start + 16
    assert stream.handle_message({
        "type": "sf", "symbol": symbol, "ltp": 100.1,
        "last_traded_time": start + 15, "vol_traded_today": 120,
        "last_traded_qty": 15,
    }) is True
    bar = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert bar["volume"] == 30
    assert bar["volume_baseline_valid"] is False
    assert bar["volume_anchor_confirmed"] is False


def test_first_trade_quantity_exceeding_cumulative_delta_invalidates_new_minute(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 20, 5, tzinfo=IST).timestamp())
    fake_now = [stamp + 1]
    monkeypatch.setattr(stream.time, "time", lambda: fake_now[0])
    symbol = "NSE:RELIANCE-EQ"
    session_date = datetime.fromtimestamp(stamp, IST).date().isoformat()
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume[symbol] = 100
        stream._last_volume_date[symbol] = session_date
        stream._last_volume_timestamp[symbol] = stamp - 15
        stream._last_trade_timestamp.clear()
        stream._state.update(connected=True, recovery_required=False)
    assert stream.handle_message({
        "type": "sf", "symbol": symbol, "ltp": 100,
        "last_traded_time": stamp, "vol_traded_today": 105,
        "last_traded_qty": 10,
    }) is True
    bar = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert bar["volume_baseline_valid"] is False
    assert bar["volume_integrity_invalidated"] is True
    assert bar["volume_anchor_confirmed"] is False
    assert bar["volume_source"] == "FYERS_CUMULATIVE_DELTA_MISMATCH"


def test_same_minute_quote_anchor_cannot_validate_a_recreated_bar(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    first = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    minute_start = first - first % 60
    monkeypatch.setattr(stream.time, "time", lambda: first + 30)
    with stream._LOCK:
        for minutes in (1, 5, 15):
            stream._candles.pop((symbol, minutes), None)
        stream._candles[(symbol, 1)] = {
            minute_start: {
                "timestamp": minute_start, "open": 99.0, "high": 101.0,
                "low": 98.0, "close": 100.0, "volume": 500,
                "ticks": 0, "complete": True,
                "volume_baseline_valid": False,
                "volume_integrity_invalidated": False,
                "volume_source": "FYERS_HISTORY_VOLUME_NOT_TOD_BASELINE",
                "timestamp_source": "FYERS_HISTORY_CANDLE_TIMESTAMP",
                "source": "FYERS_HISTORY_BOOTSTRAP_1M",
            }
        }
        stream._last_day_volume[symbol] = 1000
        stream._last_volume_date[symbol] = "2026-12-11"
        stream._last_volume_timestamp[symbol] = minute_start + 2
        stream._last_trade_timestamp.pop(symbol, None)

    stream._update_candles(symbol, 100.5, 1010, first, 10)
    live = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert live["source"] == "FYERS_SOCKET_1M"
    assert live["volume"] == 10
    assert live["volume_baseline_valid"] is False
    assert live["volume_anchor_confirmed"] is False
    assert live["volume_source"] == "FYERS_LAST_TRADE_QTY_PARTIAL"


def test_5m_rebuild_aggregates_only_new_bucket_after_initial_history(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 20 * 60 + 1
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        for minutes in (1, 5):
            stream._candles.pop((symbol, minutes), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 102, "low": 99, "close": 101,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in range(20)
        }
        stream._candles[(symbol, 5)] = {
            base + bucket_offset * 300: {
                "timestamp": base + bucket_offset * 300,
                "open": 100, "high": 102, "low": 99, "close": 101,
                "volume": 50, "ticks": 5, "complete": True,
                "source": "LOCAL_1M_AGGREGATION",
            }
            for bucket_offset in range(3)
        }

    original = stream._aggregate_minute_rows
    processed = []

    def capture(symbol_arg, minutes, rows, now_epoch, *, volume_states=None):
        rows = list(rows)
        processed.extend(row["timestamp"] for row in rows)
        return original(
            symbol_arg, minutes, rows, now_epoch, volume_states=volume_states,
        )

    monkeypatch.setattr(stream, "_aggregate_minute_rows", capture)
    stream._rebuild_5m_candles_unlocked(symbol)

    assert processed == [base + offset * 60 for offset in range(10, 20)]
    assert base + 900 in stream._candles[(symbol, 5)]
    assert len(stream._candles[(symbol, 5)]) == 4


def test_derived_candles_require_exact_socket_observed_minute_constituents():
    start = int(datetime(2026, 12, 4, 9, 15, tzinfo=IST).timestamp())
    rows = [
        {
            "timestamp": start + offset * 60,
            "open": 100 + offset, "high": 101 + offset,
            "low": 99 + offset, "close": 100.5 + offset,
            "volume": 10, "ticks": 1, "complete": True,
            "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
            "source": "FYERS_SOCKET_1M",
            "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
        }
        for offset in range(15)
    ]
    now = start + 15 * 60 + 1
    five = stream._aggregate_minute_rows("NSE:RELIANCE-EQ", 5, rows, now)
    assert len(five) == 3
    assert all(row["complete"] for row in five.values())
    assert all(row["all_constituents_socket_observed"] for row in five.values())
    assert all(row["volume_baseline_valid"] for row in five.values())

    # 15m is a downstream stage: it receives only the 5m output, never 1m rows.
    fifteen = stream._aggregate_five_minute_rows("NSE:RELIANCE-EQ", five, now)
    assert len(fifteen) == 1
    live_15m = next(iter(fifteen.values()))
    assert live_15m["complete"] is True
    assert live_15m["source"] == "LOCAL_5M_AGGREGATION"
    assert live_15m["source_timeframe"] == "5m"
    assert live_15m["constituent_count"] == 3
    assert live_15m["socket_observed_constituent_count"] == 15
    assert live_15m["all_constituents_socket_observed"] is True
    assert live_15m["volume_baseline_valid"] is True
    assert live_15m["volume"] == 150

    mixed = [dict(row) for row in rows]
    mixed[7].update(
        source="FYERS_HISTORY_BOOTSTRAP_1M",
        ticks=0,
        volume_baseline_valid=False,
    )
    mixed_5m = stream._aggregate_minute_rows("NSE:RELIANCE-EQ", 5, mixed, now)
    mixed_15m = stream._aggregate_five_minute_rows("NSE:RELIANCE-EQ", mixed_5m, now)
    mixed_bar = next(iter(mixed_15m.values()))
    assert mixed_bar["complete"] is True
    assert mixed_bar["socket_observed_constituent_count"] == 14
    assert mixed_bar["history_constituent_count"] == 1
    assert mixed_bar["all_constituents_socket_observed"] is False
    assert mixed_bar["volume_baseline_valid"] is False

    missing = rows[:7] + rows[8:]
    gap_5m = stream._aggregate_minute_rows("NSE:RELIANCE-EQ", 5, missing, now)
    gap_15m = stream._aggregate_five_minute_rows("NSE:RELIANCE-EQ", gap_5m, now)
    assert next(iter(gap_15m.values()))["complete"] is False


def test_15m_readiness_requires_usable_socket_derived_candle_for_each_required_symbol():
    now = 1_800_000_000.0
    symbols = (
        "NSE:AAA-EQ",
        "NSE:BBB-EQ",
        "NSE:INDIAVIX-INDEX",
    )
    def row(*, observed=True, complete=True, constituents=3):
        return {
            "timestamp": int(now) - 1800,
            "complete": complete,
            "source": "LOCAL_5M_AGGREGATION",
            "source_timeframe": "5m",
            "constituent_count": constituents,
            "expected_constituent_count": 3,
            "all_constituents_socket_observed": observed,
            # Volume baseline is intentionally not part of this global gate.
            "volume_baseline_valid": False,
        }

    with stream._LOCK:
        previous = {
            (symbol, 15): stream._candles.get((symbol, 15))
            for symbol in symbols
        }
        stream._candles[(symbols[0], 15)] = {int(now) - 1800: row()}
        stream._candles[(symbols[1], 15)] = {int(now) - 1800: row(observed=False)}
        stream._candles[(symbols[2], 15)] = {int(now) - 1800: row(complete=False)}

    try:
        assert stream._symbols_missing_usable_15m_candles(
            symbols, now_epoch=now,
        ) == [symbols[1]]
        with stream._LOCK:
            stream._candles[(symbols[1], 15)] = {
                int(now) - 1800: row(constituents=2),
            }
        assert stream._symbols_missing_usable_15m_candles(
            symbols, now_epoch=now,
        ) == [symbols[1]]
        with stream._LOCK:
            stream._candles[(symbols[1], 15)] = {int(now) - 1800: row()}
        assert stream._symbols_missing_usable_15m_candles(
            symbols, now_epoch=now,
        ) == []
    finally:
        with stream._LOCK:
            for key, value in previous.items():
                if value is None:
                    stream._candles.pop(key, None)
                else:
                    stream._candles[key] = value


def test_one_minute_mixed_timestamp_sources_do_not_create_partial_derived_candles(monkeypatch):
    symbol = "NSE:NIFTY50-INDEX"
    start = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: start + 30)
    with stream._LOCK:
        old_rows = {
            minutes: stream._candles.get((symbol, minutes))
            for minutes in (1, 5, 15)
        }
        old_observation = stream._last_observation_timestamp.get(symbol)
        for minutes in (1, 5, 15):
            stream._candles.pop((symbol, minutes), None)
        stream._last_observation_timestamp.pop(symbol, None)

    try:
        stream._update_candles(
            symbol, 100.0, 0, start, 0,
            timestamp_source="EXCHANGE_FEED_TIME",
        )
        stream._update_candles(
            symbol, 100.1, 0, start + 10, 0,
            timestamp_source="EXCHANGE_FEED_TIME",
        )
        one = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
        assert one["timestamp_source"] == "EXCHANGE_FEED_TIME"
        assert one["timestamp_sources"] == ["EXCHANGE_FEED_TIME"]
        assert stream.candle_snapshot(symbol, 5, completed_only=False) == []
        assert stream.candle_snapshot(symbol, 15, completed_only=False) == []
    finally:
        with stream._LOCK:
            for minutes, rows in old_rows.items():
                if rows is None:
                    stream._candles.pop((symbol, minutes), None)
                else:
                    stream._candles[(symbol, minutes)] = rows
            if old_observation is None:
                stream._last_observation_timestamp.pop(symbol, None)
            else:
                stream._last_observation_timestamp[symbol] = old_observation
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
        assert state["local_5m_candle_symbols"] == 1
        assert state["local_15m_candle_symbols"] == 1
        assert state["local_5m_completed_symbols"] == 0
        assert state["local_15m_completed_symbols"] == 0
    finally:
        with stream._LOCK:
            stream._candles.clear()
            stream._candles.update(old)


def test_one_minute_history_bootstrap_keeps_two_latest_completed_sessions(monkeypatch):
    now = datetime(2026, 12, 10, 10, 0, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        stream._history_candles.pop((symbol, 1), None)
    rows = []
    for day in (9, 10):
        for minute in (15, 16):
            stamp = int(datetime(2026, 12, day, 9, minute, tzinfo=IST).timestamp())
            rows.append({
                "timestamp": stamp, "open": "100", "high": "102",
                "low": "99", "close": "101", "volume": "125",
            })
    assert stream.record_history_bootstrap(symbol, 1, rows, replace_existing=True) == 4
    snapshot = stream.history_bootstrap_snapshot(symbol, 1)
    assert snapshot["completed_candles"] == 4
    assert snapshot["sessions_covered"] == 2
    assert snapshot["session_dates"] == ["2026-12-09", "2026-12-10"]
    assert all(row["volume_baseline_valid"] is False
               for row in stream._history_candles[(symbol, 1)].values())
    with stream._LOCK:
        stream._history_candles.pop((symbol, 1), None)



def test_current_session_one_minute_history_never_seeds_live_candle_cache(monkeypatch):
    now = datetime(2026, 12, 10, 9, 20, 10, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        for timeframe in (1, 5, 15):
            stream._candles.pop((symbol, timeframe), None)
            stream._history_candles.pop((symbol, timeframe), None)
    rows = []
    for minute in range(15, 20):
        stamp = int(datetime(2026, 12, 10, 9, minute, tzinfo=IST).timestamp())
        rows.append({
            "timestamp": stamp, "open": 100, "high": 102,
            "low": 99, "close": 101, "volume": 100,
        })

    assert stream.record_history_bootstrap(symbol, 1, rows, replace_existing=True) == 5
    history = stream.history_bootstrap_snapshot(symbol, 1)
    assert history["completed_candles"] == 5
    assert all(row["source"] == "FYERS_HISTORY_BOOTSTRAP"
               for row in stream._history_candles[(symbol, 1)].values())
    assert stream.candle_snapshot(symbol, 1, completed_only=False) == []
    assert stream.candle_snapshot(symbol, 5, completed_only=False) == []
    assert stream.candle_snapshot(symbol, 15, completed_only=False) == []
    live_state = stream.snapshot()
    assert live_state["local_1m_candle_symbols"] == 0
    assert live_state["local_1m_completed_symbols"] == 0


def test_validated_history_bootstrap_is_separate_from_tick_built_candles(monkeypatch):
    now = datetime(2026, 12, 8, 12, 10, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    key = ("NSE:RELIANCE-EQ", 5)
    with stream._LOCK:
        stream._history_candles.pop(key, None)
        stream._candles.pop(key, None)

    rows = [
        {"timestamp": int(datetime(2026, 12, 8, 12, 0, tzinfo=IST).timestamp()),
         "open": "100", "high": "102", "low": "99", "close": "101", "volume": "500"},
        # This bar has not completed yet and must not count as bootstrap coverage.
        {"timestamp": int(datetime(2026, 12, 8, 12, 10, tzinfo=IST).timestamp()),
         "open": "101", "high": "103", "low": "100", "close": "102", "volume": "600"},
        # Invalid OHLC must be rejected even if the caller is buggy.
        {"timestamp": int(datetime(2026, 12, 8, 11, 55, tzinfo=IST).timestamp()),
         "open": "100", "high": "98", "low": "99", "close": "101", "volume": "500"},
    ]
    assert stream.record_history_bootstrap("NSE:RELIANCE-EQ", 5, rows) == 1
    bootstrap = stream.history_bootstrap_snapshot("NSE:RELIANCE-EQ", 5)
    assert bootstrap["completed_candles"] == 1
    assert bootstrap["latest_completed_age_seconds"] == 300.0
    assert bootstrap["source"] == "FYERS_HISTORY_BOOTSTRAP"
    cached = stream._history_candles[key][int(datetime(2026, 12, 8, 12, 0, tzinfo=IST).timestamp())]
    assert cached["volume_baseline_valid"] is False
    assert cached["volume_source"] == "FYERS_HISTORY_VOLUME_NOT_TOD_BASELINE"
    assert stream.candle_snapshot("NSE:RELIANCE-EQ", 5, completed_only=False) == []


def test_history_bootstrap_refresh_atomically_preserves_validated_prefix(monkeypatch):
    now = datetime(2026, 12, 8, 12, 10, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    key = ("NSE:RELIANCE-EQ", 5)
    old_stamp = int(datetime(2026, 12, 8, 11, 55, tzinfo=IST).timestamp())
    fresh_stamp = int(datetime(2026, 12, 8, 12, 5, tzinfo=IST).timestamp())
    with stream._LOCK:
        stream._history_candles[key] = {
            old_stamp: {
                "timestamp": old_stamp, "open": 100, "high": 101, "low": 99,
                "close": 100, "volume": 100, "complete": True,
                "volume_baseline_valid": False,
                "volume_source": "FYERS_HISTORY_VOLUME_NOT_TOD_BASELINE",
                "source": "FYERS_HISTORY_BOOTSTRAP",
            }
        }

    fresh = [{
        "timestamp": fresh_stamp, "open": 101, "high": 103, "low": 100,
        "close": 102, "volume": 250,
    }]
    assert stream.record_history_bootstrap(
        "NSE:RELIANCE-EQ", 5, fresh, replace_existing=True
    ) == 1
    rebuilt = stream.history_bootstrap_snapshot("NSE:RELIANCE-EQ", 5)
    assert rebuilt["completed_candles"] == 2
    assert rebuilt["latest_completed_timestamp"] == fresh_stamp
    assert old_stamp in stream._history_candles[key]
    assert stream._history_candles[key][fresh_stamp]["source"] == "FYERS_HISTORY_BOOTSTRAP"

    # Empty/invalid refreshes must not erase the last validated bootstrap.
    assert stream.record_history_bootstrap(
        "NSE:RELIANCE-EQ", 5, [], replace_existing=True
    ) == 0
    preserved = stream.history_bootstrap_snapshot("NSE:RELIANCE-EQ", 5)
    assert preserved["completed_candles"] == 2
    assert preserved["latest_completed_timestamp"] == fresh_stamp


def test_history_bootstrap_rejects_out_of_session_and_unknown_symbols(monkeypatch):
    now = datetime(2026, 12, 8, 12, 10, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    before_open = int(datetime(2026, 12, 8, 8, 55, tzinfo=IST).timestamp())
    after_close = int(datetime(2026, 12, 8, 15, 30, tzinfo=IST).timestamp())
    rows = [
        {"timestamp": before_open, "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10},
        {"timestamp": after_close, "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10},
    ]
    assert stream.record_history_bootstrap("NSE:RELIANCE-EQ", 5, rows) == 0
    assert stream.record_history_bootstrap("NSE:UNKNOWN-EQ", 5, [{
        "timestamp": int(datetime(2026, 12, 8, 12, 0, tzinfo=IST).timestamp()),
        "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10,
    }]) == 0


def test_single_last_trade_quantity_does_not_claim_one_minute_volume_baseline(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._last_volume_timestamp.clear()
        stream._state["connected"] = True
        stream._state["recovery_required"] = False

    assert stream.handle_message({
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100,
        "last_traded_time": stamp, "vol_traded_today": 5000,
        "last_traded_qty": 25,
    }) is True
    bar = stream.candle_snapshot(
        "NSE:RELIANCE-EQ", 1, completed_only=False
    )[0]
    assert bar["volume"] == 25
    assert bar["volume_baseline_valid"] is False
    assert bar["volume_source"] == "FYERS_LAST_TRADE_QTY_PARTIAL"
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

    monkeypatch.setattr(stream, "quote_snapshot", quote_snapshot)
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert len(rows) == 1
    assert rows[0]["source"] == "FYERS_DATA_SOCKET"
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


def test_index_symbol_creates_observed_one_minute_source_without_volume_or_partial_aggregates(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._last_observation_timestamp.clear()
    message = {
        "type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 26000,
        "exch_feed_time": stamp,
    }
    assert stream.handle_message(message) is True
    one = stream.candle_snapshot("NSE:NIFTY50-INDEX", 1, completed_only=False)
    assert len(one) == 1
    assert one[0]["source"] == "FYERS_SOCKET_1M"
    assert one[0]["volume"] == 0
    assert one[0]["volume_source"] == "NOT_APPLICABLE_INDEX_NO_VOLUME"
    assert stream.candle_snapshot("NSE:NIFTY50-INDEX", 5, completed_only=False) == []
    assert stream.candle_snapshot("NSE:NIFTY50-INDEX", 15, completed_only=False) == []
def test_strategy_history_uses_validated_local_session_bars(monkeypatch):
    from datetime import timedelta
    from services import fyers_history as history

    now = datetime(2026, 12, 4, 9, 36, tzinfo=IST)
    previous = int((now - timedelta(days=1)).timestamp())
    current = int(datetime(2026, 12, 4, 9, 30, tzinfo=IST).timestamp())
    monkeypatch.setattr(history, "fetch_history", lambda *a, **k: [
        {"timestamp": previous, "open": "99", "high": "101", "low": "98", "close": "100", "volume": "500"},
        {"timestamp": current, "open": "100", "high": "102", "low": "99", "close": "101", "volume": "900"},
    ])
    monkeypatch.setattr(stream, "snapshot", lambda: {"connected": True, "recovery_required": False})
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [
        {"timestamp": current, "open": 101, "high": 103, "low": 100, "close": 102,
         "volume": 250, "ticks": 4, "complete": True, "volume_baseline_valid": True,
         "all_constituents_socket_observed": True}
    ])
    rows = history.fetch_strategy_history("RELIANCE", "5", 20, now=now)
    assert [row["timestamp"] for row in rows] == [previous, current]
    assert rows[-1]["close"] == "102"
    # Current-session equity OHLCV comes from the canonical local 1m -> 5m
    # aggregation; provider history must not overwrite its volume.
    assert rows[-1]["volume"] == "250"


def test_stale_socket_quote_uses_rest_recovery(monkeypatch):
    now = int(time.time())
    monkeypatch.setattr(stream, "quote_snapshot", lambda symbol, max_age_seconds=15.0: {
        "symbol": symbol, "ltp": 100.0, "bid": 99.98, "ask": 100.02,
        "volume": 10000, "last_trade_timestamp": now - 120,
        "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
    })
    calls = []
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: calls.append(symbols) or [])
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert calls == [["NSE:RELIANCE-EQ"]]
    assert rows[0]["source"] == "FYERS_REST_FALLBACK_UNAVAILABLE"
    assert rows[0]["entry_eligible"] is False


def test_mixed_stream_coverage_rest_recovers_only_missing_symbol(monkeypatch):
    now = int(time.time())
    def quote_snapshot(symbol, max_age_seconds=15.0):
        if symbol == "NSE:INFY-EQ":
            return None
        return {
            "symbol": symbol, "ltp": 100.0, "bid": 99.98, "ask": 100.02,
            "volume": 10000, "last_trade_timestamp": now,
            "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
        }
    calls = []
    monkeypatch.setattr(stream, "quote_snapshot", quote_snapshot)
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
    assert rows[0]["source"] == "FYERS_DATA_SOCKET"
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


def test_strategy_history_does_not_overlay_socket_bars_after_reconnect_gap(monkeypatch):
    from datetime import timedelta
    from services import fyers_history as history

    now = datetime(2026, 12, 4, 9, 36, tzinfo=IST)
    previous = int((now - timedelta(days=1)).timestamp())
    current = int(datetime(2026, 12, 4, 9, 30, tzinfo=IST).timestamp())
    monkeypatch.setattr(history, "fetch_history", lambda *a, **k: [
        {"timestamp": previous, "open": "99", "high": "101", "low": "98", "close": "100", "volume": "500"},
        {"timestamp": current, "open": "100", "high": "102", "low": "99", "close": "101", "volume": "900"},
    ])
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": True
    })
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [{
        "timestamp": current, "open": 101, "high": 103, "low": 100, "close": 102,
        "volume": 250, "ticks": 4, "complete": True, "volume_baseline_valid": True
    }])
    rows = history.fetch_strategy_history("RELIANCE", "5", 20, now=now)
    # A reconnect gap invalidates all same-session local bars, and provider
    # intraday tails are not promoted as equity live-session inputs.
    assert rows[-1]["timestamp"] == previous
    assert rows[-1]["close"] == "100"
    assert rows[-1]["volume"] == "500"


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
    assert health["candles"]["5m"]["candles"] == 0
    assert health["candles"]["5m"]["completed_candles"] == 0
    assert health["candles"]["5m"]["in_progress_candles"] == 0
    assert health["candle_trace"]["last_event"] == "accepted"
    assert state["local_5m_candle_symbols"] == 0
    assert state["local_5m_completed_symbols"] == 0
    assert state["candle_diagnostics"]["accepted_ticks"] == 1
    assert state["candle_diagnostics"]["bars_created"] == 1


def test_scanner_15m_snapshot_reuses_data_feed_current_session_bars(monkeypatch):
    from datetime import timedelta
    from services import strategy_engine

    now = datetime(2026, 12, 8, 12, 20, tzinfo=IST)
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False,
    })
    previous_day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    historical = [
        {"timestamp": int((previous_day + timedelta(minutes=5 * i)).timestamp()),
         "open": 100 + i, "high": 102 + i, "low": 99 + i,
         "close": 101 + i, "volume": 100}
        for i in range(3)
    ]
    # Deliberately include today's provider 5m bars: the Data Feed's canonical
    # 15m candle must replace them, not be aggregated a second time.
    today_five_minute = [
        {"timestamp": int((now.replace(hour=12, minute=0) + timedelta(minutes=5 * i)).timestamp()),
         "open": 110 + i, "high": 112 + i, "low": 109 + i,
         "close": 111 + i, "volume": 200}
        for i in range(3)
    ]
    current_15m = {
        "timestamp": int(now.replace(hour=12, minute=0).timestamp()),
        "open": 110, "high": 114, "low": 109, "close": 113,
        "volume": 600, "complete": True, "volume_baseline_valid": True,
        "volume_integrity_invalidated": False,
        "all_constituents_socket_observed": True, "ticks": 15,
    }
    monkeypatch.setattr(stream, "candle_snapshot", lambda symbol, minutes, completed_only=True:
                        [dict(current_15m)] if symbol == "NSE:RELIANCE-EQ" and minutes == 15 else [])
    aggregated_inputs = []
    original = strategy_engine.aggregate_15m

    def record_aggregate(rows):
        rows = list(rows)
        aggregated_inputs.append(rows)
        return original(rows)

    monkeypatch.setattr(strategy_engine, "aggregate_15m", record_aggregate)
    result = stream.strategy_15m_snapshot(
        "NSE:RELIANCE-EQ", historical + today_five_minute, now=now
    )

    assert len(aggregated_inputs) == 1
    assert len(aggregated_inputs[0]) == 3
    assert all(row["timestamp"] < int(datetime(2026, 12, 8, 0, 0, tzinfo=IST).timestamp())
               for row in aggregated_inputs[0])
    assert len(result) == 2
    assert result[-1]["timestamp"] == current_15m["timestamp"]
    assert result[-1]["close"] == 113
    assert result[-1]["volume"] == 600


def test_scanner_15m_snapshot_rejects_equity_candles_without_valid_volume_baseline(monkeypatch):
    now = datetime(2026, 12, 8, 12, 20, tzinfo=IST)
    partial = {
        "timestamp": int(now.replace(hour=12, minute=0).timestamp()),
        "open": 100, "high": 101, "low": 99, "close": 100, "volume": 10,
        "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": False,
    }
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [partial])
    assert stream.strategy_15m_snapshot("NSE:RELIANCE-EQ", [], now=now) == []
def test_scanner_15m_snapshot_does_not_promote_current_5m_history_to_live_15m(monkeypatch):
    from datetime import timedelta

    now = datetime(2026, 12, 8, 12, 20, tzinfo=IST)
    start = now.replace(hour=12, minute=0)
    provider_rows = [
        {"timestamp": int((start + timedelta(minutes=5 * i)).timestamp()),
         "open": str(100 + i), "high": str(102 + i), "low": str(99 + i),
         "close": str(101 + i), "volume": "500"}
        for i in range(3)
    ]
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [])
    assert stream.strategy_15m_snapshot("NSE:RELIANCE-EQ", provider_rows, now=now) == []


def test_snapshot_reports_only_complete_same_session_5m_derived_15m_buckets(monkeypatch):
    import threading

    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    now = datetime(2026, 12, 9, 12, 38, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: now)
    symbol = "NSE:RELIANCE-EQ"
    key = (symbol, 5)
    with stream._LOCK:
        stream._history_candles.pop(key, None)
        stream._candles.pop((symbol, 15), None)
        stream._quotes.clear()
        stream._state.update(connected=True, recovery_required=False)
    base = int(datetime(2026, 12, 9, 12, 15, tzinfo=IST).timestamp())
    rows = [
        {"timestamp": base + offset, "open": 100, "high": 102, "low": 99,
         "close": 101, "volume": 500}
        for offset in (0, 300, 600)
    ]
    assert stream.record_history_bootstrap(symbol, 5, rows) == 3
    stream._validate_completed_candles([symbol], now_epoch=now)
    quality = stream.snapshot()["symbol_health"][symbol]["candles"]["15m"]["history_derived_from_5m"]
    assert quality["completed_candles"] == 1
    assert quality["latest_completed_timestamp"] == base
    assert quality["latest_completed_age_seconds"] == 480.0
    assert quality["source"] == "FYERS_HISTORY_5M_DERIVED_15M"
    assert quality["constituent_count"] == 3

    with stream._LOCK:
        stream._history_candles[key].pop(base + 300, None)
    stream._validate_completed_candles([symbol], now_epoch=now)
    incomplete = stream.snapshot()["symbol_health"][symbol]["candles"]["15m"]["history_derived_from_5m"]
    assert incomplete["completed_candles"] == 0
    assert incomplete["source"] is None
    with stream._LOCK:
        stream._history_candles.pop(key, None)
        stream._candles.pop((symbol, 15), None)
        stream._quotes.clear()


@pytest.mark.parametrize("feed_time,reason", [
    (None, None),
    ("invalid", "INVALID_INDEX_EXCHANGE_FEED_TIME"),
])
def test_index_feed_timestamp_validation_rejects_malformed_value(monkeypatch, feed_time, reason):
    now = int(datetime(2026, 12, 9, 12, 0, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._quotes.pop("NSE:NIFTY50-INDEX", None)
        stream._candles.pop(("NSE:NIFTY50-INDEX", 5), None)
        stream._last_observation_timestamp.pop("NSE:NIFTY50-INDEX", None)
        stream._state.update(connected=True, recovery_required=False)
    message = {"type": "if", "symbol": "NSE:NIFTY50-INDEX", "ltp": 25000}
    if feed_time is not None:
        message["exch_feed_time"] = feed_time
    accepted = stream.handle_message(message)
    if reason is None:
        assert accepted is True
        quote = stream.quote_snapshot("NSE:NIFTY50-INDEX")
        assert quote["timestamp_source"] == "SOCKET_RECEIVE_TIME"
        assert quote["candle_eligible"] is False
        assert quote["candle_skip_reason"] == "MISSING_INDEX_EXCHANGE_FEED_TIME"
        assert stream.candle_snapshot(
            "NSE:NIFTY50-INDEX", 1, completed_only=False,
        ) == []
    else:
        assert accepted is False
        assert stream.quote_snapshot("NSE:NIFTY50-INDEX") is None
        assert stream.snapshot()["candle_diagnostics"]["rejections_by_reason"][reason] == 1


def test_first_observed_partial_minute_is_not_used_in_5m_aggregation(monkeypatch):
    start = int(datetime(2026, 12, 9, 9, 15, tzinfo=IST).timestamp())
    # The socket connected after this minute had already begun.
    monkeypatch.setattr(stream.time, "time", lambda: start + 75)
    with stream._LOCK:
        stream._socket_diagnostics["last_connect_at"] = start + 20
        stream._candles.pop(("NSE:RELIANCE-EQ", 1), None)
        stream._candles.pop(("NSE:RELIANCE-EQ", 5), None)
        stream._five_minute_volume_buckets.pop(("NSE:RELIANCE-EQ", start - (start % 300)), None)

    stream._update_candles(
        "NSE:RELIANCE-EQ", 100.0, 1000, start + 30, 10,
        timestamp_source="EXCHANGE_LAST_TRADE_TIME",
    )
    with stream._LOCK:
        minute = dict(stream._candles[("NSE:RELIANCE-EQ", 1)][start])
    assert minute["complete"] is False
    assert minute["minute_coverage_valid"] is False
    assert minute["minute_coverage_reason"] == "SOCKET_CONNECTED_AFTER_MINUTE_START_OR_UNKNOWN"

    bucket = start - (start % 300)
    rows = [
        {
            "timestamp": stamp, "open": 100.0, "high": 100.0,
            "low": 100.0, "close": 100.0, "volume": 1, "ticks": 1,
            "complete": True, "minute_coverage_valid": True,
            "source": "FYERS_SOCKET_1M",
        }
        for stamp in range(bucket, bucket + 300, 60)
    ]
    rows[0] = minute
    aggregated = stream._aggregate_minute_rows(
        "NSE:RELIANCE-EQ", 5, rows, start + 600,
    )
    assert aggregated[bucket]["complete"] is False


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
    assert diagnostics["callback_duration_ms_last"] >= 0
    assert diagnostics["callback_duration_ms_max"] >= diagnostics["callback_duration_ms_last"]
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



def test_sdk_auto_reconnect_starts_clean_candle_generation(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {100: {"timestamp": 100}}
        stream._candles[(symbol, 5)] = {100: {"timestamp": 100}}
        stream._history_candles[(symbol, 5)] = {100: {"timestamp": 100}}
        stream._quotes[symbol] = {"ltp": 100}
        stream._state.update(
            connected=False, recovery_required=True,
            reconnect_gap_detected=True, feed_generation=12,
        )

    assert stream._begin_reconnect_generation_if_needed() is True

    with stream._LOCK:
        assert (symbol, 1) not in stream._candles
        assert (symbol, 5) not in stream._candles
        assert (symbol, 5) not in stream._history_candles
        assert symbol not in stream._quotes
        assert stream._state["feed_generation"] == 13
        assert stream._state["reconnect_gap_detected"] is False
        assert stream._state["recovery_required"] is True
        assert stream._state["status"] == "BOOTSTRAPPING"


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


def test_strategy_15m_snapshot_does_not_bypass_reconnect_gap(monkeypatch):
    now = datetime(2026, 12, 8, 12, 20, tzinfo=IST)
    socket_bar = {
        "timestamp": int(now.replace(hour=12, minute=0).timestamp()),
        "open": 100, "high": 102, "low": 99, "close": 101, "volume": 500,
        "complete": True, "volume_baseline_valid": True,
        "volume_integrity_invalidated": False,
        "all_constituents_socket_observed": True, "ticks": 15,
    }
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": True,
    })
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [socket_bar])
    assert stream.strategy_15m_snapshot("NSE:RELIANCE-EQ", [], now=now) == []


def test_strategy_15m_snapshot_rejects_history_mixed_index_bar(monkeypatch):
    now = datetime(2026, 12, 8, 12, 20, tzinfo=IST)
    row = {
        "timestamp": int(now.replace(hour=12, minute=0).timestamp()),
        "open": 100, "high": 102, "low": 99, "close": 101,
        "volume": 0, "complete": True, "volume_baseline_valid": False,
        "volume_integrity_invalidated": False, "ticks": 15,
        "all_constituents_socket_observed": False,
    }
    monkeypatch.setattr(stream, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [dict(row)])
    assert stream.strategy_15m_snapshot(
        "NSE:NIFTY50-INDEX", [], now=now
    ) == []

    row["all_constituents_socket_observed"] = True
    monkeypatch.setattr(stream, "candle_snapshot", lambda *a, **k: [dict(row)])
    accepted = stream.strategy_15m_snapshot(
        "NSE:NIFTY50-INDEX", [], now=now
    )
    assert len(accepted) == 1
    assert accepted[0]["timestamp"] == row["timestamp"]


def test_startup_candle_reset_discards_stored_generation_from_active_memory():
    symbol = "NSE:RELIANCE-EQ"
    with stream._LOCK:
        stream._candles[(symbol, 5)] = {
            1796558400: {"timestamp": 1796558400, "open": 100, "high": 101,
                         "low": 99, "close": 100, "volume": 500, "complete": True}
        }
        stream._history_candles[(symbol, 5)] = {
            1796558400: {"timestamp": 1796558400, "open": 100, "high": 101,
                         "low": 99, "close": 100, "volume": 500, "complete": True}
        }
        stream._last_day_volume[symbol] = 500
        stream._last_volume_date[symbol] = "2026-12-10"
        stream._last_volume_timestamp[symbol] = 1796558400
        stream._last_trade_timestamp[symbol] = 1796558400
        stream._last_observation_timestamp[symbol] = 1796558400
        stream._candle_trace["accepted_ticks"] = 12
        stream._candle_trace["symbols"] = {symbol: {"accepted_ticks": 12}}

    stream._reset_active_candle_state_for_startup()

    with stream._LOCK:
        assert stream._candles == {}
        assert stream._history_candles == {}
        assert stream._last_day_volume == {}
        assert stream._last_volume_date == {}
        assert stream._last_volume_timestamp == {}
        assert stream._last_trade_timestamp == {}
        assert stream._last_observation_timestamp == {}
        assert stream._candle_trace["accepted_ticks"] == 0
        assert stream._candle_trace["symbols"] == {}



def test_repeated_same_trade_update_does_not_invalidate_verified_volume_baseline(monkeypatch):
    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    symbol = "NSE:RELIANCE-EQ"
    start = stamp - stamp % 300
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 5)
    with stream._LOCK:
        stream._candles.clear()
        minute_start = stamp - (stamp % 60)
        stream._candles[(symbol, 1)] = {minute_start: {
            "timestamp": minute_start, "open": 100.0, "high": 100.1, "low": 100.0,
            "close": 100.1, "volume": 25, "ticks": 1, "complete": False,
            "contiguous_from_previous": True, "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
            "volume_source": "FYERS_LAST_TRADE_QTY_VERIFIED",
            "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
            "source": "FYERS_SOCKET_1M",
        }}
        stream._last_day_volume[symbol] = 5025
        stream._last_volume_date[symbol] = "2026-12-04"
        stream._last_volume_timestamp[symbol] = stamp
        stream._last_trade_timestamp[symbol] = stamp
        stream._state["connected"] = True
        stream._state["recovery_required"] = False
    result = stream.handle_message({"type":"sf","symbol":symbol,"ltp":100.1,
        "last_traded_time":stamp,"vol_traded_today":5025,"last_traded_qty":25})
    assert result is True
    after = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert after["volume_baseline_valid"] is True
    assert after["volume"] == 25
    assert after["volume_source"] == "FYERS_LAST_TRADE_QTY_VERIFIED"
    # No derived 5m candle is created until a completed 1m source exists.
    assert stream.candle_snapshot(symbol, 5, completed_only=False) == []


def test_5m_then_15m_aggregate_1m_ohlc_and_verified_5m_volume(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 901
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles.pop((symbol, 15), None)
        stream._candle_trace["bars_created"] = 0
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100 + offset, "high": 102 + offset,
                "low": 99 + offset, "close": 101 + offset,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
                "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
            }
            for offset in range(15)
        }
        for bucket_offset in range(3):
            bucket = base + bucket_offset * 300
            stream._five_minute_volume_buckets[(symbol, bucket)] = {
                "bucket_timestamp": bucket, "volume": 50,
                "baseline_valid": True, "integrity_invalidated": False,
                "reason": "VALIDATED_EXACT_5M_OPENING_DELTA",
                "anchor_cumulative_volume": 1000 + bucket_offset * 50,
                "last_cumulative_volume": 1050 + bucket_offset * 50,
                "observation_count": 5,
            }

    build_order = []
    original_5m = stream._aggregate_minute_rows
    original_15m = stream._aggregate_five_minute_rows

    def build_5m(symbol_arg, minutes, rows, now_epoch, *, volume_states=None):
        build_order.append(("5m", symbol_arg))
        return original_5m(
            symbol_arg, minutes, rows, now_epoch, volume_states=volume_states,
        )

    def build_15m(symbol_arg, rows, now_epoch):
        build_order.append(("15m", symbol_arg))
        assert (symbol_arg, 5) in stream._candles
        return original_15m(symbol_arg, rows, now_epoch)

    monkeypatch.setattr(stream, "_aggregate_minute_rows", build_5m)
    monkeypatch.setattr(stream, "_aggregate_five_minute_rows", build_15m)
    stream._rebuild_derived_candles(symbol)

    five = stream.candle_snapshot(symbol, 5, completed_only=False)
    fifteen = stream.candle_snapshot(symbol, 15, completed_only=False)
    assert build_order == [("5m", symbol), ("15m", symbol)]
    assert len(five) == 3
    assert [row["volume"] for row in five] == [50, 50, 50]
    assert all(row["complete"] is True for row in five)
    assert five[0]["open"] == 100
    assert five[0]["close"] == 105
    assert five[0]["high"] == 106
    assert five[0]["low"] == 99
    assert len(fifteen) == 1
    assert fifteen[0]["volume"] == 150
    assert fifteen[0]["open"] == 100
    assert fifteen[0]["close"] == 115
    assert fifteen[0]["high"] == 116
    assert fifteen[0]["low"] == 99
    assert fifteen[0]["complete"] is True
    assert fifteen[0]["volume_baseline_valid"] is True


def test_initial_candle_pass_waits_for_completed_1m_source(monkeypatch):
    import threading

    symbols = ("NSE:AAA-EQ", "NSE:BBB-EQ")
    monkeypatch.setattr(stream, "WATCHLIST", {symbol: symbol for symbol in symbols})
    monkeypatch.setattr(stream, "_SYMBOLS", symbols)
    monkeypatch.setattr(stream, "_SYMBOL_EVENT_LOCKS", {symbol: threading.RLock() for symbol in symbols})
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_CANDLE_BUILD_STATE", {
        "active_symbol": None, "last_symbol": None, "stage": "IDLE",
        "started_at": None, "completed_at": None,
        "initial_pass_complete": False, "initial_pass_symbols_checked": 0,
        "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
        "initial_pass_started_at": None, "initial_pass_completed_at": None,
        "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
        "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
        "phase_timings": {}, "between_passes_ms": {},
    })
    monkeypatch.setattr(stream, "_candles", {})
    monkeypatch.setattr(stream, "_last_finalized_minute_boundary", {})
    monkeypatch.setattr(stream.time, "time", lambda: 1_800_000_000.0)

    calls = []
    monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked",
                        lambda symbol: calls.append(("5m", symbol)))
    monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked",
                        lambda symbol: calls.append(("15m", symbol)))

    stream._finalize_due_candles()

    assert calls == []
    assert stream._CANDLE_BUILD_STATE["initial_pass_complete"] is False
    assert stream._CANDLE_BUILD_STATE["stage"] == "WAITING_FOR_1M_SOURCE"


def test_initial_candle_pass_does_not_wait_for_full_universe_history_bootstrap(monkeypatch):
    import threading

    symbols = ("NSE:AAA-EQ", "NSE:BBB-EQ")
    stamp = 1_800_000_000
    monkeypatch.setattr(stream, "WATCHLIST", {symbol: symbol for symbol in symbols})
    monkeypatch.setattr(stream, "_SYMBOLS", symbols)
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_CANDLE_BUILD_STATE", {
        "active_symbol": None, "last_symbol": None, "stage": "IDLE",
        "started_at": None, "completed_at": None,
        "initial_pass_complete": False, "initial_pass_symbols_checked": 0,
        "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
        "initial_pass_started_at": None, "initial_pass_completed_at": None,
        "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
        "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
        "phase_timings": {}, "between_passes_ms": {},
    })
    monkeypatch.setattr(stream, "_candles", {
        (symbols[0], 1): {stamp: {
            "timestamp": stamp, "open": 100, "high": 101,
            "low": 99, "close": 100, "volume": 10,
            "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": True,
            "minute_coverage_valid": True,
        }}
    })
    monkeypatch.setattr(stream, "_last_finalized_minute_boundary", {})
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 61)
    monkeypatch.setattr(stream, "_initial_1m_history_pass_ready", lambda: False)
    calls = []
    monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked",
                        lambda symbol: calls.append(("5m", symbol)))
    monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked",
                        lambda symbol: calls.append(("15m", symbol)))

    stream._finalize_due_candles()

    assert calls == [("5m", symbols[0]), ("15m", symbols[0])]
    assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"] == {
        "1m": 2, "5m": 1, "15m": 1,
    }
    assert stream._CANDLE_BUILD_STATE["initial_pass_complete"] is True
    assert stream._CANDLE_BUILD_STATE["stage"] == "INITIAL_PASS_COMPLETE"
    assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"] == {
        "1m": 2, "5m": 1, "15m": 1,
    }


def test_initial_candle_build_finishes_timeframes_in_separate_universe_passes(monkeypatch):
    import threading

    symbols = ("NSE:AAA-EQ", "NSE:BBB-EQ", "NSE:CCC-EQ")
    stamp = 1_800_000_000
    monkeypatch.setattr(stream, "WATCHLIST", {symbol: symbol for symbol in symbols})
    monkeypatch.setattr(stream, "_SYMBOLS", symbols)
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_CANDLE_BUILD_STATE", {
        "active_symbol": None, "last_symbol": None, "stage": "IDLE",
        "started_at": None, "completed_at": None,
        "initial_pass_complete": False, "initial_pass_symbols_checked": 0,
        "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
        "initial_pass_started_at": None, "initial_pass_completed_at": None,
        "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
        "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
        "phase_timings": {}, "between_passes_ms": {},
    })
    monkeypatch.setattr(stream, "_candles", {
        (symbols[0], 1): {
            stamp: {
                "timestamp": stamp, "open": 100, "high": 101,
                "low": 99, "close": 100, "volume": 10,
                "ticks": 1, "source": "FYERS_SOCKET_1M", "complete": True,
                "minute_coverage_valid": True,
            }
        }
    })
    monkeypatch.setattr(stream, "_last_finalized_minute_boundary", {})
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 61)
    calls = []

    def build_5m(symbol):
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["1m"] == len(symbols)
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["15m"] == 0
        calls.append(("5m", symbol))

    def build_15m(symbol):
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["5m"] == 1
        calls.append(("15m", symbol))

    monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked", build_5m)
    monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked", build_15m)
    stream._finalize_due_candles()

    # Only the symbol with a completed 1m source is rebuilt at higher frames.
    assert calls == [("5m", symbols[0]), ("15m", symbols[0])]
    assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"] == {
        "1m": 3, "5m": 1, "15m": 1,
    }
    assert stream._CANDLE_BUILD_STATE["initial_pass_complete"] is True
    assert stream._CANDLE_BUILD_STATE["stage"] == "INITIAL_PASS_COMPLETE"


def test_every_live_update_uses_universe_wide_timeframe_passes(monkeypatch):
    import threading

    symbols = ("NSE:AAA-EQ", "NSE:BBB-EQ", "NSE:CCC-EQ")
    first = 1_800_000_000
    latest = first + 60
    monkeypatch.setattr(stream, "WATCHLIST", {symbol: symbol for symbol in symbols})
    monkeypatch.setattr(stream, "_SYMBOLS", symbols)
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_CANDLE_BUILD_STATE", {
        "active_symbol": None, "last_symbol": None, "stage": "INITIAL_PASS_COMPLETE",
        "started_at": None, "completed_at": None,
        "initial_pass_complete": True, "initial_pass_symbols_checked": 3,
        "timeframe_symbols_checked": {"1m": 3, "5m": 3, "15m": 3},
        "initial_pass_started_at": first, "initial_pass_completed_at": first + 10,
        "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
        "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
        "phase_timings": {}, "between_passes_ms": {},
    })
    monkeypatch.setattr(stream, "_candles", {
        (symbols[0], 1): {
            first: {
                "timestamp": first, "source": "FYERS_SOCKET_1M",
                "complete": True, "minute_coverage_valid": True,
            },
            latest: {
                "timestamp": latest, "source": "FYERS_SOCKET_1M",
                "complete": True, "minute_coverage_valid": True,
            },
        }
    })
    monkeypatch.setattr(stream, "_last_finalized_minute_boundary", {symbols[0]: first})
    monkeypatch.setattr(stream.time, "time", lambda: latest + 61)
    calls = []

    def build_5m(symbol):
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["1m"] == 3
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["15m"] == 0
        calls.append(("5m", symbol))

    def build_15m(symbol):
        # Only one symbol has a newly completed 1m boundary in this cycle.
        assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"]["5m"] == 1
        calls.append(("15m", symbol))

    monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked", build_5m)
    monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked", build_15m)
    stream._finalize_due_candles()

    # No unchanged symbols are sent through the derived builders.
    assert calls == [("5m", symbols[0]), ("15m", symbols[0])]
    assert stream._CANDLE_BUILD_STATE["timeframe_symbols_checked"] == {
        "1m": 3, "5m": 1, "15m": 1,
    }
    assert stream._CANDLE_BUILD_STATE["initial_pass_complete"] is True
    assert stream._CANDLE_BUILD_STATE["stage"] == "IDLE"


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
    assert diagnostic["consecutive_completed_source_count"] == 0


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

def test_derived_candle_diagnostic_marks_built_completed_5m_as_ready(monkeypatch):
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
                "open": 100 + offset, "high": 101 + offset,
                "low": 99 + offset, "close": 100 + offset,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in range(5)
        }
    stream._rebuild_5m_candles_unlocked(symbol)
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)
    assert diagnostic["status"] == "READY"
    assert diagnostic["reason"] == "COMPLETED_LOCAL_CANDLE_BUILT"
    assert diagnostic["missing_source_timestamps"] == []


def test_missing_1m_constituent_keeps_5m_and_15m_aggregates_incomplete(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: base + 901)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles.pop((symbol, 15), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100, "high": 101, "low": 99, "close": 100,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
                "timestamp_source": "EXCHANGE_LAST_TRADE_TIME",
            }
            for offset in range(15) if offset != 2
        }

    stream._rebuild_derived_candles(symbol)
    five = stream.candle_snapshot(symbol, 5, completed_only=False)
    fifteen = stream.candle_snapshot(symbol, 15, completed_only=False)
    first_five = next(row for row in five if row["timestamp"] == base)
    assert first_five["constituent_count"] == 4
    assert first_five["expected_constituent_count"] == 5
    assert first_five["complete"] is False
    # A 15m aggregate is built from three 5m source candles, not by
    # flattening fourteen 1m rows into a synthetic 15m source.
    assert fifteen[0]["constituent_count"] == 3
    assert fifteen[0]["expected_constituent_count"] == 3
    assert fifteen[0]["complete"] is False
    completed_five = stream.candle_snapshot(symbol, 5, completed_only=True)
    assert [row["timestamp"] for row in completed_five] == [base + 300, base + 600]
    assert stream.candle_snapshot(symbol, 15, completed_only=True) == []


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


def test_completed_one_minute_snapshot_does_not_need_a_later_trade(monkeypatch):
    stamp = int(datetime(2026, 12, 8, 12, 0, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 61)
    symbol = "NSE:RELIANCE-EQ"
    start = stamp - stamp % 60
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {
            start: {
                "timestamp": start, "open": 100, "high": 101, "low": 99,
                "close": 100, "volume": 0, "ticks": 1, "complete": False,
                "minute_coverage_valid": True, "source": "FYERS_SOCKET_1M",
                "volume_baseline_valid": False,
            }
        }
    assert stream.candle_snapshot(symbol, 1, completed_only=True) == []
    assert stream._finalize_completed_one_minute_bars() == 1
    rows = stream.candle_snapshot(symbol, 1, completed_only=True)
    assert len(rows) == 1
    assert rows[0]["complete"] is True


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



def test_derived_rebuild_waits_for_symbol_event_lock():
    import threading

    symbol = "NSE:RELIANCE-EQ"
    completed = threading.Event()

    def rebuild():
        stream._rebuild_derived_candles(symbol)
        completed.set()

    with stream._SYMBOL_EVENT_LOCKS[symbol]:
        worker = threading.Thread(target=rebuild, daemon=True)
        worker.start()
        assert completed.wait(0.05) is False
    assert completed.wait(2.0) is True
    worker.join(timeout=1.0)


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
    try:
        matched = stream.strategy_candle_bundle(symbol, [dict(five)], now=now)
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
            symbol, [dict(five)], now=now, include_volume_diagnostics=False)
        assert price_only["synchronized"] is True
        assert "current_5m_volume_verified" not in price_only
        assert "current_5m_volume_unverified_timestamps" not in price_only
        assert "current_5m_volume_diagnostics" not in price_only
        # Price-valid canonical bars remain available; the scanner applies
        # this symbol's volume gate only after preliminary watchlist selection.

        changed = {**five, "close": 100.5}
        mismatch = stream.strategy_candle_bundle(symbol, [changed], now=now)
        assert mismatch["synchronized"] is False
        assert mismatch["reason"] == "SCANNER_5M_SNAPSHOT_DIFFERS_FROM_CANONICAL_FEED"

        with stream._LOCK:
            stream._state["recovery_required"] = True
        blocked = stream.strategy_candle_bundle(symbol, [dict(five)], now=now)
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
        "complete": True, "volume_baseline_valid": True,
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
    try:
        result = stream.strategy_candle_bundle(
            symbol, [dict(prior), dict(latest)], now=now,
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

def test_first_socket_observation_without_in_minute_anchor_never_promotes_volume_baseline(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    first = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: first + 30)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles.pop((symbol, 15), None)
        stream._last_day_volume.pop(symbol, None)
        stream._last_volume_date.pop(symbol, None)
        stream._last_volume_timestamp.pop(symbol, None)

    # First observation has no in-process cumulative-volume anchor. Its
    # last-trade quantity is retained provisionally, not treated as verified.
    stream._update_candles(symbol, 100.0, 1000, first, 10)
    provisional = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert provisional["volume_baseline_valid"] is False
    assert provisional["volume"] == 10
    assert provisional["volume_source"] == "FYERS_LAST_TRADE_QTY_PARTIAL"

    # The next delta covers only trades after the first observed update.
    # It cannot prove that no earlier trades in this minute were missed.
    stream._update_candles(symbol, 100.1, 1015, first + 10, 15)
    recovered = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert recovered["volume_baseline_valid"] is False
    assert recovered["volume"] == 25
    assert recovered["volume_anchor_confirmed"] is False


def test_first_socket_observation_without_quantity_never_promotes_volume_baseline(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    first = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: first + 30)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles.pop((symbol, 15), None)
        stream._last_day_volume.pop(symbol, None)
        stream._last_volume_date.pop(symbol, None)
        stream._last_volume_timestamp.pop(symbol, None)

    stream._update_candles(symbol, 100.0, 1000, first, 0)
    stream._update_candles(symbol, 100.1, 1015, first + 10, 15)
    row = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert row["volume_baseline_valid"] is False


def test_quote_seeded_same_trade_observation_preserves_provisional_volume_for_recovery(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    first = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: first + 30)
    with stream._LOCK:
        for minutes in (1, 5, 15):
            stream._candles.pop((symbol, minutes), None)
        stream._last_day_volume[symbol] = 1000
        stream._last_volume_date[symbol] = "2026-12-11"
        stream._last_volume_timestamp[symbol] = first
        stream._last_trade_timestamp[symbol] = first

    # The recovery worker has already seeded the anchor from this same quote.
    # The first socket callback is therefore a duplicate cumulative observation.
    stream._update_candles(symbol, 100.0, 1000, first, 10)
    provisional = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert provisional["volume"] == 10
    assert provisional["volume_baseline_valid"] is False
    assert provisional["volume_source"] == "FYERS_LAST_TRADE_QTY_PARTIAL"

    # The duplicate quote anchor is already inside this minute; it cannot
    # prove the volume accumulated before that anchor.
    stream._update_candles(symbol, 100.1, 1015, first + 10, 15)
    recovered = stream.candle_snapshot(symbol, 1, completed_only=False)[0]
    assert recovered["volume"] == 25
    assert recovered["volume_baseline_valid"] is False
    assert recovered["volume_anchor_confirmed"] is False

def test_live_trade_replaces_history_seeded_minute_before_volume_validation(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    first = int(datetime(2026, 12, 11, 9, 15, 10, tzinfo=IST).timestamp())
    minute_start = first - first % 60
    monkeypatch.setattr(stream.time, "time", lambda: first + 120)
    with stream._LOCK:
        for minutes in (1, 5, 15):
            stream._candles.pop((symbol, minutes), None)
        # The provider bootstrap inserted a completed OHLCV placeholder with
        # no socket ticks. The preceding cumulative-volume anchor is known.
        stream._candles[(symbol, 1)] = {
            minute_start: {
                "timestamp": minute_start, "open": 99.0, "high": 101.0,
                "low": 98.0, "close": 100.0, "volume": 500,
                "ticks": 0, "complete": True,
                "volume_baseline_valid": False,
                "volume_integrity_invalidated": False,
                "volume_source": "FYERS_HISTORY_VOLUME_NOT_TOD_BASELINE",
                "timestamp_source": "FYERS_HISTORY_CANDLE_TIMESTAMP",
                "source": "FYERS_HISTORY_BOOTSTRAP_1M",
            }
        }
        stream._last_day_volume[symbol] = 1000
        stream._last_volume_date[symbol] = "2026-12-11"
        stream._last_volume_timestamp[symbol] = minute_start - 1

    stream._update_candles(symbol, 100.5, 1010, first, 10)
    live = next(
        row for row in stream.candle_snapshot(symbol, 1, completed_only=False)
        if row["timestamp"] == minute_start
    )
    assert live["source"] == "FYERS_SOCKET_1M"
    assert live["ticks"] == 1
    assert live["open"] == 100.5
    assert live["volume"] == 10
    assert live["volume_baseline_valid"] is True
    assert live["volume_source"] == "FYERS_LAST_TRADE_QTY_VERIFIED"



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
    target.put_nowait((time.perf_counter(), {"type": "sf"}))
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
    assert stream.snapshot()["message_queue_diagnostics"]["overflow_latched"] is True
    assert stream.snapshot()["message_queue_diagnostics"]["overflow_count"] == 1
    stream._on_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ"})
    assert stream.snapshot()["message_queue_diagnostics"]["dropped_after_overflow"] == 1



def test_trace_captures_per_symbol_message_types_and_rejection_reasons(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setitem(stream._candle_trace["symbols"], symbol, {})
    stream._trace_candle(symbol, "received", message_type="sf")
    stream._trace_candle(symbol, "rejected", "MISSING_OR_INVALID_LAST_TRADE_TIME")
    row = stream._candle_trace["symbols"][symbol]
    assert row["messages_by_type"]["sf"] == 1
    assert row["rejected_ticks"] == 1
    assert row["rejections_by_reason"]["MISSING_OR_INVALID_LAST_TRADE_TIME"] == 1


def test_event_worker_keeps_processing_while_sequential_candle_pass_is_blocked(monkeypatch):
    """A slow universe candle pass must not stall the FYERS event consumer."""
    import queue
    import threading
    import time

    stop = threading.Event()
    wakeup = threading.Event()
    monkeypatch.setattr(stream, "_pipeline_stop", stop)
    monkeypatch.setattr(stream, "_candle_builder_wakeup", wakeup)

    stamp = int(datetime(2026, 12, 4, 9, 15, 10, tzinfo=IST).timestamp())
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 1)
    with stream._LOCK:
        stream._quotes.pop("NSE:RELIANCE-EQ", None)
        stream._candles.pop(("NSE:RELIANCE-EQ", 1), None)
        stream._last_day_volume.pop("NSE:RELIANCE-EQ", None)
        stream._last_volume_date.pop("NSE:RELIANCE-EQ", None)
        stream._last_volume_timestamp.pop("NSE:RELIANCE-EQ", None)
        stream._last_trade_timestamp.pop("NSE:RELIANCE-EQ", None)

    builder_entered = threading.Event()
    release_builder = threading.Event()
    event_processed = threading.Event()
    monkeypatch.setattr(
        stream, "_finalize_due_candles",
        lambda: (builder_entered.set(), release_builder.wait(timeout=2)),
    )
    original_handle_message = stream.handle_message

    def process_live_tick(message):
        result = original_handle_message(message)
        if result:
            event_processed.set()
        return result

    monkeypatch.setattr(stream, "handle_message", process_live_tick)

    builder = threading.Thread(target=stream._candle_builder_worker, daemon=True)
    builder.start()
    wakeup.set()
    assert builder_entered.wait(timeout=1)

    message_queue = queue.Queue()
    event_worker = threading.Thread(
        target=stream._message_queue_worker, args=(message_queue, 0), daemon=True
    )
    event_worker.start()
    live_tick = {
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
        "last_traded_time": stamp, "exch_feed_time": stamp,
        "vol_traded_today": 1000, "open_price": 99.0,
        "high_price": 100.0, "low_price": 98.5, "prev_close_price": 98.0,
    }
    message_queue.put((time.perf_counter(), int(stream._state.get("feed_generation") or 0), live_tick))

    try:
        assert event_processed.wait(timeout=1), (
            "FYERS event processing must continue while candle construction is busy"
        )
        bars = stream.candle_snapshot(
            "NSE:RELIANCE-EQ", 1, completed_only=False
        )
        assert len(bars) == 1
        assert bars[0]["close"] == 100.0
    finally:
        stop.set()
        release_builder.set()
        wakeup.set()
        event_worker.join(timeout=1)
        builder.join(timeout=1)


def test_candle_validation_starts_only_after_all_15m_symbols_finish(monkeypatch):
    import threading

    symbols = ("NSE:AAA-EQ", "NSE:BBB-EQ")
    stamp = 1_800_000_000
    monkeypatch.setattr(stream, "_SYMBOLS", symbols)
    monkeypatch.setattr(stream, "_pipeline_stop", threading.Event())
    monkeypatch.setattr(stream, "_stopping", threading.Event())
    monkeypatch.setattr(stream, "_CANDLE_BUILD_STATE", {
        "active_symbol": None, "last_symbol": None, "stage": "IDLE",
        "started_at": None, "completed_at": None,
        "initial_pass_complete": False, "initial_pass_symbols_checked": 0,
        "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
        "initial_pass_started_at": None, "initial_pass_completed_at": None,
        "timeframe_failures": {"1m": 0, "5m": 0, "15m": 0},
        "last_pass_failed_symbols": {"1m": [], "5m": [], "15m": []},
        "phase_timings": {}, "between_passes_ms": {},
    })
    monkeypatch.setattr(stream, "_CANDLE_VALIDATION_STATE", {
        "status": "PENDING", "generation": 0, "started_at": None,
        "completed_at": None, "symbols_checked": 0,
        "timeframe_symbols_checked": {"1m": 0, "5m": 0, "15m": 0},
        "results": {}, "last_error": None,
    })
    monkeypatch.setattr(stream, "_candles", {
        (symbols[0], 1): {
            stamp: {
                "timestamp": stamp, "open": 100, "high": 101,
                "low": 99, "close": 100, "volume": 10,
                "ticks": 1, "source": "FYERS_SOCKET_1M",
                "complete": True, "minute_coverage_valid": True,
            }
        }
    })
    monkeypatch.setattr(stream, "_last_finalized_minute_boundary", {})
    monkeypatch.setattr(stream.time, "time", lambda: stamp + 61)

    events = []

    def build_5m(symbol):
        events.append(("BUILD_5M", symbol))

    def build_15m(symbol):
        events.append(("BUILD_15M", symbol))

    def classify(row, minutes, **kwargs):
        events.append(("VALIDATE", minutes, kwargs.get("is_index", False)))
        return {
            "price_quality": "VALID", "volume_quality": "VERIFIED",
            "coverage_status": "COMPLETE", "freshness": "FRESH",
            "source_provenance": "OBSERVED", "price_only_usable": True,
            "strategy_eligible": True, "reasons": [],
        }

    monkeypatch.setattr(stream, "_rebuild_5m_candles_unlocked", build_5m)
    monkeypatch.setattr(stream, "_rebuild_15m_candles_unlocked", build_15m)
    monkeypatch.setattr(stream, "classify_candle", classify)

    stream._finalize_due_candles()

    build_events = [event for event in events if event[0].startswith("BUILD")]
    validation_events = [event for event in events if event[0] == "VALIDATE"]
    assert build_events == [
        ("BUILD_5M", symbols[0]), ("BUILD_15M", symbols[0])
    ]
    assert events.index(validation_events[0]) > max(
        index for index, event in enumerate(events) if event[0] == "BUILD_15M"
    )
    assert [event[1] for event in validation_events] == [1, 5, 15]
    assert stream._CANDLE_VALIDATION_STATE["status"] == "COMPLETE"
    assert stream._CANDLE_VALIDATION_STATE["timeframe_symbols_checked"] == {
        "1m": 1, "5m": 1, "15m": 1,
    }
    assert stream._CANDLE_BUILD_STATE["stage"] == "INITIAL_PASS_COMPLETE"
    events.clear()
    stream.snapshot()
    assert not any(event[0] == "VALIDATE" for event in events)



def test_derived_candle_diagnostic_keeps_latest_closed_bucket_visible_while_new_bucket_forms(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 541  # Prior 5m bucket is closed; the next 5m bucket is still forming.
    monkeypatch.setattr(stream.time, "time", lambda: now)
    with stream._LOCK:
        stream._candles.pop((symbol, 1), None)
        stream._candles.pop((symbol, 5), None)
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "open": 100 + offset, "high": 101 + offset,
                "low": 99 + offset, "close": 100 + offset,
                "volume": 10, "ticks": 1, "complete": True,
                "volume_baseline_valid": True,
                "volume_integrity_invalidated": False,
                "source": "FYERS_SOCKET_1M",
            }
            for offset in range(9)
        }
    stream._rebuild_5m_candles_unlocked(symbol)
    diagnostic = stream._derived_candle_diagnostic(symbol, 5, now_epoch=now)

    assert diagnostic["status"] == "WAITING"
    assert diagnostic["reason"] == "WAITING_FOR_5M_BUCKET_CLOSE"
    assert diagnostic["bucket_timestamp"] == base + 300
    assert diagnostic["latest_closed_bucket"]["bucket_timestamp"] == base
    assert diagnostic["latest_closed_bucket"]["status"] == "READY"
    assert diagnostic["latest_closed_bucket"]["reason"] == "COMPLETED_LOCAL_CANDLE_BUILT"

def test_derived_retry_trigger_detects_closed_five_minute_bucket_without_output():
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 300
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {
            base + offset * 60: {
                "timestamp": base + offset * 60,
                "source": "FYERS_SOCKET_1M",
                "complete": True,
                "minute_coverage_valid": True,
            }
            for offset in range(5)
        }
        stream._candles[(symbol, 5)] = {}
        stream._candles[(symbol, 15)] = {}

    assert stream._has_ready_derived_candle_work(symbol, now) is True
    # An open bucket or an incomplete source minute must not be treated ready.
    assert stream._has_ready_derived_candle_work(symbol, now - 1) is False
    with stream._LOCK:
        stream._candles[(symbol, 1)][base + 240]["complete"] = False
    assert stream._has_ready_derived_candle_work(symbol, now) is False


def test_derived_retry_trigger_detects_closed_fifteen_minute_bucket_without_output():
    symbol = "NSE:RELIANCE-EQ"
    base = int(datetime(2026, 12, 8, 9, 15, tzinfo=IST).timestamp())
    now = base + 900
    with stream._LOCK:
        stream._candles[(symbol, 1)] = {}
        stream._candles[(symbol, 5)] = {
            base + offset * 300: {
                "timestamp": base + offset * 300,
                "source": "LOCAL_5M_AGGREGATION",
                "complete": True,
            }
            for offset in range(3)
        }
        stream._candles[(symbol, 15)] = {}

    assert stream._has_ready_derived_candle_work(symbol, now) is True
    assert stream._has_ready_derived_candle_work(symbol, now - 1) is False
    with stream._LOCK:
        stream._candles[(symbol, 5)][base + 600]["complete"] = False
    assert stream._has_ready_derived_candle_work(symbol, now) is False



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
