from datetime import datetime
from zoneinfo import ZoneInfo

from services import candle_store_scanner_bundle as adapter


def _store_bundle(now):
    five_stamp = int(datetime(
        2026, 12, 24, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")
    ).timestamp())
    fifteen_stamp = int(datetime(
        2026, 12, 24, 9, 45, tzinfo=ZoneInfo("Asia/Kolkata")
    ).timestamp())
    five = {
        "timestamp": five_stamp,
        "open": 100, "high": 102, "low": 99, "close": 101,
        "volume": 2500, "ticks": 8, "complete": True,
        "all_constituents_socket_observed": True,
        "volume_baseline_valid": True,
        "volume_integrity_invalidated": False,
        "volume_observation_diagnostic": {
            "bucket_timestamp": five_stamp,
            "last_cumulative_volume": 12500,
            "last_trade_timestamp": five_stamp + 240,
            "session_cumulative_volume_valid": True,
            "session_cumulative_volume_reason": None,
        },
        "constituent_count": 5,
        "expected_constituent_count": 5,
        "constituent_diagnostics": [],
    }
    fifteen = {
        "timestamp": fifteen_stamp,
        "open": 99, "high": 103, "low": 98, "close": 101,
        "volume": 7000, "ticks": 20, "complete": True,
        "all_constituents_socket_observed": True,
    }
    return {
        "5m": [five], "15m": [fifteen],
        "5m_generation": 4, "15m_generation": 4,
        "store_status": "RUNNING", "store_worker_alive": True,
        "store_queue_depth": 0, "store_last_error": None,
        "overflow_latched": False, "store_revision": 12,
    }


def test_scanner_bundle_uses_only_canonical_store_and_published_volume_evidence(monkeypatch):
    import services.fyers_data_socket as socket

    monkeypatch.setattr(socket, "snapshot", lambda: (_ for _ in ()).throw(
        AssertionError("scanner adapter must not read socket snapshots")
    ))
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: (
        (_ for _ in ()).throw(AssertionError("scanner adapter must not read socket candles"))
    ))
    now = datetime(2026, 12, 24, 10, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    store = _store_bundle(now)

    result = adapter.strategy_candle_bundle(
        "NSE:RELIANCE-EQ", [{"timestamp": -1}], now=now, store_bundle=store,
    )

    assert result["synchronized"] is True
    assert result["evidence_source"] == "CANONICAL_CANDLE_STORE_ONLY"
    assert result["feed_generation"] == 4
    assert result["candles_5m"] == store["5m"]
    assert result["candles_15m"] == store["15m"]
    assert result["current_5m_volume_verified"] is True
    assert result["current_session_cumulative_volume_valid"] is True
    assert result["current_session_cumulative_volume"] == 12500
    assert result["current_session_cumulative_volume_quote_age_seconds"] is None


def test_scanner_bundle_blocks_timeframe_generation_mismatch():
    now = datetime(2026, 12, 24, 10, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    store = _store_bundle(now)
    store["15m_generation"] = 3

    result = adapter.strategy_candle_bundle(
        "NSE:NIFTY50-INDEX", now=now, store_bundle=store,
    )

    assert result["synchronized"] is False
    assert result["reason"] == "CANDLE_STORE_TIMEFRAME_GENERATIONS_MISMATCH"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_scanner_bundle_blocks_candle_store_overflow():
    now = datetime(2026, 12, 24, 10, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    store = _store_bundle(now)
    store["overflow_latched"] = True
    store["store_status"] = "DEGRADED"

    result = adapter.strategy_candle_bundle(
        "NSE:RELIANCE-EQ", now=now, store_bundle=store,
    )

    assert result["synchronized"] is False
    assert result["reason"] == "CANDLE_STORE_PUBLICATION_OVERFLOW"



def test_vix_scanner_bundle_does_not_require_15m_generation():
    now = datetime(2026, 12, 24, 10, 10, tzinfo=ZoneInfo("Asia/Kolkata"))
    store = _store_bundle(now)
    store["15m_generation"] = 0

    result = adapter.strategy_candle_bundle(
        "NSE:INDIAVIX-INDEX", now=now, include_volume_diagnostics=False,
        store_bundle=store,
    )

    assert result["synchronized"] is True
    assert result["feed_generation"] == 4
