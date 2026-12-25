from datetime import datetime, timezone
import time

from services import scanner_data_preparation as prep


def _bar(timestamp):
    return {"timestamp": timestamp, "open": 100, "high": 101,
            "low": 99, "close": 100, "volume": 1000}


def _install_store_bundle(monkeypatch, m5, m15, generation):
    from services import candle_store
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "RUNNING", "store_worker_alive": True,
        "store_queue_depth": 0, "overflow_latched": False,
        "store_last_error": None, "active_feed_generation": (int(generation) if str(generation).isdigit() else 7),
        "5m": list(m5), "15m": list(m15),
    })


def test_shared_preparation_validates_and_returns_per_symbol_bundle(monkeypatch):
    prep._PREPARED.clear()
    now = datetime.now(timezone.utc)
    now_epoch = now.timestamp()
    m5 = [_bar(now_epoch - 400)]
    m15 = [_bar(now_epoch - 1200)]
    monkeypatch.setattr(prep, "validate_candles", lambda rows: {"valid": True, "errors": []})
    calls = []
    bundle = {
        "synchronized": True, "feed_generation": 7,
        "candles_15m": m15,
        "current_5m_volume_verified": True,
        "current_5m_volume_unverified_timestamps": [],
        "current_session_cumulative_volume_valid": True,
        "current_session_cumulative_volume": 5000,
        "current_session_cumulative_volume_timestamp": now_epoch,
        "current_session_cumulative_volume_observation_timestamp": now_epoch,
        "current_5m_volume_diagnostics": [],
    }

    def build(symbol, rows, **kwargs):
        calls.append(symbol)
        return bundle

    monkeypatch.setattr(prep, "strategy_candle_bundle", build)
    _install_store_bundle(monkeypatch, m5, m15, "gen-7")
    result = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now)

    assert result["status"] == "READY"
    assert result["five_minute_fresh"] is True
    assert result["fifteen_minute_fresh"] is True
    assert result["volume_provenance_status"] == "VALID"
    assert result["current_session_validation"]["valid"] is True
    assert result["current_session_validation"]["candles_checked"] == 1
    assert result["feed_generation"] == 7
    assert calls == ["NSE:RELIANCE-EQ"]


def test_preparation_cache_reuses_same_symbol_timestamp_and_generation(monkeypatch):
    prep._PREPARED.clear()
    now = datetime.now(timezone.utc)
    m5 = [_bar(now.timestamp() - 400)]
    monkeypatch.setattr(prep, "validate_candles", lambda rows: {"valid": True, "errors": []})
    calls = []
    bundle = {
        "synchronized": True, "feed_generation": 7,
        "candles_15m": [_bar(now.timestamp() - 1200)],
        "current_5m_volume_verified": True,
        "current_session_cumulative_volume_valid": True,
        "current_5m_volume_diagnostics": [],
    }
    monkeypatch.setattr(prep, "strategy_candle_bundle",
                        lambda *args, **kwargs: (calls.append(1) or bundle))
    _install_store_bundle(monkeypatch, m5, bundle["candles_15m"], "gen-cache")
    first = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now)
    second = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now)

    assert first["feed_generation"] == second["feed_generation"]
    assert len(calls) == 1


def test_invalid_five_minute_candles_are_rejected_before_sync(monkeypatch):
    prep._PREPARED.clear()
    now = datetime.now(timezone.utc)
    m5 = [_bar(now.timestamp() - 400)]
    monkeypatch.setattr(prep, "validate_candles",
                        lambda rows: {"valid": False, "errors": ["BAD_OHLC"]})
    monkeypatch.setattr(prep, "strategy_candle_bundle",
                        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("must not sync")))
    _install_store_bundle(monkeypatch, m5, [], "gen-invalid")
    result = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now)
    assert result["status"] == "CANDLE_INVALID"
    assert result["reason"] == "FIVE_MINUTE_CANDLE_INTEGRITY_FAILED"


def test_preparation_summary_is_per_symbol_and_never_a_global_gate():
    rows = {
        "NSE:RELIANCE-EQ": {
            "status": "READY", "current_session_cumulative_volume_valid": True,
            "fifteen_minute_fresh": True,
            "historical_volume_baseline_status": "VALID",
        },
        "NSE:HDFCBANK-EQ": {"status": "STALE", "reason": "COMPLETED_5M_FEED_STALE"},
    }
    result = prep.snapshot_status(rows)
    assert result["status"] == "VALID"
    assert result["symbols_ready"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_with_stage_failures"]["NSE:HDFCBANK-EQ"] == "COMPLETED_5M_FEED_STALE"
    assert result["global_gate"] is False
    assert result["entry_authorized"] is False


def test_stale_fifteen_minute_feed_is_a_specific_per_symbol_rejection(monkeypatch):
    prep._PREPARED.clear()
    now = datetime.now(timezone.utc)
    m5 = [_bar(now.timestamp() - 400)]
    stale_m15 = [_bar(now.timestamp() - 2500)]
    monkeypatch.setattr(prep, "validate_candles", lambda rows: {"valid": True, "errors": []})
    monkeypatch.setattr(prep, "strategy_candle_bundle", lambda *args, **kwargs: {
        "synchronized": True, "feed_generation": 7,
        "candles_15m": stale_m15,
        "current_session_cumulative_volume_valid": True,
        "current_session_cumulative_volume": 1000,
        "current_session_cumulative_volume_timestamp": now.timestamp(),
    })
    _install_store_bundle(monkeypatch, m5, stale_m15, "gen-stale-15m")

    result = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now)

    assert result["status"] == "FIFTEEN_MINUTE_STALE"
    assert result["reason"] == "COMPLETED_15M_FEED_STALE"
    assert result["maximum_age_seconds"] == 1200.0


def test_feed_generation_change_invalidates_prepared_snapshot_cache(monkeypatch):
    prep._PREPARED.clear()
    prep._CURRENT_FEED_GENERATION = None
    now = datetime.now(timezone.utc)
    m5 = [_bar(now.timestamp() - 400)]
    monkeypatch.setattr(prep, "validate_candles", lambda rows: {"valid": True, "errors": []})
    calls = []
    def build(*args, **kwargs):
        calls.append(1)
        return {
            "synchronized": True, "feed_generation": str(len(calls)),
            "candles_15m": [_bar(now.timestamp() - 1200)],
            "current_session_cumulative_volume_valid": True,
            "current_5m_volume_diagnostics": [],
        }
    monkeypatch.setattr(prep, "strategy_candle_bundle", build)
    from services import candle_store
    active_generation = {"value": 1}
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "RUNNING", "store_worker_alive": True,
        "store_queue_depth": 0, "overflow_latched": False,
        "store_last_error": None, "active_feed_generation": active_generation["value"],
        "5m": list(m5), "15m": [_bar(now.timestamp() - 1200)],
    })

    first = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now, feed_generation=1)
    active_generation["value"] = 2
    second = prep.prepare_intraday_feed("NSE:RELIANCE-EQ", m5, now, feed_generation=2)

    assert first["feed_generation"] == "1"
    assert second["feed_generation"] == "2"
    assert len(calls) == 2
