"""Regression tests proving candle persistence is disabled."""
from services import local_candle_store as store


def test_candle_store_compatibility_api_never_creates_files(tmp_path, monkeypatch):
    target = tmp_path / "candles.sqlite3"
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(target))

    sample = {
        "timestamp": 1_796_558_400,
        "open": 100.0,
        "high": 102.0,
        "low": 99.0,
        "close": 101.0,
        "volume": 250,
        "ticks": 4,
        "complete": True,
        "volume_baseline_valid": True,
    }

    assert store.save_completed_candles("NSE:RELIANCE-EQ", [(5, sample)]) == 0
    assert store.load_session_candles() == {}
    assert not target.exists()
    assert not list(tmp_path.iterdir())


def test_candle_store_noop_does_not_require_valid_payload_or_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_CANDLE_DB", str(tmp_path / "never-created.sqlite3"))

    assert store.save_completed_candles("", object()) == 0
    assert store.save_completed_candles("NSE:RELIANCE-EQ", []) == 0
    assert store.load_session_candles(now_epoch=0) == {}
    assert not list(tmp_path.iterdir())
