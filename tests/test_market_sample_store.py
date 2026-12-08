from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json

import services.market_sample_store as store


def test_history_sample_is_written_once_for_identical_candles(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_SAMPLE_DIR", str(tmp_path))
    candles = [{
        "timestamp": 1796701500, "open": "100", "high": "102",
        "low": "99", "close": "101", "volume": "1200",
    }]
    observed = datetime(2026, 12, 8, 5, 0, tzinfo=timezone.utc)

    first = store.capture_history_sample(
        "NSE:RELIANCE-EQ", "5", candles, source="FYERS_REST",
        requested_days=23, observed_at=observed,
    )
    second = store.capture_history_sample(
        "NSE:RELIANCE-EQ", "5", candles, source="VALIDATED_CACHE",
        requested_days=16, observed_at=observed,
    )

    assert first["stored"] is True
    assert second["stored"] is False
    assert second["duplicate"] is True
    lines = (tmp_path / "history" / "2026-12-08.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["schema_version"] == 1
    assert record["payload"]["symbol"] == "NSE:RELIANCE-EQ"
    assert record["payload"]["candles"] == candles


def test_scan_samples_keep_distinct_scan_observations(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_SAMPLE_DIR", str(tmp_path))
    first_time = datetime(2026, 12, 8, 5, 0, tzinfo=timezone.utc)
    second_time = datetime(2026, 12, 8, 5, 5, tzinfo=timezone.utc)
    snapshot = {"scan_started_at": first_time.isoformat(), "symbols": ["RELIANCE"]}

    first = store.capture_scan_sample(snapshot, observed_at=first_time)
    duplicate = store.capture_scan_sample(snapshot, observed_at=first_time)
    second_snapshot = {**snapshot, "scan_started_at": second_time.isoformat()}
    second = store.capture_scan_sample(second_snapshot, observed_at=second_time)

    assert first["stored"] is True
    assert duplicate["duplicate"] is True
    assert second["stored"] is True
    lines = (tmp_path / "scans" / "2026-12-08.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2


def test_concurrent_duplicate_history_writes_are_idempotent(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_SAMPLE_DIR", str(tmp_path))
    kwargs = {
        "symbol": "NSE:TCS-EQ",
        "resolution": "D",
        "candles": [{"timestamp": 1796701500, "open": "1", "high": "2",
                     "low": "1", "close": "2", "volume": "10"}],
        "source": "FYERS_REST",
        "observed_at": datetime(2026, 12, 8, 5, 0, tzinfo=timezone.utc),
    }
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: store.capture_history_sample(**kwargs), range(16)))

    assert sum(result["stored"] for result in results) == 1
    assert sum(result["duplicate"] for result in results) == 15


def test_invalid_or_empty_history_is_not_written(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_SAMPLE_DIR", str(tmp_path))
    empty = store.capture_history_sample("NSE:INFY-EQ", "5", [], source="FYERS_REST")
    assert empty["reason"] == "EMPTY_CANDLES"
    assert not (tmp_path / "history").exists()


def test_non_finite_and_naive_timestamps_are_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADINGPARTNER_SAMPLE_DIR", str(tmp_path))
    try:
        store.capture_scan_sample({"price": float("nan")})
        assert False, "NaN must not be persisted"
    except ValueError:
        pass

    try:
        store.capture_scan_sample({}, observed_at=datetime(2026, 12, 8))
        assert False, "naive timestamp must not be persisted"
    except ValueError:
        pass

    assert not (tmp_path / "scans").exists()
