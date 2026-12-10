import sqlite3

from services import fyers_rest_telemetry as telemetry


def _isolated_db(monkeypatch, tmp_path):
    path = tmp_path / "fyers-usage.sqlite3"

    def connect():
        db = sqlite3.connect(path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    monkeypatch.setattr(telemetry, "connect", connect)


def test_rest_telemetry_persists_daily_attempts_by_endpoint(monkeypatch, tmp_path):
    _isolated_db(monkeypatch, tmp_path)
    telemetry.record_request("history")
    telemetry.record_request("quotes")
    telemetry.record_request("depth")
    telemetry.record_request("history")  # A retry is another actual dispatch.

    usage = telemetry.snapshot()
    assert usage["period"] == "TRADING_DAY_IST"
    assert usage["storage_status"] == "AVAILABLE"
    assert usage["rest_requests"] == 4
    assert usage["history_requests"] == 2
    assert usage["quotes_requests"] == 1
    assert usage["depth_requests"] == 1
    assert usage["by_endpoint"] == {"depth": 1, "history": 2, "quotes": 1}


def test_cache_hits_are_not_counted_as_rest_calls(monkeypatch, tmp_path):
    _isolated_db(monkeypatch, tmp_path)
    telemetry.record_cache_hit("history")
    usage = telemetry.snapshot()
    assert usage["rest_requests"] == 0
    assert usage["history_requests"] == 0


def test_rest_telemetry_survives_new_module_process_state(monkeypatch, tmp_path):
    _isolated_db(monkeypatch, tmp_path)
    telemetry.record_request("history")
    telemetry._LOCK = telemetry.Lock()
    assert telemetry.snapshot()["rest_requests"] == 1


def test_storage_failure_is_reported_not_silently_presented_as_zero(monkeypatch):
    def broken_connect():
        raise OSError("database unavailable")

    monkeypatch.setattr(telemetry, "connect", broken_connect)
    usage = telemetry.snapshot()
    assert usage["storage_status"] == "UNAVAILABLE"
    assert "not authoritative" in usage["note"]


def test_rest_telemetry_updates_exact_request_outcome_and_counts_rate_limits(monkeypatch, tmp_path):
    _isolated_db(monkeypatch, tmp_path)
    success_id = telemetry.record_request("quotes")
    limited_id = telemetry.record_request("history")
    telemetry.record_outcome(success_id, "SUCCESS")
    telemetry.record_outcome(limited_id, "RATE_LIMITED")
    usage = telemetry.snapshot()
    assert usage["rest_requests"] == 2
    assert usage["successful_requests"] == 1
    assert usage["failed_requests"] == 1
    assert usage["rate_limit_responses"] == 1
    assert usage["retry_requests"] == 0
