import pytest

from services import fyers_rest_telemetry as telemetry


def test_rest_telemetry_counts_requests_by_endpoint():
    before = telemetry.snapshot()
    telemetry.record_request("history")
    telemetry.record_request("quotes")
    telemetry.record_request("depth")
    after = telemetry.snapshot()

    assert after["rest_requests"] - before["rest_requests"] == 3
    assert after["history_requests"] - before["history_requests"] == 1
    assert after["quotes_requests"] - before["quotes_requests"] == 1
    assert after["depth_requests"] - before["depth_requests"] == 1


def test_history_cache_hit_is_counted_as_an_avoided_request():
    before = telemetry.snapshot()
    telemetry.record_cache_hit("history")
    after = telemetry.snapshot()

    assert after["cache_hits"] - before["cache_hits"] == 1
    assert after["history_cache_hits"] - before["history_cache_hits"] == 1
    assert after["estimated_requests_avoided"] - before["estimated_requests_avoided"] == 1

def test_history_queue_wait_and_provider_latency_are_reported_in_milliseconds():
    before = telemetry.snapshot()
    telemetry.record_queue_wait("history", 0.025, "ACQUIRED")
    telemetry.record_queue_wait("history", 0.050, "BUDGET_EXHAUSTED")
    telemetry.record_provider_latency("history", 0.120)
    after = telemetry.snapshot()

    assert after["history_queue_wait_count"] - before["history_queue_wait_count"] == 2
    assert after["history_queue_wait_timeouts"] - before["history_queue_wait_timeouts"] == 1
    assert after["history_queue_wait_ms_total"] - before["history_queue_wait_ms_total"] == pytest.approx(75.0)
    assert after["history_queue_wait_ms_last"] == 50.0
    assert after["history_queue_wait_ms_max"] >= 50.0
    assert after["history_provider_ms_total"] - before["history_provider_ms_total"] == pytest.approx(120.0)
    assert after["history_provider_ms_last"] == 120.0
