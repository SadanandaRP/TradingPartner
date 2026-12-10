from services.worker_health import evaluate_worker_health


def test_worker_health_is_ok_only_when_both_workers_are_alive_and_fresh():
    result = evaluate_worker_health(
        {"thread_alive": True, "last_heartbeat_at": 1000},
        {"worker_alive": True, "last_heartbeat_at": "1970-01-01T00:16:40+00:00"},
        now_epoch=1010,
    )
    assert result["status"] == "ok"
    assert result["failures"] == []
    assert result["live_orders_enabled"] is False


def test_worker_health_degrades_when_guardian_is_stopped():
    result = evaluate_worker_health(
        {"thread_alive": False, "last_heartbeat_at": 1000},
        {"worker_alive": True, "last_heartbeat_at": 1000},
        now_epoch=1001,
    )
    assert result["status"] == "degraded"
    assert any("paper_guardian is stopped" in item for item in result["failures"])


def test_worker_health_degrades_when_heartbeat_is_stale_or_missing():
    result = evaluate_worker_health(
        {"thread_alive": True, "last_heartbeat_at": 900},
        {"worker_alive": True, "last_heartbeat_at": None},
        now_epoch=1000,
        stale_after_seconds=30,
    )
    assert result["status"] == "degraded"
    assert result["workers"]["paper_guardian"]["heartbeat_age_seconds"] == 100
    assert result["workers"]["research_scanner"]["healthy"] is False


def test_worker_health_fails_closed_on_future_or_invalid_timestamp():
    result = evaluate_worker_health(
        {"thread_alive": True, "last_heartbeat_at": 1100},
        {"worker_alive": True, "last_heartbeat_at": "not-a-time"},
        now_epoch=1000,
    )
    assert result["status"] == "degraded"
    assert result["live_orders_enabled"] is False
