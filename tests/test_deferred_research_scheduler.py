from datetime import datetime
from zoneinfo import ZoneInfo

from services import deferred_research_scheduler as scheduler

IST = ZoneInfo("Asia/Kolkata")


def test_market_close_gate_blocks_before_safe_window(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": set(), "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 15, 34, tzinfo=IST))
    assert ready is False
    assert reason == "NSE_MARKET_HOURS"


def test_market_close_gate_blocks_during_post_close_session(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": set(), "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 16, 4, tzinfo=IST))
    assert ready is False
    assert reason == "NSE_MARKET_HOURS"


def test_market_close_gate_allows_after_post_close_buffer(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": set(), "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 16, 5, tzinfo=IST))
    assert ready is True
    assert reason == "POST_MARKET_SAFE_WINDOW"


def test_market_close_gate_allows_weekends_and_holidays(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": {"2026-12-10"}, "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 16, 0, tzinfo=IST))
    assert ready is True
    assert reason == "NON_TRADING_DAY"
    weekend_ready, weekend_reason = scheduler._market_close_ready(datetime(2026, 12, 12, 10, 0, tzinfo=IST))
    assert weekend_ready is True
    assert weekend_reason == "NON_TRADING_DAY"


def test_market_close_gate_fails_closed_when_calendar_unavailable(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": False, "holidays": set(), "reason": "NSE_HOLIDAY_CALENDAR_STALE"
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 16, 0, tzinfo=IST))
    assert ready is False
    assert reason == "NSE_HOLIDAY_CALENDAR_STALE"


def test_historical_validation_entrypoint_only_queues(monkeypatch):
    from services import historical_validation_worker as worker
    calls = []
    monkeypatch.setattr(scheduler, "request", lambda job: calls.append(job) or {
        "status": "QUEUED_FOR_SAFE_WINDOW", "job": job
    })
    result = worker.start()
    assert calls == ["historical_validation"]
    assert result["status"] == "QUEUED_FOR_SAFE_WINDOW"


def test_missed_trade_audit_entrypoint_only_queues(monkeypatch):
    from services import missed_trade_audit as audit
    calls = []
    monkeypatch.setattr(scheduler, "request", lambda job: calls.append(job) or {
        "status": "QUEUED_FOR_SAFE_WINDOW", "job": job
    })
    result = audit.start_audit()
    assert calls == ["missed_trade_audit"]
    assert result["status"] == "QUEUED_FOR_SAFE_WINDOW"


def test_deferred_requests_are_persisted_and_deduplicated(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import core.database as database
    from core.database import initialize_database

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "deferred-queue.db")),
    )
    initialize_database()
    monkeypatch.setattr(scheduler, "_active_job", lambda: None)
    monkeypatch.setattr(scheduler, "_publish_queued_state", lambda job: None)
    monkeypatch.setattr(scheduler, "_research_window", lambda: (False, "NSE_MARKET_HOURS"))

    first = scheduler.request("historical_validation")
    second = scheduler.request("historical_validation")

    snapshot = scheduler.queue_snapshot()
    assert first["status"] == "QUEUED_FOR_SAFE_WINDOW"
    assert second["status"] == "QUEUED_FOR_SAFE_WINDOW"
    assert len(snapshot["queued_jobs"]) == 1
    assert snapshot["queued_jobs"][0]["job"] == "historical_validation"
    assert snapshot["queued_jobs"][0]["status"] == "QUEUED_FOR_SAFE_WINDOW"
    assert snapshot["entry_authorized"] is False
    assert snapshot["live_orders_enabled"] is False


def test_deferred_scheduler_rejects_unsupported_job_names():
    import pytest

    with pytest.raises(ValueError, match="UNSUPPORTED_RESEARCH_JOB"):
        scheduler.request("paper_entry")


def test_deferred_job_is_not_terminal_while_queued_or_running(monkeypatch):
    from services import historical_validation_worker as worker

    monkeypatch.setattr(worker, "snapshot", lambda: {"status": "QUEUED_FOR_SAFE_WINDOW"})
    assert scheduler._job_terminal("historical_validation") is False
    monkeypatch.setattr(worker, "snapshot", lambda: {"status": "RUNNING"})
    assert scheduler._job_terminal("historical_validation") is False
    monkeypatch.setattr(worker, "snapshot", lambda: {"status": "COMPLETE"})
    assert scheduler._job_terminal("historical_validation") is True



def test_deferred_request_is_persisted_when_calendar_is_unavailable(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import core.database as database
    from core.database import initialize_database

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "deferred-calendar-unavailable.db")),
    )
    initialize_database()
    monkeypatch.setattr(scheduler, "_active_job", lambda: None)
    monkeypatch.setattr(scheduler, "_publish_queued_state", lambda job: None)
    monkeypatch.setattr(
        scheduler, "_research_window",
        lambda: (False, "NSE_HOLIDAY_CALENDAR_STALE"),
    )

    result = scheduler.request("missed_trade_audit")
    snapshot = scheduler.queue_snapshot()

    assert result["status"] == "QUEUED_FOR_SAFE_WINDOW"
    assert result["reason"] == "NSE_HOLIDAY_CALENDAR_STALE"
    assert [item["job"] for item in snapshot["queued_jobs"]] == ["missed_trade_audit"]
