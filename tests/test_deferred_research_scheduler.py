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
    assert reason == "WAITING_FOR_NSE_MARKET_CLOSE"


def test_market_close_gate_allows_after_safe_window_on_trading_day(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": set(), "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 15, 35, tzinfo=IST))
    assert ready is True
    assert reason == "MARKET_CLOSED_SAFE_WINDOW"


def test_market_close_gate_defers_weekends_and_holidays(monkeypatch):
    monkeypatch.setattr(scheduler, "load_nse_holidays", lambda: {
        "available": True, "holidays": {"2026-12-10"}, "reason": None
    })
    ready, reason = scheduler._market_close_ready(datetime(2026, 12, 10, 16, 0, tzinfo=IST))
    assert ready is False
    assert reason == "NOT_AN_NSE_TRADING_DAY"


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
        "status": "QUEUED_UNTIL_MARKET_CLOSE", "job": job
    })
    result = worker.start()
    assert calls == ["historical_validation"]
    assert result["status"] == "QUEUED_UNTIL_MARKET_CLOSE"


def test_missed_trade_audit_entrypoint_only_queues(monkeypatch):
    from services import missed_trade_audit as audit
    calls = []
    monkeypatch.setattr(scheduler, "request", lambda job: calls.append(job) or {
        "status": "QUEUED_UNTIL_MARKET_CLOSE", "job": job
    })
    result = audit.start_audit()
    assert calls == ["missed_trade_audit"]
    assert result["status"] == "QUEUED_UNTIL_MARKET_CLOSE"
