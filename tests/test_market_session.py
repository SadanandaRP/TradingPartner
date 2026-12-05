from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from services.market_session import market_session_status

def _verified_clock():
    return {"status":"VALID","sources":{"time.google.com":{"offset_ms":1},
        "time.cloudflare.com":{"offset_ms":-1}}}

IST = ZoneInfo("Asia/Kolkata")


def _moment(year, month, day, hour, minute):
    return datetime(year, month, day, hour, minute, tzinfo=IST)


def test_saturday_is_market_closed_even_without_holiday_calendar(monkeypatch):
    monkeypatch.setattr("services.market_session.get_clock_health", _verified_clock)
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": False, "reason": "NSE_HOLIDAY_FILE_MISSING", "holidays": set(), "path": "missing"
    })
    result = market_session_status(_moment(2026, 12, 5, 11, 0))
    assert result["status"] == "CLOSED_WEEKEND"
    assert result["market_open"] is False
    assert result["entry_window_allowed_by_clock"] is False


def test_regular_nse_session_requires_verified_holiday_calendar(monkeypatch):
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": True, "reason": None, "holidays": set(), "path": "calendar.json"
    })
    result = market_session_status(_moment(2026, 12, 7, 10, 0))
    assert result["status"] == "OPEN"
    assert result["market_open"] is True
    assert result["entry_window_allowed_by_clock"] is True


def test_exchange_holiday_blocks_regular_session(monkeypatch):
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": True, "reason": None, "holidays": {"2026-12-25"}, "path": "calendar.json"
    })
    result = market_session_status(_moment(2026, 12, 25, 10, 0))
    assert result["status"] == "CLOSED_EXCHANGE_HOLIDAY"
    assert result["market_open"] is False


def test_preopen_and_after_close_are_not_regular_market(monkeypatch):
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": True, "reason": None, "holidays": set(), "path": "calendar.json"
    })
    assert market_session_status(_moment(2026, 12, 7, 9, 5))["status"] == "PRE_OPEN"
    assert market_session_status(_moment(2026, 12, 7, 15, 35))["status"] == "CLOSED_POST_SESSION"
