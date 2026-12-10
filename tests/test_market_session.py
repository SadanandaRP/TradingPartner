from datetime import datetime, timezone
import pytest
from zoneinfo import ZoneInfo

from services.market_session import market_session_status

def _verified_clock():
    return {"status":"VALID","sources":{"time.google.com":{"offset_ms":1},
        "time.cloudflare.com":{"offset_ms":-1}}}

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def verified_ntp_clock(monkeypatch):
    monkeypatch.setattr("services.market_session.get_clock_health", _verified_clock)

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


def test_unverified_ntp_clock_blocks_entry_window_even_when_market_is_open(monkeypatch):
    monkeypatch.setattr("services.market_session.get_clock_health",lambda: {
        "status":"UNVERIFIED","reason":"NTP_UNAVAILABLE"})
    monkeypatch.setattr("services.market_session.load_nse_holidays",lambda: {
        "available":True,"reason":None,"holidays":set(),"path":"calendar.json"})
    result=market_session_status(_moment(2026,12,7,10,0))
    assert result["status"]=="OPEN"
    assert result["market_open"] is True
    assert result["clock_verified"] is False
    assert result["entry_window_allowed_by_clock"] is False


@pytest.mark.parametrize("hour,minute,expected", [
    (9, 44, False),
    (9, 45, True),
    (13, 0, True),
    (13, 5, True),
    (14, 44, True),
    (14, 45, False),
])
def test_continuous_entry_window_uses_24_hour_ist_boundaries(monkeypatch, hour, minute, expected):
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": True, "reason": None, "holidays": set(), "path": "calendar.json"
    })
    result = market_session_status(_moment(2026, 12, 7, hour, minute))
    assert result["timezone"] == "Asia/Kolkata"
    assert result["local_time"].startswith(f"2026-12-07T{hour:02d}:{minute:02d}:")
    assert result["entry_window_allowed_by_clock"] is expected


def test_utc_timestamp_is_converted_to_ist_before_entry_window_comparison(monkeypatch):
    monkeypatch.setattr("services.market_session.load_nse_holidays", lambda: {
        "available": True, "reason": None, "holidays": set(), "path": "calendar.json"
    })
    # 07:35 UTC is 13:05 IST.
    result = market_session_status(datetime(2026, 12, 7, 7, 35, tzinfo=timezone.utc))
    assert result["local_time"].startswith("2026-12-07T13:05:")
    assert result["entry_window_allowed_by_clock"] is True
