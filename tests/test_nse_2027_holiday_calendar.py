import json
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

from services.exchange_calendar import load_nse_holidays
from services.market_session import market_session_status


def test_official_nse_2027_holidays_are_available_and_blocked(monkeypatch):
    calendar_path = Path(__file__).resolve().parents[1] / "data" / "nse_holidays.json"
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(calendar_path))

    calendar = load_nse_holidays()

    assert calendar["available"] is True
    assert {
        "2027-01-26", "2027-03-10", "2027-03-22", "2027-03-26",
        "2027-04-14", "2027-04-15", "2027-04-19", "2027-05-17",
        "2027-06-16", "2027-10-29",
    }.issubset(calendar["holidays"])


def test_unsupported_2027_muhurat_session_is_fail_closed(monkeypatch):
    calendar_path = Path(__file__).resolve().parents[1] / "data" / "nse_holidays.json"
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(calendar_path))
    moment = datetime(2027, 10, 29, 11, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    result = market_session_status(moment, clock_report={"status": "VALID"})

    assert result["status"] == "CLOSED_EXCHANGE_HOLIDAY"
    assert result["market_open"] is False
    assert result["entry_window_allowed_by_clock"] is False
