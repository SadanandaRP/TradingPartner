"""Verified NSE trading calendar and per-session intraday schedules.

Unknown special sessions are deliberately treated as non-trading until their
exchange timings are explicitly recorded in the calendar file.
"""
import json
import os
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
REGULAR_OPEN = time(9, 15)
REGULAR_CLOSE = time(15, 30)
BAR_MINUTES = 5


def _parse_special_sessions(raw):
    if not isinstance(raw, list):
        raise ValueError("invalid special_sessions schema")
    parsed = {}
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError("invalid special session entry")
        day = date.fromisoformat(str(item["date"]))
        key = day.isoformat()
        if key in parsed:
            raise ValueError("duplicate special session date")
        status = str(item.get("status") or "BLOCKED").upper()
        entry = {
            "date": key,
            "session": str(item.get("session") or "SPECIAL").upper(),
            "status": status,
            "policy": str(item.get("policy") or ""),
            "event": str(item.get("event") or ""),
            "source": str(item.get("source") or ""),
        }
        if status == "VERIFIED":
            opening = time.fromisoformat(str(item["open_time"]))
            closing = time.fromisoformat(str(item["close_time"]))
            if opening.second or opening.microsecond or closing.second or closing.microsecond:
                raise ValueError("special session times must be minute-aligned")
            open_minutes = opening.hour * 60 + opening.minute
            close_minutes = closing.hour * 60 + closing.minute
            duration = close_minutes - open_minutes
            if (duration <= 0 or duration % BAR_MINUTES
                    or open_minutes % BAR_MINUTES or close_minutes % BAR_MINUTES):
                raise ValueError("special session boundaries and duration must align to five-minute bars")
            entry.update({
                "open_time": opening.isoformat(timespec="minutes"),
                "close_time": closing.isoformat(timespec="minutes"),
                "interval_minutes": BAR_MINUTES,
                "expected_candles": duration // BAR_MINUTES,
            })
        parsed[key] = entry
    return parsed


def load_nse_holidays():
    path = os.getenv("NSE_HOLIDAYS_FILE", "data/nse_holidays.json")
    p = Path(path)
    if not p.is_file():
        return {"available": False, "reason": "NSE_HOLIDAY_FILE_MISSING",
                "holidays": set(), "special_sessions": {}, "path": str(p)}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if data.get("exchange") != "NSE" or not isinstance(data.get("holidays"), list):
            raise ValueError("invalid exchange calendar schema")
        holidays = {date.fromisoformat(str(x)).isoformat() for x in data["holidays"]}
        special_sessions = _parse_special_sessions(data.get("special_sessions", []))
        years = {date.fromisoformat(x).year for x in holidays}
        years.update(date.fromisoformat(x).year for x in special_sessions)
        declared_years = data.get("calendar_years")
        if declared_years is None:
            # Preserve compatibility for other callers using older calendar
            # files; historical replay separately fails closed if these
            # inferred years do not cover its requested warm-up and replay.
            calendar_years = set(years)
        else:
            if (
                not isinstance(declared_years, list)
                or not declared_years
                or any(isinstance(value, bool) or not isinstance(value, int) for value in declared_years)
                or len(declared_years) != len(set(declared_years))
            ):
                raise ValueError("invalid calendar_years schema")
            calendar_years = set(declared_years)
            if not years.issubset(calendar_years):
                raise ValueError("calendar dates fall outside declared calendar_years")
        current_year = datetime.now(IST).date().year
        if current_year not in calendar_years:
            return {"available": False, "reason": "NSE_HOLIDAY_CALENDAR_STALE",
                    "holidays": holidays, "special_sessions": special_sessions,
                    "calendar_years": sorted(calendar_years), "path": str(p)}
        return {"available": True, "reason": None, "holidays": holidays,
                "special_sessions": special_sessions,
                "calendar_years": sorted(calendar_years), "path": str(p)}
    except Exception:
        return {"available": False, "reason": "NSE_HOLIDAY_FILE_INVALID",
                "holidays": set(), "special_sessions": {}, "path": str(p)}


def nse_session_schedule(session_date: date, holidays=None, special_sessions=None):
    """Return verified 5m candle schedule, or None for a non-session/unknown special day."""
    if isinstance(session_date, datetime) or not isinstance(session_date, date):
        raise ValueError("session_date must be a date without a time component")
    holiday_dates = {str(value) for value in (holidays or [])}
    special_map = special_sessions or {}
    special = special_map.get(session_date.isoformat())
    if special is not None:
        if str(special.get("status") or "").upper() != "VERIFIED":
            return None
        opening = time.fromisoformat(special["open_time"])
        closing = time.fromisoformat(special["close_time"])
        return {
            "session_date": session_date.isoformat(),
            "open_time": opening,
            "close_time": closing,
            "interval_minutes": BAR_MINUTES,
            "expected_candles": int(special["expected_candles"]),
            "kind": str(special.get("session") or "SPECIAL"),
        }
    if session_date.weekday() >= 5 or session_date.isoformat() in holiday_dates:
        return None
    return {
        "session_date": session_date.isoformat(),
        "open_time": REGULAR_OPEN,
        "close_time": REGULAR_CLOSE,
        "interval_minutes": BAR_MINUTES,
        "expected_candles": 75,
        "kind": "REGULAR",
    }


def previous_nse_session(session_date: date, holidays: set[str], special_sessions=None) -> date:
    """Return the immediately preceding verified NSE session, including special sessions."""
    if isinstance(session_date, datetime) or not isinstance(session_date, date):
        raise ValueError("session_date must be a date without a time component")
    cursor = session_date - timedelta(days=1)
    while nse_session_schedule(cursor, holidays, special_sessions) is None:
        cursor -= timedelta(days=1)
    return cursor


def is_nse_trading_day(session_date: date, holidays: set[str] | None = None,
                       special_sessions=None) -> bool:
    return nse_session_schedule(session_date, holidays, special_sessions) is not None
