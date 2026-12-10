"""Exchange calendar loader. Missing or malformed holiday data blocks new entries."""
import json,os
from datetime import date,datetime,timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

def load_nse_holidays():
    path=os.getenv("NSE_HOLIDAYS_FILE","data/nse_holidays.json")
    p=Path(path)
    if not p.is_file():return {"available":False,"reason":"NSE_HOLIDAY_FILE_MISSING","holidays":set(),"path":str(p)}
    try:
        data=json.loads(p.read_text(encoding="utf-8"))
        if data.get("exchange")!="NSE" or not isinstance(data.get("holidays"),list):raise ValueError("invalid exchange calendar schema")
        holidays={date.fromisoformat(x).isoformat() for x in data["holidays"]}
        years={date.fromisoformat(x).year for x in holidays}
        current_year=datetime.now(ZoneInfo("Asia/Kolkata")).date().year
        if current_year not in years:
            return {"available":False,"reason":"NSE_HOLIDAY_CALENDAR_STALE","holidays":holidays,"path":str(p)}
        return {"available":True,"reason":None,"holidays":holidays,"path":str(p)}
    except Exception:
        return {"available":False,"reason":"NSE_HOLIDAY_FILE_INVALID","holidays":set(),"path":str(p)}


def previous_nse_session(session_date: date, holidays: set[str]) -> date:
    """Return the immediately preceding NSE weekday not present in the verified holiday set."""
    if isinstance(session_date,datetime) or not isinstance(session_date,date):
        raise ValueError("session_date must be a date without a time component")
    cursor=session_date-timedelta(days=1)
    while cursor.weekday()>=5 or cursor.isoformat() in holidays:
        cursor-=timedelta(days=1)
    return cursor


def is_nse_trading_day(session_date: date, holidays: set[str] | None = None) -> bool:
    if isinstance(session_date,datetime) or not isinstance(session_date,date):
        raise ValueError("session_date must be a date without a time component")
    holidays=holidays or set()
    return session_date.weekday()<5 and session_date.isoformat() not in holidays
