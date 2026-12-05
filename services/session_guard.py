from datetime import datetime, time
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

def session_policy(moment: datetime) -> dict:
    if moment.tzinfo is None:
        raise ValueError("moment must be timezone-aware")
    local = moment.astimezone(IST)
    t = local.time().replace(tzinfo=None)
    if t < time(8, 15): activity, entries = "PRE_WAKE", False
    elif t < time(8, 30): activity, entries = "WAKE_AND_HOLIDAY_CHECK", False
    elif t < time(9, 15): activity, entries = "WARMUP_AND_DATA_INTEGRITY", False
    elif t < time(9, 45): activity, entries = "OPENING_OBSERVATION_AND_REGIME_CONFIRMATION", False
    elif t < time(11, 30): activity, entries = "PRIMARY_WINDOW", True
    elif t < time(13, 30): activity, entries = "MIDDAY_CONFIRMATION", True
    elif t < time(14, 45): activity, entries = "SECONDARY_WINDOW", True
    elif t < time(15, 12): activity, entries = "ENTRY_FREEZE_AND_CANCEL_SWEEP", False
    elif t < time(15, 15): activity, entries = "EOD_SQUARE_OFF_AND_RECONCILIATION", False
    elif t < time(15, 35): activity, entries = "LEDGER_AND_DUAL_RECONCILED_SHUTDOWN", False
    else: activity, entries = "POST_SESSION", False
    return {"session_date": local.date().isoformat(), "activity": activity,
            "new_entries_allowed_by_clock": entries, "timezone": "Asia/Kolkata",
            "note": "NSE holiday and broker/data health gates are separate mandatory checks."}

def is_nse_trading_day(session_date, holidays: set[str] | None = None) -> bool:
    holidays = holidays or set()
    return session_date.weekday() < 5 and session_date.isoformat() not in holidays
