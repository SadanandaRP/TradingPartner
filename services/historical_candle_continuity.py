"""Continuity checks for historical 5-minute candle prefixes."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from core.time_utils import normalize_epoch_seconds
from services.exchange_calendar import nse_session_schedule, previous_nse_session

IST = ZoneInfo("Asia/Kolkata")
INTERVAL = timedelta(minutes=5)


def is_next_historical_bar(previous, current, holidays=None, special_sessions=None):
    """Accept adjacent bars or the next verified session's opening bar."""
    left = normalize_epoch_seconds(previous)
    right = normalize_epoch_seconds(current)
    previous_local = datetime.fromtimestamp(left, IST)
    current_local = datetime.fromtimestamp(right, IST)
    if previous_local.date() == current_local.date():
        return right - left == int(INTERVAL.total_seconds())
    if right <= left:
        return False
    previous_day = previous_local.date()
    current_day = current_local.date()
    if previous_nse_session(current_day, holidays or set(), special_sessions or {}) != previous_day:
        return False
    left_schedule = nse_session_schedule(previous_day, holidays, special_sessions)
    right_schedule = nse_session_schedule(current_day, holidays, special_sessions)
    if not left_schedule or not right_schedule:
        return False
    left_open = datetime.combine(previous_day, left_schedule["open_time"], IST)
    left_close = datetime.combine(previous_day, left_schedule["close_time"], IST)
    right_open = datetime.combine(current_day, right_schedule["open_time"], IST)
    count = (left_close - left_open) // INTERVAL
    return (count > 0 and previous_local == left_open + (count - 1) * INTERVAL
            and current_local == right_open)
