"""NSE cash-equity session clock in Asia/Kolkata (IST)."""
from datetime import datetime, time
from zoneinfo import ZoneInfo

from services.exchange_calendar import load_nse_holidays
from core.time_utils import require_aware
from services.clock_health import get_clock_health

IST = ZoneInfo("Asia/Kolkata")
REGULAR_OPEN = time(9, 15)
REGULAR_CLOSE = time(15, 30)


def market_session_status(moment: datetime | None = None, *, clock_report: dict | None = None) -> dict:
    """Evaluate the NSE session using one consistent, caller-supplied clock report when available."""
    moment = moment or datetime.now(IST)
    moment = require_aware(moment, field="moment")
    local = moment.astimezone(IST)
    day = local.date()
    clock = local.time().replace(tzinfo=None)
    calendar = load_nse_holidays()
    clock_report = clock_report if clock_report is not None else get_clock_health()
    clock_verified = clock_report.get("status") == "VALID"
    weekday = day.weekday() < 5

    base = {
        "exchange": "NSE",
        "segment": "CASH_EQUITY",
        "timezone": "Asia/Kolkata",
        "session_date": day.isoformat(),
        "local_time": local.isoformat(),
        "calendar_verified": bool(calendar.get("available")),
        "calendar_file": calendar.get("path"),
        "is_trading_day": False,
        "market_open": False,
        "regular_open": REGULAR_OPEN.isoformat(),
        "regular_close": REGULAR_CLOSE.isoformat(),
        "entry_window_allowed_by_clock": False,
        "clock_verified": clock_verified,
        "clock_health": clock_report,
    }

    if not weekday:
        return base | {
            "status": "CLOSED_WEEKEND",
            "label": "CLOSED · WEEKEND",
            "reason": "NSE cash-equity regular trading is closed on Saturdays and Sundays.",
        }

    if not calendar.get("available"):
        return base | {
            "status": "CALENDAR_UNVERIFIED",
            "label": "CALENDAR UNVERIFIED",
            "reason": calendar.get("reason") or "NSE holiday calendar is unavailable.",
        }

    if day.isoformat() in calendar.get("holidays", set()):
        return base | {
            "status": "CLOSED_EXCHANGE_HOLIDAY",
            "label": "CLOSED · NSE HOLIDAY",
            "reason": "The configured NSE cash-equity holiday calendar marks this date as closed.",
        }

    base["is_trading_day"] = True
    if clock < time(9, 0):
        status, label, reason = "CLOSED_PRE_SESSION", "CLOSED · PRE-SESSION", "Regular NSE cash trading has not started."
    elif clock < REGULAR_OPEN:
        status, label, reason = "PRE_OPEN", "PRE-OPEN", "NSE pre-open session; strategy entries are not permitted."
    elif clock < REGULAR_CLOSE:
        status, label, reason = "OPEN", "OPEN · NSE CASH", "Regular NSE cash-equity session."
        base["market_open"] = True
        # One continuous IST entry window; compare timezone-aware datetimes
        # after conversion to Asia/Kolkata, never formatted 12-hour strings.
        within_entry_window = time(9, 45) <= clock < time(14, 45)
        base["entry_window_allowed_by_clock"]=within_entry_window and clock_verified
        if within_entry_window and not clock_verified:
            reason="Dual-source NTP clock verification is unavailable or outside the 50ms limit; entries are disabled."
    else:
        status, label, reason = "CLOSED_POST_SESSION", "CLOSED · POST-SESSION", "Regular NSE cash-equity trading has ended for the day."

    return base | {"status": status, "label": label, "reason": reason}
