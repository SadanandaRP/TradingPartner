"""Isolated operator endpoints for selecting historical replay months."""
from fastapi import APIRouter, HTTPException, Query

router = APIRouter()


@router.get("/historical-validation/month-options")
def historical_validation_month_options():
    """Return the latest 12 completed-session months in IST."""
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    from services.historical_validation_worker import _last_completed_session_end_date
    from services.exchange_calendar import load_nse_holidays, refresh_nse_holiday_calendar

    now = datetime.now(timezone.utc)
    local_now = now.astimezone(ZoneInfo("Asia/Kolkata"))
    refresh_nse_holiday_calendar({local_now.year})
    calendar = load_nse_holidays()
    if calendar.get("available"):
        anchor = _last_completed_session_end_date(
            local_now.date(), now, calendar.get("holidays") or set(),
            calendar.get("special_sessions") or {},
        )
    else:
        anchor = local_now.date()
    month_index = anchor.year * 12 + anchor.month - 1
    months = []
    for offset in range(11, -1, -1):
        year, month_zero = divmod(month_index - offset, 12)
        month = month_zero + 1
        months.append({
            "value": f"{year:04d}-{month:02d}",
            "label": datetime(year, month, 1).strftime("%b %Y"),
        })
    return {"anchor_date": anchor.isoformat(), "months": months}


@router.post("/historical-validation/run")
def start_historical_validation(months: str = Query(default="")):
    """Queue the selected months without changing live scanner routes."""
    from services.historical_validation_worker import start

    selected_months = [value.strip() for value in str(months or "").split(",") if value.strip()]
    if not selected_months:
        raise HTTPException(status_code=422, detail="Select at least one replay month.")
    try:
        return start(selected_months)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
