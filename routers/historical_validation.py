"""Isolated operator endpoint for selecting a historical replay window."""
from fastapi import APIRouter, HTTPException, Query

router = APIRouter()


@router.post("/historical-validation/run")
def start_historical_validation(
    period: str = Query(default="1M"),
    months: list[str] = Query(default=[]),
):
    """Queue the requested historical period and optional calendar-month selection."""
    from services.historical_validation_worker import start

    selected_period = str(period or "1M").upper()
    if selected_period not in {"1M", "3M", "6M", "1Y"}:
        raise HTTPException(
            status_code=422,
            detail="Unsupported replay period. Choose 1M, 3M, 6M or 1Y.",
        )
    try:
        return start(selected_period, months=months)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
