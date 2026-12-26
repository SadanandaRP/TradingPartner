"""Isolated operator endpoint for selecting a historical replay window."""
from fastapi import APIRouter, HTTPException, Query

router = APIRouter()


@router.post("/historical-validation/run")
def start_historical_validation(period: str = Query(default="1M")):
    """Queue the requested historical period without changing live scanner routes."""
    from services.historical_validation_worker import start

    selected_period = str(period or "1M").upper()
    if selected_period not in {"1M", "3M", "6M", "1Y"}:
        raise HTTPException(
            status_code=422,
            detail="Unsupported replay period. Choose 1M, 3M, 6M or 1Y.",
        )
    return start(selected_period)
