"""Dedicated HTTP surface for Strategy Research & Enhancement."""
from pathlib import Path
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from strategy_research import worker

router = APIRouter()
PAGE = Path(__file__).resolve().parent / "page.html"


class ResearchRequest(BaseModel):
    period: str = Field(default="1M", pattern="^(1M|3M|6M|1Y)$")


@router.get("/status")
def status():
    return worker.snapshot()


@router.post("/run")
def run(request: ResearchRequest):
    try:
        return worker.start(request.period)
    except (ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/cancel")
def stop():
    return worker.cancel()


@router.get("/page", include_in_schema=False)
def page():
    if not PAGE.is_file():
        raise HTTPException(status_code=503, detail="Strategy Research page is missing.")
    return FileResponse(PAGE, media_type="text/html")
