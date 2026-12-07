"""Read-only pre-market intelligence endpoints."""
from fastapi import APIRouter
from services.premarket_intelligence import snapshot, request_premarket_run

router = APIRouter()


@router.get("/premarket/status")
def premarket_status():
    return snapshot()


@router.post("/premarket/run")
def run_premarket():
    """Queue a research refresh; it never authorizes or opens paper positions."""
    return request_premarket_run()
