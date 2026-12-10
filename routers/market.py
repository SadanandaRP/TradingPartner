"""NSE market-session and FYERS market-intelligence endpoints."""
from fastapi import APIRouter

from services.market_intelligence import market_intelligence_snapshot
from services.market_session import market_session_status

router = APIRouter()


@router.get("/market/session")
def market_session():
    return market_session_status()


@router.get("/market/intelligence")
def market_intelligence():
    return market_intelligence_snapshot()
