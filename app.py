from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from core.config import settings
from core.database import initialize_database
from routers.api import router
from routers.strategy import router as strategy_router
from routers.market import router as market_router
from services.fyers_connection import router as fyers_router

BASE = Path(__file__).resolve().parent
STATIC_DIR = BASE / "static"
DASHBOARD_FILE = STATIC_DIR / "index.html"

initialize_database()

app = FastAPI(
    title="TradingPartner v21.9",
    version="21.9.0",
    description=(
        "Local-first paper-only trading governance dashboard "
        "with optional read-only FYERS market data."
    ),
)


@app.on_event("startup")
def start_paper_guardian():
    from services.paper_guardian_worker import start_guardian_worker

    start_guardian_worker()
    # Start the read-only market-data stream before the automatic scanner so
    # its first cycle can use WebSocket data when the connection is available.
    # The scanner retains its validated REST fallback during connection/recovery.
    from services.fyers_data_socket import start_fyers_data_socket
    start_fyers_data_socket()
    from services.research_scanner_worker import start_research_scanner
    start_research_scanner()


@app.on_event("shutdown")
def stop_paper_guardian():
    from services.paper_guardian_worker import stop_guardian_worker

    stop_guardian_worker()
    from services.research_scanner_worker import stop_research_scanner
    stop_research_scanner()
    from services.fyers_data_socket import stop_fyers_data_socket
    stop_fyers_data_socket()


app.include_router(router, prefix="/api")
app.include_router(
    strategy_router,
    prefix="/api/strategy",
    tags=["Strategy Research"],
)
app.include_router(
    market_router,
    prefix="/api",
    tags=["NSE Market Intelligence"],
)
app.include_router(
    fyers_router,
    prefix="/api/fyers",
    tags=["FYERS"],
)

# Keep the dashboard assets available from /static/*.
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
def home():
    """Send the browser to the canonical dashboard page."""
    return RedirectResponse(url="/dashboard", status_code=307)


@app.get("/dashboard", include_in_schema=False)
def dashboard():
    """Serve the TradingPartner dashboard UI."""
    if not DASHBOARD_FILE.is_file():
        from fastapi import HTTPException

        raise HTTPException(
            status_code=503,
            detail="Dashboard UI file is missing: static/index.html",
        )
    return FileResponse(DASHBOARD_FILE, media_type="text/html")


@app.get("/healthz")
def healthz():
    return {
        "status": "ok",
        "mode": settings.app_env,
        "paper_only": True,
        "live_orders_enabled": False,
    }
