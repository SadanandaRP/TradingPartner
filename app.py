from contextlib import asynccontextmanager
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
from routers.premarket import router as premarket_router

BASE = Path(__file__).resolve().parent
STATIC_DIR = BASE / "static"
DASHBOARD_FILE = STATIC_DIR / "index.html"

initialize_database()

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start background services once and stop them with a bounded shutdown."""
    from services.paper_guardian_worker import start_guardian_worker
    from services.fyers_data_socket import start_fyers_data_socket
    from services.candle_history_bootstrap import start_candle_history_bootstrap
    from services.research_scanner_worker import start_research_scanner
    from services.premarket_intelligence import start_premarket_worker
    from services.deferred_research_scheduler import start_scheduler

    start_guardian_worker()
    # Start the read-only market-data stream before the automatic scanner so
    # its first cycle can use WebSocket data when the connection is available.
    # The scanner retains its validated REST fallback during connection/recovery.
    start_fyers_data_socket()
    # Fetch the initial provider history at a controlled pace before allowing
    # strategy scans; live WebSocket candle construction runs concurrently.
    start_candle_history_bootstrap()
    start_research_scanner()
    start_premarket_worker()
    # Heavy historical research remains queued until the verified NSE post-market window.
    start_scheduler()

    try:
        yield
    finally:
        await _stop_background_services()


async def _stop_background_services():
    """Stop background services concurrently with a bounded shutdown."""
    import logging
    import threading
    import time

    logger = logging.getLogger("tradingpartner.shutdown")
    from services.paper_guardian_worker import stop_guardian_worker
    from services.research_scanner_worker import stop_research_scanner
    from services.fyers_data_socket import stop_fyers_data_socket
    from services.candle_history_bootstrap import stop_candle_history_bootstrap
    from services.premarket_intelligence import stop_premarket_worker
    from services.deferred_research_scheduler import stop_scheduler

    tasks = (
        ("fyers_socket", stop_fyers_data_socket),
        ("candle_history_bootstrap", stop_candle_history_bootstrap),
        ("paper_guardian", stop_guardian_worker),
        ("research_scanner", stop_research_scanner),
        ("premarket_intelligence", stop_premarket_worker),
        ("deferred_research_scheduler", stop_scheduler),
    )
    threads = []
    for name, callback in tasks:
        thread = threading.Thread(
            target=lambda cb=callback, label=name: _run_shutdown_task(cb, label, logger),
            name=f"TradingPartnerStop-{name}",
            daemon=True,
        )
        threads.append(thread)
        thread.start()

    deadline = time.monotonic() + 4.5
    for thread in threads:
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    still_running = [thread.name for thread in threads if thread.is_alive()]
    if still_running:
        logger.warning(
            "Shutdown deadline reached; stop tasks still running: %s",
            ", ".join(still_running),
        )


def _run_shutdown_task(callback, name, logger):
    try:
        callback()
    except Exception:
        logger.exception("Background service shutdown failed: %s", name)


app = FastAPI(
    title="TradingPartner v21.9",
    version="21.9.0",
    description=(
        "Local-first paper-only trading governance dashboard "
        "with optional read-only FYERS market data."
    ),
    lifespan=lifespan,
)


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
app.include_router(
    premarket_router,
    prefix="/api",
    tags=["Pre-market Intelligence"],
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


@app.get("/api/clock-sync")
def clock_sync():
    """Return the server wall-clock timestamp for browser clock-offset measurement."""
    import time

    return {"server_time_ms": time.time_ns() / 1_000_000}


@app.get("/healthz")
def healthz():
    """Expose process and worker health without returning secrets or broker payloads."""
    from services.paper_guardian_worker import snapshot as guardian_snapshot
    from services.research_scanner_worker import snapshot as scanner_snapshot
    from services.fyers_data_socket import snapshot as socket_snapshot
    from services.premarket_intelligence import snapshot as premarket_snapshot
    from services.candle_history_bootstrap import snapshot as candle_history_snapshot

    guardian = guardian_snapshot()
    scanner = scanner_snapshot()
    socket = socket_snapshot()
    premarket = premarket_snapshot()
    candle_history = candle_history_snapshot()
    from services.worker_health import evaluate_worker_health
    worker_health = evaluate_worker_health(
        guardian, scanner, now_epoch=__import__("time").time()
    )
    return {
        "status": worker_health["status"],
        "mode": settings.app_env,
        "paper_only": True,
        "live_orders_enabled": False,
        "worker_health": worker_health,
        "candle_history_bootstrap": candle_history,
        "workers": {
            "paper_guardian": guardian,
            "research_scanner": {
                "status": scanner.get("last_status"),
                "worker_alive": bool(scanner.get("worker_alive")),
                "worker_started_at": scanner.get("worker_started_at"),
                "last_heartbeat_at": scanner.get("last_heartbeat_at"),
                "last_scan_at": scanner.get("last_scan_at"),
                "last_scan_cycle_id": scanner.get("last_scan_cycle_id"),
                "last_scan_audit_status": scanner.get("last_scan_audit_status"),
                "last_market_data_audit_status": scanner.get("last_market_data_audit_status"),
                "live_orders_enabled": False,
            },
            "fyers_read_only_socket": {
                "status": socket.get("status"),
                "connected": bool(socket.get("connected")),
                "last_message_at": socket.get("last_message_at"),
                "recovery_required": bool(socket.get("recovery_required")),
                "live_orders_enabled": False,
            },
            "premarket_intelligence": {
                "status": premarket.get("status"),
                "worker_alive": bool(premarket.get("worker_alive")),
                "last_run_at": premarket.get("last_run_at"),
                "completed": premarket.get("completed"),
                "total": premarket.get("total"),
                "entry_authorized": False,
                "live_orders_enabled": False,
            },
        },
    }
