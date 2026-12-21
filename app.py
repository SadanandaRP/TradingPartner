from contextlib import asynccontextmanager
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from core.config import settings
from routers.api import router
from routers.strategy import router as strategy_router
from routers.market import router as market_router
from services.fyers_connection import router as fyers_router
from routers.premarket import router as premarket_router
from strategy_research.router import router as strategy_research_router

BASE = Path(__file__).resolve().parent
STATIC_DIR = BASE / "static"
DASHBOARD_FILE = STATIC_DIR / "index.html"
_RUNTIME_PROCESS_LOCK = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Own one process lock and reset ephemeral market state before workers start."""
    from core.database import initialize_database
    from core.process_lock import acquire_process_lock
    from services.fyers_history import reset_history_cache_for_new_process

    global _RUNTIME_PROCESS_LOCK
    process_lock = acquire_process_lock(settings.database_path)
    _RUNTIME_PROCESS_LOCK = process_lock
    workers_may_have_started = False
    try:
        # No database connection or background worker may race this reset.
        initialize_database()
        reset_history_cache_for_new_process()

        from services.paper_guardian_worker import start_guardian_worker
        from services.fyers_data_socket import start_fyers_data_socket
        from services.rolling_indicators import start_rolling_indicator_worker
        from services.research_scanner_worker import start_research_scanner
        from services.scanner_history_preload import defer_history_preload_until_auth
        from services.premarket_intelligence import start_premarket_worker
        from services.deferred_research_scheduler import start_scheduler

        workers_may_have_started = True
        start_guardian_worker()
        start_rolling_indicator_worker()
        start_fyers_data_socket()
        # Defer history REST calls until OAuth installs a verified in-memory token.
        defer_history_preload_until_auth()
        start_research_scanner()
        start_premarket_worker()
        # Heavy historical research remains queued until the verified NSE post-market window.
        start_scheduler()
        yield
    finally:
        # Close the REST admission gate before stopping service workers. This
        # prevents shutdown callbacks or late worker iterations from submitting
        # fresh FYERS HTTP requests while the process is winding down.
        try:
            from services.fyers_connection import begin_fyers_rest_shutdown
            rest_shutdown = begin_fyers_rest_shutdown()
            if rest_shutdown.get("active_workers"):
                import logging
                logging.getLogger("tradingpartner.shutdown").warning(
                    "FYERS REST calls still active at shutdown start: %s",
                    ", ".join(rest_shutdown["active_workers"]),
                )
        except Exception:
            import logging
            logging.getLogger("tradingpartner.shutdown").exception(
                "Could not close FYERS REST admission gate."
            )
        still_running = []
        if workers_may_have_started:
            still_running = await _stop_background_services()
        # An active daemon REST SDK call cannot write application state and
        # cannot hold the interpreter open. Non-daemon service workers must
        # stop before releasing the database/process lock.
        if not still_running:
            process_lock.release()
            _RUNTIME_PROCESS_LOCK = None


async def _stop_background_services():
    """Stop every owned service in order and wait for its bounded stop routine."""
    import logging
    import threading

    logger = logging.getLogger("tradingpartner.shutdown")
    from services.paper_guardian_worker import stop_guardian_worker
    from services.research_scanner_worker import stop_research_scanner
    from services.scanner_history_preload import stop_history_preload_worker
    from services.fyers_data_socket import stop_fyers_data_socket
    from services.rolling_indicators import stop_rolling_indicator_worker
    from services.premarket_intelligence import stop_premarket_worker
    from services.deferred_research_scheduler import stop_scheduler

    # Stop the socket first so no new market events arrive while consumers and
    # research workers are winding down. Each service owns and reports its join.
    tasks = (
        ("fyers_socket", stop_fyers_data_socket),
        ("rolling_indicators", stop_rolling_indicator_worker),
        ("paper_guardian", stop_guardian_worker),
        ("research_scanner", stop_research_scanner),
        ("startup_history_preload", stop_history_preload_worker),
        ("premarket_intelligence", stop_premarket_worker),
        ("deferred_research_scheduler", stop_scheduler),
    )
    still_running = []
    for name, callback in tasks:
        try:
            result = callback()
            if not isinstance(result, dict):
                result = {}
        except Exception as exc:
            logger.exception("Background service shutdown failed: %s", name)
            still_running.append(name + ":shutdown_error:" + type(exc).__name__)
            continue

        active = []
        for key in ("worker_alive", "thread_alive", "worker_detached",
                    "research_workers_alive", "socket_closer_alive",
                    "post_connect_setup_pending"):
            value = result.get(key)
            if value is True:
                active.append(key)
            elif isinstance(value, list):
                active.extend(str(item) for item in value)
        active.extend(result.get("pipeline_workers_alive") or [])
        if result.get("shutdown_error"):
            active.append("shutdown_error")
        if active:
            still_running.append(name + ":" + ";".join(dict.fromkeys(active)))

    active_fyers = [
        thread.name for thread in threading.enumerate()
        if thread.is_alive()
        and thread.name.startswith("TradingPartnerFyers")
        and not thread.daemon
    ]
    # Daemon REST SDK calls may be uninterruptible inside third-party network
    # code. They are deliberately excluded from the process-lock gate: they
    # cannot hold process exit open and cannot mutate local application state.
    if active_fyers:
        still_running.extend(name for name in active_fyers if name not in still_running)
    abandoned_rest = [
        thread.name for thread in threading.enumerate()
        if thread.is_alive()
        and thread.name.startswith("TradingPartnerFyersRESTDaemon_")
        and thread.daemon
    ]
    if abandoned_rest:
        logger.warning(
            "FYERS REST SDK calls abandoned at process shutdown (daemon workers): %s",
            ", ".join(abandoned_rest),
        )
    if still_running:
        logger.error(
            "Shutdown left active workers; process lock remains held until process exit: %s",
            ", ".join(still_running),
        )
    else:
        logger.info("All TradingPartner background workers stopped cleanly.")
    return still_running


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
app.include_router(
    strategy_research_router,
    prefix="/api/strategy-research",
    tags=["Strategy Research & Enhancement"],
)

# Keep the dashboard assets available from /static/*.
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
app.mount("/strategy-research/assets", StaticFiles(directory=BASE / "strategy_research" / "assets"), name="strategy-research-assets")


@app.get("/", include_in_schema=False)
def home():
    """Send the browser to the canonical dashboard page."""
    return RedirectResponse(url="/dashboard", status_code=307)


@app.get("/strategy-research", include_in_schema=False)
def strategy_research_page():
    from fastapi import HTTPException
    page = BASE / "strategy_research" / "page.html"
    if not page.is_file():
        raise HTTPException(status_code=503, detail="Strategy Research page is missing.")
    return FileResponse(page, media_type="text/html")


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
    from services.rolling_indicators import snapshot as rolling_indicator_snapshot
    from services.premarket_intelligence import snapshot as premarket_snapshot

    guardian = guardian_snapshot()
    scanner = scanner_snapshot()
    socket = socket_snapshot()
    rolling_indicators = rolling_indicator_snapshot()
    premarket = premarket_snapshot()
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
        "rolling_indicators": rolling_indicators,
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
