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

        from services.candle_store import start_worker as start_candle_store_worker
        from services.quote_snapshot_store import start_worker as start_quote_snapshot_store_worker
        from services.paper_guardian_worker import start_guardian_worker
        from services.rolling_indicators import start_rolling_indicator_worker
        from services.research_scanner_worker import start_research_scanner
        from services.scanner_history_preload import defer_history_preload_until_auth
        from services.premarket_intelligence import start_premarket_worker
        from services.deferred_research_scheduler import start_scheduler
        from services.startup_alignment import initialize_startup_alignment

        workers_may_have_started = True
        # Start the canonical candle read model before any aligned live producer
        # or history-preload worker can publish into it.
        start_candle_store_worker()
        initialize_startup_alignment()
        # Copy existing socket quote snapshots independently of scanner runs.
        start_quote_snapshot_store_worker()
        start_guardian_worker()
        start_rolling_indicator_worker()
        # Authenticated socket and history workers dispatch independently at the
        # next future 5-minute wall-clock boundary after OAuth.
        defer_history_preload_until_auth()
        start_research_scanner()
        start_premarket_worker()
        # Heavy historical research remains queued until the verified NSE post-market window.
        start_scheduler()
        yield
    finally:
        still_running = []
        if workers_may_have_started:
            still_running = await _stop_background_services()
        # If a worker did not stop, retain the OS lock until this process exits.
        # A second process must never reset the DB while an old daemon worker writes.
        if not still_running:
            process_lock.release()
            _RUNTIME_PROCESS_LOCK = None


async def _stop_background_services():
    """Stop background services concurrently with a bounded shutdown."""
    import logging
    import threading
    import time

    logger = logging.getLogger("tradingpartner.shutdown")
    # Close the scheduler's dispatch gate before socket shutdown is dispatched.
    # This prevents a queued aligned-start wrapper from starting the socket
    # after the socket's shutdown callback has already completed.
    from services.startup_alignment import stop_startup_alignment
    try:
        stop_startup_alignment()
    except Exception:
        logger.exception("Could not close authenticated startup dispatch gate")
    from services.paper_guardian_worker import stop_guardian_worker
    from services.research_scanner_worker import stop_research_scanner
    from services.scanner_history_preload import stop_history_preload_worker
    from services.fyers_data_socket import stop_fyers_data_socket
    from services.fyers_connection import shutdown_fyers_rest_executor
    from services.rolling_indicators import stop_rolling_indicator_worker
    from services.premarket_intelligence import stop_premarket_worker
    from services.deferred_research_scheduler import stop_scheduler

    quote_store_state = {}
    try:
        from services.quote_snapshot_store import stop_worker as stop_quote_snapshot_store_worker
        quote_store_state = stop_quote_snapshot_store_worker(timeout=2.0)
    except Exception as exc:
        logger.exception("Quote Snapshot Store shutdown failed")
        quote_store_state = {"worker_alive": True, "shutdown_error": type(exc).__name__}

    tasks = (
        ("fyers_socket", stop_fyers_data_socket),
        ("rolling_indicators", stop_rolling_indicator_worker),
        ("paper_guardian", stop_guardian_worker),
        ("research_scanner", stop_research_scanner),
        ("startup_history_preload", stop_history_preload_worker),
        ("premarket_intelligence", stop_premarket_worker),
        ("deferred_research_scheduler", stop_scheduler),
    )
    results = {}
    result_lock = threading.Lock()

    def run_task(name, callback):
        try:
            result = callback()
            if not isinstance(result, dict):
                result = {}
        except Exception as exc:
            logger.exception("Background service shutdown failed: %s", name)
            result = {"shutdown_error": type(exc).__name__}
        with result_lock:
            results[name] = result

    threads = []
    for name, callback in tasks:
        thread = threading.Thread(
            target=run_task, args=(name, callback),
            name=f"TradingPartnerStop-{name}", daemon=True,
        )
        threads.append(thread)
        thread.start()

    # Stop callbacks run concurrently. Allow the scanner to finish its current
    # bounded research cycle and give the other services time to join without
    # blocking shutdown indefinitely. launch_pc_app.py allows 30 seconds.
    deadline = time.monotonic() + 22.0
    for thread in threads:
        thread.join(timeout=max(0.0, deadline - time.monotonic()))

    still_running = [thread.name for thread in threads if thread.is_alive()]
    try:
        rest_shutdown = shutdown_fyers_rest_executor(timeout=2.0)
        if rest_shutdown.get("pending_after_timeout"):
            still_running.append("fyers_rest_executor:pending_requests")
    except Exception as exc:
        logger.exception("FYERS REST executor shutdown failed")
        still_running.append("fyers_rest_executor:" + type(exc).__name__)
    if quote_store_state.get("shutdown_error"):
        still_running.append("quote_snapshot_store:shutdown_error")
    for name, result in results.items():
        if result.get("shutdown_error"):
            still_running.append(name + ":shutdown_error")

    # Stop callbacks use bounded joins. A worker can finish just after its
    # callback returns, so do not treat its returned snapshot as final evidence.
    # Allow a short drain interval, then inspect actual thread liveness again.
    owned_worker_prefixes = (
        "TradingPartnerFyers",
        "TradingPartnerResearchScanner",
        "TradingPartnerStartupHistoryPreload",
        "TradingPartnerPaperGuardian",
        "TradingPartnerRollingIndicatorWorker",
        "TradingPartnerPreMarket",
        "DeferredResearchScheduler",
        "TradingPartnerQuoteSnapshotStore",
        "TradingPartnerFiveMinuteBoundaryDispatch",
        "TradingPartnerAlignedStart-",
    )

    def active_owned_workers():
        return sorted({
            thread.name for thread in threading.enumerate()
            if thread.is_alive()
            and any(thread.name.startswith(prefix) for prefix in owned_worker_prefixes)
        })

    drain_deadline = time.monotonic() + 2.5
    active_workers = active_owned_workers()
    while active_workers and time.monotonic() < drain_deadline:
        time.sleep(0.1)
        active_workers = active_owned_workers()
    still_running.extend(name for name in active_workers if name not in still_running)

    # The deferred scheduler owns two additional research threads whose names
    # are not part of the application worker prefix. Recheck their live handles
    # rather than trusting the stop callback's earlier snapshot.
    for module_name, getter_name, label in (
        ("services.historical_validation_worker", "worker_thread", "historical_validation"),
        ("services.missed_trade_audit", "worker_thread", "missed_trade_audit"),
    ):
        try:
            module = __import__(module_name, fromlist=[getter_name])
            worker = getattr(module, getter_name)()
            if worker and worker.is_alive():
                still_running.append(label + ":" + worker.name)
        except Exception:
            logger.exception("Could not verify shutdown state for %s", label)

    # Stop the canonical store only after every producer and downstream reader
    # has stopped. Its writer drains queued publications before exiting. If a
    # worker remains alive, retain the store and process lock until process exit.
    if not still_running:
        try:
            from services.candle_store import stop_worker as stop_candle_store_worker
            store_state = stop_candle_store_worker(timeout=4.0)
            if store_state.get("worker_alive"):
                still_running.append("candle_store:worker_alive")
        except Exception as exc:
            logger.exception("Candle Store shutdown failed")
            still_running.append("candle_store:" + type(exc).__name__)
    if still_running:
        logger.error(
            "Shutdown left active workers; process lock remains held until process exit: %s",
            ", ".join(still_running),
        )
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
    from services.quote_snapshot_store import snapshot as quote_snapshot_store_snapshot
    from services.candle_store import health as candle_store_health
    from services.startup_alignment import startup_alignment_snapshot
    from services.premarket_intelligence import snapshot as premarket_snapshot

    guardian = guardian_snapshot()
    scanner = scanner_snapshot()
    socket = socket_snapshot()
    rolling_indicators = rolling_indicator_snapshot()
    quote_snapshot_store = quote_snapshot_store_snapshot()
    candle_store = candle_store_health()
    startup_alignment = startup_alignment_snapshot()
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
        "quote_snapshot_store": quote_snapshot_store,
        "candle_store": candle_store,
        "startup_alignment": startup_alignment,
        "workers": {
            "paper_guardian": guardian,
            "candle_store": {**candle_store, "live_orders_enabled": False},
            "quote_snapshot_store": quote_snapshot_store,
            "rolling_indicators": rolling_indicators,
            "startup_alignment": {**startup_alignment, "live_orders_enabled": False},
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
