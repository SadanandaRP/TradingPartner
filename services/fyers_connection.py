"""FYERS OAuth and read-only market-data connection.

Access tokens are intentionally held in process memory only. They are never
written to disk, returned to the browser, or included in logs.
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
import secrets
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from typing import Any
from urllib.parse import quote
from core.time_utils import require_aware

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import RedirectResponse

router = APIRouter()

# REST is isolated from the FYERS WebSocket SDK thread. Each bounded REST
# worker owns its own synchronous FyersModel client instance.
_REST_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="TradingPartnerFyersREST")
_REST_EXECUTOR_LOCK = threading.RLock()
_REST_FUTURES = set()
_REST_IN_FLIGHT = threading.BoundedSemaphore(4)
_REST_THREAD_LOCAL = threading.local()
_REST_CALL_TIMEOUT_SECONDS = 25.0
_REST_METHODS = frozenset({"history", "quotes", "depth"})
_lock = threading.RLock()
_pending_state: str | None = None
_pending_at: float = 0.0
_access_token: str | None = None
_fyers_client: Any = None
_connected_at: float | None = None
_token_expires_at: datetime | None = None
_token_expiry_monotonic: float | None = None
_last_error: str | None = None
IST = ZoneInfo("Asia/Kolkata")

def _next_token_expiry(now: datetime | None = None) -> datetime:
    """FYERS daily access tokens expire at 06:30 IST; use an aware local deadline."""
    current = datetime.now(IST) if now is None else require_aware(now, field="now").astimezone(IST)
    expiry = current.replace(hour=6, minute=30, second=0, microsecond=0)
    if current >= expiry:
        expiry += timedelta(days=1)
    return expiry

def _expire_token_if_needed(now: datetime | None = None, *, monotonic_now: float | None = None) -> bool:
    global _access_token, _fyers_client, _connected_at, _token_expires_at, _token_expiry_monotonic, _last_error
    current = datetime.now(IST) if now is None else require_aware(now, field="now").astimezone(IST)
    elapsed_clock = time.monotonic() if monotonic_now is None else float(monotonic_now)
    expired = False
    with _lock:
        wall_expired = _token_expires_at is not None and current >= _token_expires_at
        monotonic_expired = _token_expiry_monotonic is not None and elapsed_clock >= _token_expiry_monotonic
        if wall_expired or monotonic_expired:
            _access_token = None
            _fyers_client = None
            _connected_at = None
            _token_expires_at = None
            _token_expiry_monotonic = None
            _last_error = "FYERS access token expired; reconnect required."
            expired = True
    if expired:
        try:
            from services.fyers_data_socket import stop_fyers_data_socket
            stop_fyers_data_socket()
        except Exception:
            pass
    return expired

def _settings() -> tuple[str, str, str]:
    app_id = os.getenv("FYERS_APP_ID", "").strip()
    app_secret = os.getenv("FYERS_APP_SECRET", "").strip()
    redirect_uri = os.getenv(
        "FYERS_REDIRECT_URI", "http://127.0.0.1:8501/api/fyers/callback"
    ).strip()
    expected = "http://127.0.0.1:8501/api/fyers/callback"
    if not app_id or not app_secret:
        raise HTTPException(
            status_code=503,
            detail="FYERS credentials are not configured in the local .env file.",
        )
    if redirect_uri != expected:
        raise HTTPException(
            status_code=400,
            detail=f"FYERS_REDIRECT_URI must exactly equal {expected}",
        )
    return app_id, app_secret, redirect_uri


@router.get("/status")
def fyers_status(*, include_diagnostics: bool = False):
    """Expose safe diagnostics without mutating or stopping the live socket."""
    app_id = os.getenv("FYERS_APP_ID", "").strip()
    app_secret = os.getenv("FYERS_APP_SECRET", "").strip()
    credentials_configured = bool(app_id and app_secret)
    try:
        from fyers_apiv3 import fyersModel  # noqa: F401
        sdk_installed = True
    except Exception:
        sdk_installed = False
    with _lock:
        token_expired = bool(
            _access_token and _token_expiry_monotonic is not None
            and time.monotonic() >= _token_expiry_monotonic
        )
        connected = bool(_access_token and _fyers_client and not token_expired)
        if connected:
            state = "CONNECTED"
        elif not credentials_configured:
            state = "CONFIGURATION_REQUIRED"
        elif not sdk_installed:
            state = "SDK_MISSING"
        elif token_expired or (_last_error and "expired" in _last_error.lower()):
            state = "TOKEN_EXPIRED"
        elif _last_error:
            state = "ERROR"
        else:
            state = "NOT_CONNECTED"
        result = {
            "connected": connected,
            "connection_state": state,
            "provider": "FYERS",
            "data_access": "READ_ONLY",
            "live_orders_enabled": False,
            "token_storage": "PROCESS_MEMORY_ONLY",
            "credentials_configured": credentials_configured,
            "sdk_installed": sdk_installed,
            "redirect_uri_configured": bool(os.getenv("FYERS_REDIRECT_URI", "").strip()),
            "connected_at": _connected_at,
            "token_expires_at": _token_expires_at.isoformat() if _token_expires_at else None,
            "last_error": _last_error,
            "next_action": (
                "Open Connect FYERS and authorize the app" if credentials_configured and sdk_installed
                else "Add FYERS_APP_ID and FYERS_APP_SECRET to local .env" if not credentials_configured
                else "Install requirements.txt in the active virtual environment"
            ) if not connected else "FYERS read-only market data connected",
        }
        if include_diagnostics:
            result.update({
                "data_socket": __import__("services.fyers_data_socket", fromlist=["snapshot"]).snapshot(),
                "rest_budget": __import__("services.market_data", fromlist=["fyers_rest_budget_snapshot"]).fyers_rest_budget_snapshot(),
                "rest_usage": __import__("services.fyers_rest_telemetry", fromlist=["snapshot"]).snapshot(),
            })
        return result


@router.get("/data-socket/status")
def fyers_data_socket_status():
    """Safe diagnostics for the read-only streaming market-data connection."""
    from services.fyers_data_socket import snapshot
    return snapshot()


@router.get("/data-socket/candles")
def fyers_data_socket_candles(
    symbol: str = Query(default="RELIANCE", min_length=1, max_length=40),
    resolution: int = Query(default=5, ge=1, le=15),
    limit: int = Query(default=20, ge=1, le=200),
):
    """Inspect recent locally aggregated candles; these are not entry authorization."""
    if resolution not in (1, 5, 15):
        raise HTTPException(status_code=400, detail="resolution must be 1, 5 or 15 minutes.")
    from services.market_data import WATCHLIST, canonical_symbol
    from services.candle_store import read_candles, health as candle_store_health
    try:
        fyers_symbol = canonical_symbol(symbol)
        if fyers_symbol not in (*WATCHLIST.values(), "NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"):
            raise ValueError("symbol is not in the configured stream universe")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid NSE watchlist symbol.") from exc

    # Candle Store is the canonical downstream read model. Do not reach back
    # into the socket module or expose a second candle cache to dashboard APIs.
    candles = read_candles(fyers_symbol, resolution, completed_only=True, limit=limit)
    store = candle_store_health()
    return {
        "source": "CANONICAL_CANDLE_STORE",
        "symbol": symbol.upper(),
        "fyers_symbol": fyers_symbol,
        "resolution_minutes": resolution,
        "count": len(candles),
        "candles": candles,
        "candle_store_status": store.get("status"),
        "candle_store_worker_alive": store.get("worker_alive"),
        "candle_store_queue_depth": store.get("queue_depth"),
        "candle_store_last_error": store.get("last_error"),
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


@router.get("/login")
def fyers_login():
    global _pending_state, _pending_at, _last_error
    app_id, _secret, redirect_uri = _settings()
    try:
        from fyers_apiv3 import fyersModel

        state = secrets.token_urlsafe(32)
        session = fyersModel.SessionModel(
            client_id=app_id,
            redirect_uri=redirect_uri,
            response_type="code",
            state=state,
        )
        auth_url = session.generate_authcode()
        if not isinstance(auth_url, str) or not auth_url.startswith("https://"):
            raise RuntimeError("FYERS SDK did not return a valid HTTPS authorization URL")
        with _lock:
            _pending_state = state
            _pending_at = time.monotonic()
            _last_error = None
        return RedirectResponse(auth_url, status_code=302)
    except HTTPException:
        raise
    except Exception as exc:
        with _lock:
            _last_error = type(exc).__name__
        raise HTTPException(status_code=502, detail="Could not start FYERS authorization.") from exc


@router.get("/callback")
def fyers_callback(
    auth_code: str | None = Query(default=None),
    state: str | None = Query(default=None),
    s: str | None = Query(default=None),
    code: str | None = Query(default=None),
    message: str | None = Query(default=None),
):
    global _pending_state, _access_token, _fyers_client, _connected_at, _token_expires_at, _token_expiry_monotonic, _last_error
    if not auth_code:
        # Do not reflect arbitrary provider error text or sensitive query values.
        with _lock:
            _last_error = "OAUTH_CALLBACK_MISSING_AUTH_CODE"
        raise HTTPException(status_code=400, detail="FYERS authorization did not return an auth_code.")
    with _lock:
        expected_state = _pending_state
        issued_at = _pending_at
        _pending_state = None  # one-time use, including failed attempts
    if not expected_state or not state or not secrets.compare_digest(state, expected_state):
        with _lock:
            _last_error = "OAUTH_STATE_VALIDATION_FAILED"
        raise HTTPException(status_code=400, detail="OAuth state validation failed. Start login again.")
    if time.monotonic() - issued_at > 600:
        with _lock:
            _last_error = "OAUTH_LOGIN_EXPIRED"
        raise HTTPException(status_code=400, detail="FYERS login expired. Start login again.")
    if s and s.lower() != "ok":
        with _lock:
            _last_error = "OAUTH_PROVIDER_REJECTED"
        raise HTTPException(status_code=401, detail="FYERS authorization was rejected. Start login again.")

    stage = "OAUTH_CONFIGURATION_OR_SDK_FAILED"
    try:
        app_id, app_secret, redirect_uri = _settings()
        from fyers_apiv3 import fyersModel

        session = fyersModel.SessionModel(
            client_id=app_id,
            secret_key=app_secret,
            redirect_uri=redirect_uri,
            response_type="code",
            grant_type="authorization_code",
        )
        session.set_token(auth_code)
        stage = "OAUTH_TOKEN_EXCHANGE_FAILED"
        token_response = session.generate_token()
        token = token_response.get("access_token") if isinstance(token_response, dict) else None
        if not token or (token_response.get("s") not in (None, "ok")):
            raise RuntimeError("FYERS token exchange was unsuccessful")
        client = fyersModel.FyersModel(client_id=app_id, token=token, is_async=False, log_path="")
        stage = "OAUTH_PROFILE_VERIFICATION_FAILED"
        profile = client.get_profile()
        if not isinstance(profile, dict) or profile.get("s") != "ok":
            raise RuntimeError("FYERS profile verification failed")
        try:
            from services.fyers_data_socket import stop_fyers_data_socket
            stop_fyers_data_socket()
        except Exception:
            pass
        with _lock:
            _access_token = token
            _fyers_client = client
            _connected_at = time.time()
            issued_at_ist = datetime.now(IST)
            _token_expires_at = _next_token_expiry(issued_at_ist)
            _token_expiry_monotonic = time.monotonic() + (_token_expires_at - issued_at_ist).total_seconds()
            _last_error = None
        # Dispatch both authenticated workers immediately and independently.
        # Exchange-aligned candle timestamps are enforced inside the candle pipeline.
        stage = "AUTHENTICATED_STARTUP_SCHEDULING_FAILED"
        try:
            from services.startup_alignment import schedule_authenticated_startup
            schedule_authenticated_startup()
        except Exception as exc:
            import logging
            try:
                from services.startup_alignment import record_startup_schedule_error
                record_startup_schedule_error(exc)
            except Exception:
                pass
            logging.getLogger("tradingpartner.startup_alignment").exception(
                "Could not schedule authenticated FYERS startup"
            )
        return RedirectResponse(url="/dashboard?fyers=connected", status_code=303)
    except Exception as exc:
        with _lock:
            _access_token = None
            _fyers_client = None
            _connected_at = None
            _token_expires_at = None
            _token_expiry_monotonic = None
            _last_error = stage
        import logging
        logging.getLogger("tradingpartner.fyers_connection").exception(
            "FYERS OAuth callback failed at stage %s", stage
        )
        raise HTTPException(
            status_code=502,
            detail=f"FYERS authorization failed at stage: {stage}. Check local server logs for the underlying exception.",
        ) from exc


@router.get("/quotes")
def fyers_quotes(
    symbols: str = Query(default="NSE:RELIANCE-EQ", min_length=1, max_length=1500)
):
    requested = [item.strip() for item in symbols.split(",") if item.strip()]
    if not requested or len(requested) > 25 or any(
        not item.startswith("NSE:") or len(item) > 40 for item in requested
    ):
        raise HTTPException(status_code=400, detail="Provide 1–25 NSE symbols, comma-separated.")
    try:
        from services.market_data import record_fyers_rate_limit
        result = run_fyers_rest_call("quotes", {"symbols": ",".join(requested)})
        if not isinstance(result, dict) or result.get("s") != "ok":
            record_fyers_rate_limit(result)
            raise RuntimeError("FYERS quotes API returned an unsuccessful response")
        return {"source": "FYERS", "data_access": "READ_ONLY", "result": result}
    except Exception as exc:
        try:
            from services.market_data import record_fyers_rate_limit
            record_fyers_rate_limit({"message": str(exc)})
        except Exception:
            pass
        with _lock:
            global _last_error
            _last_error = type(exc).__name__
        raise HTTPException(status_code=502, detail="FYERS quote request failed.") from exc


def get_fyers_client():
    """Return the OAuth verification client (not used for market-data REST calls)."""
    _expire_token_if_needed()
    with _lock:
        return _fyers_client


def is_fyers_authenticated() -> bool:
    """Read authentication state without triggering socket lifecycle changes."""
    with _lock:
        return bool(
            _access_token and _fyers_client
            and (_token_expiry_monotonic is None or time.monotonic() < _token_expiry_monotonic)
        )


def _rest_worker_client():
    """Create/reuse a REST-only SDK client inside its owning worker thread.

    This path intentionally does not call _expire_token_if_needed(), because a
    REST request must never stop or restart the independent WebSocket lifecycle.
    """
    with _lock:
        token = _access_token
        expiry = _token_expiry_monotonic
        app_id = os.getenv("FYERS_APP_ID", "").strip()
    if not token or not app_id or (expiry is not None and time.monotonic() >= expiry):
        raise RuntimeError("FYERS REST authentication is unavailable or expired.")
    cached_token = getattr(_REST_THREAD_LOCAL, "token", None)
    client = getattr(_REST_THREAD_LOCAL, "client", None)
    if client is None or cached_token != token:
        from fyers_apiv3 import fyersModel
        client = fyersModel.FyersModel(client_id=app_id, token=token, is_async=False, log_path="")
        _REST_THREAD_LOCAL.token = token
        _REST_THREAD_LOCAL.client = client
    return client


def _invoke_fyers_rest(method, args, kwargs, dispatch_timestamp_callback=None):
    client = _rest_worker_client()
    if dispatch_timestamp_callback is not None:
        try: dispatch_timestamp_callback(time.time())
        except Exception: pass
    return getattr(client, method)(*args, **kwargs)


def run_fyers_rest_call(
    method: str, *args, timeout: float | None = None,
    rate_limit_wait_seconds: float = 1.5,
    dispatch_timestamp_callback=None, cancel_check=None, **kwargs,
):
    """Dispatch a read-only FYERS REST request through the shared REST budget.

    All SDK REST methods pass through one process-wide request scheduler before
    entering the bounded REST-only pool. The scheduler is deliberately separate
    from the FYERS WebSocket object, callbacks, locks and reconnect lifecycle.
    """
    if method not in _REST_METHODS:
        raise ValueError("Unsupported FYERS REST method.")
    # Import lazily to avoid the market_data <-> connection module import cycle.
    from services.market_data import (
        wait_for_fyers_rest_available, _wait_for_depth_rate_slot,
    )
    wait_budget = max(0.0, float(rate_limit_wait_seconds))
    wait_deadline = time.monotonic() + wait_budget
    wait_for_fyers_rest_available(max_wait_seconds=wait_budget, cancel_check=cancel_check)
    remaining_budget = max(0.0, wait_deadline - time.monotonic())
    _wait_for_depth_rate_slot(max_wait_seconds=remaining_budget, cancel_check=cancel_check)
    if cancel_check is not None:
        cancel_check()
    wait_seconds = max(0.0, min(1.0, float(timeout or _REST_CALL_TIMEOUT_SECONDS) / 10.0))
    inflight_deadline = time.monotonic() + wait_seconds
    while True:
        if cancel_check is not None:
            cancel_check()
        remaining = max(0.0, inflight_deadline - time.monotonic())
        if _REST_IN_FLIGHT.acquire(timeout=min(0.1, remaining)):
            break
        if remaining <= 0:
            raise TimeoutError("FYERS REST worker capacity is temporarily exhausted.")
    global _REST_EXECUTOR
    try:
        with _REST_EXECUTOR_LOCK:
            if cancel_check is not None:
                cancel_check()
            if _REST_EXECUTOR is None:
                _REST_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="TradingPartnerFyersREST")
            future = _REST_EXECUTOR.submit(_invoke_fyers_rest, method, args, kwargs, dispatch_timestamp_callback)
            _REST_FUTURES.add(future)
    except Exception:
        _REST_IN_FLIGHT.release()
        raise
    # Release capacity only when the underlying SDK call really exits. A caller
    # timeout cannot create an unbounded backlog of abandoned REST operations.
    def _rest_done(completed):
        _REST_IN_FLIGHT.release()
        with _REST_EXECUTOR_LOCK:
            _REST_FUTURES.discard(completed)
    future.add_done_callback(_rest_done)
    call_timeout = _REST_CALL_TIMEOUT_SECONDS if timeout is None else max(0.1, float(timeout))
    try:
        return future.result(timeout=call_timeout)
    except FutureTimeoutError as exc:
        raise TimeoutError(f"FYERS REST {method} request timed out.") from exc



def shutdown_fyers_rest_executor(*, timeout: float = 2.0) -> dict:
    """Stop accepting new REST work and drain in-flight SDK calls for a bounded interval."""
    global _REST_EXECUTOR
    with _REST_EXECUTOR_LOCK:
        executor = _REST_EXECUTOR
        _REST_EXECUTOR = None
        pending = tuple(_REST_FUTURES)
    if executor is not None:
        executor.shutdown(wait=False, cancel_futures=True)
    if pending:
        from concurrent.futures import wait
        _, not_done = wait(pending, timeout=max(0.0, float(timeout)))
    else:
        not_done = set()
    return {
        "shutdown_requested": True,
        "in_flight_at_shutdown": len(pending),
        "pending_after_timeout": len(not_done),
        "worker_threads_alive": sorted(
            thread.name for thread in getattr(executor, "_threads", set()) if thread.is_alive()
        ) if executor is not None else [],
    }


def get_fyers_socket_access_token() -> str | None:
    """Return the SDK-required app-id:token pair internally; never expose it via HTTP."""
    _expire_token_if_needed()
    with _lock:
        if not _access_token or not _fyers_client:
            return None
        app_id = os.getenv("FYERS_APP_ID", "").strip()
        return f"{app_id}:{_access_token}" if app_id else None
