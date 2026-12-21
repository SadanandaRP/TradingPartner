"""FYERS OAuth and read-only market-data connection.

Access tokens are intentionally held in process memory only. They are never
written to disk, returned to the browser, or included in logs.
"""
from __future__ import annotations

import os
from concurrent.futures import Future, TimeoutError as FutureTimeoutError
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

# REST is isolated from the FYERS WebSocket SDK thread. FYERS SDK calls can
# occasionally block inside synchronous network I/O beyond the caller timeout.
# Use at most two daemon workers so an uninterruptible SDK call cannot keep the
# whole application process alive after Uvicorn has completed shutdown.
_REST_IN_FLIGHT = threading.BoundedSemaphore(2)
_REST_THREAD_LOCAL = threading.local()
_REST_CALL_TIMEOUT_SECONDS = 25.0
_REST_STOPPING = threading.Event()
_REST_ACTIVE_LOCK = threading.Lock()
_REST_ACTIVE_THREADS = set()
_REST_THREAD_SEQUENCE = 0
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
def fyers_status(*, include_diagnostics: bool = True):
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
    from services.fyers_data_socket import candle_snapshot
    try:
        fyers_symbol = canonical_symbol(symbol)
        if fyers_symbol not in (*WATCHLIST.values(), "NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"):
            raise ValueError("symbol is not in the configured stream universe")
        candles = candle_snapshot(fyers_symbol, resolution, completed_only=True)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid NSE watchlist symbol.") from exc
    return {
        "source": "FYERS_DATA_SOCKET_LOCAL_AGGREGATION",
        "symbol": symbol.upper(),
        "fyers_symbol": fyers_symbol,
        "resolution_minutes": resolution,
        "count": min(limit, len(candles)),
        "candles": candles[-limit:],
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
            _last_error = "Authorization was not completed"
        raise HTTPException(status_code=400, detail="FYERS authorization did not return an auth_code.")
    with _lock:
        expected_state = _pending_state
        issued_at = _pending_at
        _pending_state = None  # one-time use, including failed attempts
    if not expected_state or not state or not secrets.compare_digest(state, expected_state):
        raise HTTPException(status_code=400, detail="OAuth state validation failed. Start login again.")
    if time.monotonic() - issued_at > 600:
        raise HTTPException(status_code=400, detail="FYERS login expired. Start login again.")
    if s and s.lower() != "ok":
        raise HTTPException(status_code=401, detail="FYERS authorization was rejected. Start login again.")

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
        token_response = session.generate_token()
        token = token_response.get("access_token") if isinstance(token_response, dict) else None
        if not token or (token_response.get("s") not in (None, "ok")):
            raise RuntimeError("FYERS token exchange was unsuccessful")
        client = fyersModel.FyersModel(client_id=app_id, token=token, is_async=False, log_path="")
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
        # Optional read-only streaming channel; OAuth must remain successful if it is unavailable.
        try:
            from services.fyers_data_socket import start_fyers_data_socket
            start_fyers_data_socket()
        except Exception:
            pass
        # The OAuth token is verified and installed. Begin historical REST work
        # only now; the preload worker itself enforces once-per-process startup.
        try:
            from services.scanner_history_preload import start_history_preload_worker
            start_history_preload_worker()
        except Exception:
            import logging
            logging.getLogger("tradingpartner.history_preload").exception(
                "Could not start authenticated FYERS history preload"
            )
        return RedirectResponse(url="/dashboard?fyers=connected", status_code=303)
    except Exception as exc:
        with _lock:
            _access_token = None
            _fyers_client = None
            _connected_at = None
            _token_expires_at = None
            _token_expiry_monotonic = None
            _last_error = type(exc).__name__
        raise HTTPException(
            status_code=502,
            detail="FYERS token exchange or profile verification failed. Check local credentials and FYERS app permissions.",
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


def _invoke_fyers_rest(method, args, kwargs):
    client = _rest_worker_client()
    return getattr(client, method)(*args, **kwargs)


def _run_rest_future(future, method, args, kwargs):
    """Run one SDK call on a daemon thread and release its bounded slot on exit."""
    if not future.set_running_or_notify_cancel():
        _REST_IN_FLIGHT.release()
        return
    try:
        result = _invoke_fyers_rest(method, args, kwargs)
    except BaseException as exc:
        future.set_exception(exc)
    else:
        future.set_result(result)
    finally:
        with _REST_ACTIVE_LOCK:
            _REST_ACTIVE_THREADS.discard(threading.current_thread())
        _REST_IN_FLIGHT.release()


def begin_fyers_rest_shutdown():
    """Reject new REST work before service workers begin their shutdown."""
    _REST_STOPPING.set()
    with _REST_ACTIVE_LOCK:
        active = sorted(thread.name for thread in _REST_ACTIVE_THREADS if thread.is_alive())
    return {"stopping": True, "active_workers": active}


def run_fyers_rest_call(
    method: str, *args, timeout: float | None = None,
    rate_limit_wait_seconds: float = 1.5, **kwargs,
):
    """Dispatch a read-only FYERS REST request through the shared REST budget.

    Calls remain separate from the WebSocket lifecycle. The SDK has synchronous
    network paths that may outlive a caller timeout; daemon workers ensure such
    a call cannot prevent process exit. Shutdown rejects new work and waits for
    normal service callers to unwind; any still-blocked SDK call dies with the
    process rather than holding the next application launch hostage.
    """
    global _REST_THREAD_SEQUENCE
    if method not in _REST_METHODS:
        raise ValueError("Unsupported FYERS REST method.")
    if _REST_STOPPING.is_set():
        raise RuntimeError("FYERS REST is stopping with the application.")

    # Import lazily to avoid the market_data <-> connection module import cycle.
    from services.market_data import (
        wait_for_fyers_rest_available, _wait_for_depth_rate_slot,
    )
    wait_budget = max(0.0, float(rate_limit_wait_seconds))
    wait_deadline = time.monotonic() + wait_budget
    wait_for_fyers_rest_available(max_wait_seconds=wait_budget, stop_event=_REST_STOPPING)
    remaining_budget = max(0.0, wait_deadline - time.monotonic())
    _wait_for_depth_rate_slot(max_wait_seconds=remaining_budget, stop_event=_REST_STOPPING)
    if _REST_STOPPING.is_set():
        raise RuntimeError("FYERS REST is stopping with the application.")

    wait_seconds = max(0.0, min(1.0, float(timeout or _REST_CALL_TIMEOUT_SECONDS) / 10.0))
    if not _REST_IN_FLIGHT.acquire(timeout=wait_seconds):
        raise TimeoutError("FYERS REST worker capacity is temporarily exhausted.")
    future = Future()
    with _REST_ACTIVE_LOCK:
        if _REST_STOPPING.is_set():
            _REST_IN_FLIGHT.release()
            raise RuntimeError("FYERS REST is stopping with the application.")
        sequence = _REST_THREAD_SEQUENCE
        _REST_THREAD_SEQUENCE += 1
        worker = threading.Thread(
            target=_run_rest_future,
            args=(future, method, args, kwargs),
            name=f"TradingPartnerFyersRESTDaemon_{sequence}",
            daemon=True,
        )
        _REST_ACTIVE_THREADS.add(worker)
    try:
        worker.start()
    except Exception:
        with _REST_ACTIVE_LOCK:
            _REST_ACTIVE_THREADS.discard(worker)
        _REST_IN_FLIGHT.release()
        raise

    call_timeout = _REST_CALL_TIMEOUT_SECONDS if timeout is None else max(0.1, float(timeout))
    try:
        result = future.result(timeout=call_timeout)
        if _REST_STOPPING.is_set():
            raise RuntimeError("FYERS REST result discarded because application shutdown has begun.")
        return result
    except FutureTimeoutError as exc:
        raise TimeoutError(f"FYERS REST {method} request timed out.") from exc


 
def get_fyers_socket_access_token() -> str | None:
    """Return the SDK-required app-id:token pair internally; never expose it via HTTP."""
    _expire_token_if_needed()
    with _lock:
        if not _access_token or not _fyers_client:
            return None
        app_id = os.getenv("FYERS_APP_ID", "").strip()
        return f"{app_id}:{_access_token}" if app_id else None
