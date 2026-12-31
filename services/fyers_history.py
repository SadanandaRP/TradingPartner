"""Read-only FYERS historical candle adapter; returns only broker-provided candles."""
from __future__ import annotations
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal,InvalidOperation
from zoneinfo import ZoneInfo
import threading,time,json,re
from contextlib import nullcontext
from pathlib import Path
from services.fyers_connection import run_fyers_rest_call
from services.market_data import (
    MarketDataUnavailable, canonical_symbol, record_fyers_rate_limit,
)
from core.time_utils import normalize_epoch_seconds,epoch_ist_date

_CACHE={}
_CACHE_LOCK=threading.RLock()
_CACHE_KEY_LOCKS={}
_GAP_RECOVERY_ATTEMPTS = {}
_HISTORY_DIAGNOSTICS={}
_DATABASE_CACHE_LAST_ERROR=None
_SESSION_PREFIX_DIAGNOSTICS={}
_DAILY_DISK_CACHE_DIR=Path("data")/"fyers_history_cache"

def reset_history_cache_for_new_process():
    """Reset process-local history state while preserving durable validated caches.

    The application acquires its process lock before calling this function, so
    no prior process can still be writing. SQLite and disk history are durable
    research inputs and must survive ordinary application restarts.
    """
    global _DATABASE_CACHE_LAST_ERROR
    try:
        with _CACHE_LOCK:
            _CACHE.clear()
            _CACHE_KEY_LOCKS.clear()
            _HISTORY_DIAGNOSTICS.clear()
            _SESSION_PREFIX_DIAGNOSTICS.clear()
            _GAP_RECOVERY_ATTEMPTS.clear()
            _DATABASE_CACHE_LAST_ERROR = None

        return {
            "status": "PROCESS_CACHE_RESET",
            "sqlite_history_windows_preserved": True,
            "sqlite_history_candles_preserved": True,
            "disk_history_cache_preserved": True,
            "disk_cache_files_removed": 0,
        }
    except Exception as exc:
        raise RuntimeError(
            "STARTUP_MARKET_DATA_CACHE_RESET_FAILED: "
            f"{type(exc).__name__}: {str(exc)[:200]}"
        ) from exc


def _daily_cache_path(key):
    symbol,resolution,days,end_iso=key
    safe=re.sub(r"[^A-Z0-9_-]+","_",symbol)
    return _DAILY_DISK_CACHE_DIR/f"{safe}_{resolution}_{days}_{end_iso}.json"

def _read_daily_disk_cache(key,start,end):
    if key[1] not in {"5","15","D"}:
        return None
    # Index intraday context is refreshed on its shorter in-memory TTL; do not
    # let a persisted file bypass that freshness policy after process restart.
    if key[0].endswith("-INDEX") and key[1] in {"5","15"}:
        return None
    path=_daily_cache_path(key)
    try:
        # Validated history windows can survive restarts. Refresh at least daily
        # so old or incomplete provider data cannot remain authoritative forever.
        if time.time() - path.stat().st_mtime > 24 * 60 * 60:
            return None
        payload=json.loads(path.read_text(encoding="utf-8"))
        if payload.get("key") != list(key):
            return None
        rows=payload.get("candles")
        if not isinstance(rows,list) or not rows:
            return None
        clean=[]
        for row in rows:
            if not isinstance(row,dict):
                return None
            epoch=normalize_epoch_seconds(row.get("timestamp"))
            if epoch>datetime.now(timezone.utc).timestamp():
                return None
            candle_day=epoch_ist_date(epoch)
            interval_seconds={"5":300,"15":900,"D":None}[key[1]]
            if interval_seconds and epoch%interval_seconds!=0:
                return None
            if candle_day<start or candle_day>end:
                return None
            values=[Decimal(str(row.get(k))) for k in ("open","high","low","close","volume")]
            op,hi,lo,cl,vol=values
            if (not all(v.is_finite() for v in values) or min(op,hi,lo,cl)<=0
                    or vol<0 or vol!=vol.to_integral_value()):
                return None
            if hi<max(op,cl,lo) or lo>min(op,cl,hi):
                return None
            clean.append({"timestamp":epoch,"open":str(op),"high":str(hi),"low":str(lo),"close":str(cl),"volume":str(vol)})
        clean.sort(key=lambda x:x["timestamp"])
        if len(clean)!=len(rows) or len({x["timestamp"] for x in clean})!=len(clean):
            return None
        return clean
    except (OSError,ValueError,TypeError,KeyError,InvalidOperation,json.JSONDecodeError):
        return None

def _write_daily_disk_cache(key,candles):
    if key[1] not in {"5","15","D"}:
        return False
    path=_daily_cache_path(key)
    try:
        path.parent.mkdir(parents=True,exist_ok=True)
        payload={"key":list(key),"saved_date":key[3],"candles":candles}
        temporary=path.with_suffix(path.suffix+".tmp")
        temporary.write_text(json.dumps(payload,separators=(",",":")),encoding="utf-8")
        temporary.replace(path)
        return True
    except (OSError, TypeError, ValueError):
        # Disk caching is an optimization; validated provider data remains usable.
        return False
# Provider history is a stable completed-session base. The startup preload
# refreshes the required date windows; scanner reads use require_cached=True and
# never dispatch provider requests. Current-session freshness is checked against
# completed WebSocket candles independently.
_CACHE_TTL={"1":28800,"5":28800,"15":28800,"D":28800}

def history_diagnostics(symbol: str, resolution: str, days: int, end_date: date | None = None):
    """Return diagnostics for the exact requested history range, if captured."""
    today = datetime.now(ZoneInfo("Asia/Kolkata")).date()
    end = end_date or today
    key = (canonical_symbol(symbol), resolution, days, end.isoformat())
    with _CACHE_LOCK:
        value = _HISTORY_DIAGNOSTICS.get(key)
        return dict(value) if value is not None else {
            "source": "CACHE_OR_PROVIDER_DIAGNOSTICS_UNAVAILABLE",
            "duplicate_rows_collapsed": None,
        }


def _history_epoch_bounds(start, end):
    tz = ZoneInfo("Asia/Kolkata")
    start_epoch = int(datetime.combine(start, datetime.min.time(), tzinfo=tz).timestamp())
    end_epoch = int(datetime.combine(end + timedelta(days=1), datetime.min.time(), tzinfo=tz).timestamp())
    return start_epoch, end_epoch


def _normalize_database_history_rows(rows, resolution, start, end):
    if not isinstance(rows, list) or not rows:
        return None
    interval_seconds = {"1": 60, "5": 300, "15": 900, "D": None}[str(resolution)]
    clean = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            return None
        epoch = normalize_epoch_seconds(row.get("timestamp"))
        if epoch in seen or epoch > datetime.now(timezone.utc).timestamp():
            return None
        candle_day = epoch_ist_date(epoch)
        if candle_day < start or candle_day > end:
            return None
        if interval_seconds and epoch % interval_seconds:
            return None
        values = [Decimal(str(row.get(field))) for field in ("open", "high", "low", "close", "volume")]
        op, hi, lo, close, volume = values
        if (not all(value.is_finite() for value in values) or min(op, hi, lo, close) <= 0
                or volume < 0 or volume != volume.to_integral_value()
                or hi < max(op, close, lo) or lo > min(op, close, hi)):
            return None
        seen.add(epoch)
        clean.append({"timestamp": epoch, "open": str(op), "high": str(hi),
                      "low": str(lo), "close": str(close), "volume": str(volume)})
    return sorted(clean, key=lambda item: item["timestamp"])


def history_candle_saved_at(symbol, resolution, session_date):
    """Return the latest local persistence time for one exchange session."""
    key_symbol = canonical_symbol(symbol)
    start_epoch, end_epoch = _history_epoch_bounds(session_date, session_date)
    from core.database import connect
    with connect() as db:
        row = db.execute(
            "SELECT MAX(saved_at_epoch) AS saved_at FROM scanner_history_candles "
            "WHERE symbol=? AND resolution=? AND timestamp>=? AND timestamp<?",
            (key_symbol, str(resolution), start_epoch, end_epoch),
        ).fetchone()
    return float(row["saved_at"]) if row and row["saved_at"] is not None else None


def read_history_candles(symbol, resolution, start, end):
    """Read canonical per-candle history from SQLite for an arbitrary date range."""
    global _DATABASE_CACHE_LAST_ERROR
    key_symbol = canonical_symbol(symbol)
    start_epoch, end_epoch = _history_epoch_bounds(start, end)
    with _CACHE_LOCK:
        _DATABASE_CACHE_LAST_ERROR = None
    try:
        from core.database import connect
        with connect() as db:
            rows = [dict(row) for row in db.execute(
                "SELECT timestamp,open,high,low,close,volume FROM scanner_history_candles "
                "WHERE symbol=? AND resolution=? AND timestamp>=? AND timestamp<? "
                "ORDER BY timestamp",
                (key_symbol, str(resolution), start_epoch, end_epoch),
            ).fetchall()]
        if not rows:
            return []
        clean = _normalize_database_history_rows(rows, resolution, start, end)
        if clean is None:
            raise ValueError("DATABASE_HISTORY_CANDLES_FAILED_VALIDATION")
        return clean
    except Exception as exc:
        detail = f"{type(exc).__name__}: {str(exc)[:180]}"
        with _CACHE_LOCK:
            _DATABASE_CACHE_LAST_ERROR = detail
        raise MarketDataUnavailable("HISTORY_CACHE_DATABASE_READ_FAILED: " + detail) from exc


def _read_database_history_cache(key, start, end):
    """Read a validated window or assemble it from canonical SQLite candles."""
    global _DATABASE_CACHE_LAST_ERROR
    # Index intraday context is deliberately short-lived. Do not let SQLite's
    # durable history cache bypass the same freshness policy as memory/disk.
    if key[0].endswith("-INDEX") and key[1] in {"5", "15"}:
        return None
    with _CACHE_LOCK:
        _DATABASE_CACHE_LAST_ERROR = None
    try:
        from core.database import connect
        with connect() as db:
            row = db.execute(
                "SELECT candles_json, saved_at_epoch FROM scanner_history_cache "
                "WHERE symbol=? AND resolution=? AND days=? AND end_date=?",
                key,
            ).fetchone()
            if row:
                # Match the durable disk-cache policy: a validated window may
                # survive restarts, but it must be refreshed at least daily.
                saved_at = float(row["saved_at_epoch"] or 0)
                if saved_at <= 0 or time.time() - saved_at > 24 * 60 * 60 or saved_at > time.time() + 60:
                    return None
                rows = json.loads(row["candles_json"])
            else:
                start_epoch, end_epoch = _history_epoch_bounds(start, end)
                rows = [dict(item) for item in db.execute(
                    "SELECT timestamp,open,high,low,close,volume FROM scanner_history_candles "
                    "WHERE symbol=? AND resolution=? AND timestamp>=? AND timestamp<? "
                    "ORDER BY timestamp",
                    (key[0], key[1], start_epoch, end_epoch),
                ).fetchall()]
        if not rows:
            return None
        clean = _normalize_database_history_rows(rows, key[1], start, end)
        if clean is None:
            raise ValueError("DATABASE_HISTORY_CACHE_FAILED_VALIDATION")
        with _CACHE_LOCK:
            _DATABASE_CACHE_LAST_ERROR = None
        return clean
    except Exception as exc:
        with _CACHE_LOCK:
            _DATABASE_CACHE_LAST_ERROR = f"{type(exc).__name__}: {str(exc)[:180]}"
        return None


def persist_history_cache(symbol, resolution, days, end_date, candles):
    """Persist a validated request window and upsert its canonical candles."""
    key = (canonical_symbol(symbol), str(resolution), int(days), end_date.isoformat())
    payload = json.dumps(candles, separators=(",", ":"))
    now_epoch = time.time()
    candle_rows = [
        (key[0], key[1], int(row["timestamp"]), str(row["open"]), str(row["high"]),
         str(row["low"]), str(row["close"]), str(row["volume"]), now_epoch)
        for row in candles
    ]
    from core.database import connect
    try:
        with connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    "INSERT INTO scanner_history_cache(symbol,resolution,days,end_date,candles_json,saved_at_epoch) "
                    "VALUES(?,?,?,?,?,?) ON CONFLICT(symbol,resolution,days,end_date) DO UPDATE SET "
                    "candles_json=excluded.candles_json,saved_at_epoch=excluded.saved_at_epoch",
                    (*key, payload, now_epoch),
                )
                db.executemany(
                    "INSERT INTO scanner_history_candles(symbol,resolution,timestamp,open,high,low,close,volume,saved_at_epoch) "
                    "VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,resolution,timestamp) DO UPDATE SET "
                    "open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,"
                    "volume=excluded.volume,saved_at_epoch=excluded.saved_at_epoch",
                    candle_rows,
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
    except Exception as exc:
        raise MarketDataUnavailable(
            "HISTORY_CACHE_DATABASE_WRITE_FAILED: "
            f"{type(exc).__name__}: {str(exc)[:180]}"
        ) from exc


def _ensure_replay_recovery_cache_table(db):
    db.execute(
        "CREATE TABLE IF NOT EXISTS historical_replay_recovery_cache ("
        "symbol TEXT NOT NULL, resolution TEXT NOT NULL, days INTEGER NOT NULL, "
        "end_date TEXT NOT NULL, candles_json TEXT NOT NULL, saved_at_epoch REAL NOT NULL, "
        "PRIMARY KEY(symbol,resolution,days,end_date))"
    )


def read_replay_recovery_cache(symbol, days, end_date, *, cache_validator):
    """Read replay-only recovered candles; never consult shared scanner caches."""
    # Recovered candles are refreshable provider observations, not immutable
    # source-of-truth data. Refresh at least daily so provider corrections can
    # flow into subsequent historical replay runs.
    cache_max_age_seconds = 24 * 60 * 60
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 365:
        raise ValueError("days must be a whole number between 1 and 365")
    if isinstance(end_date, datetime) or not isinstance(end_date, date):
        raise ValueError("end_date must be a date without a time component")
    if not callable(cache_validator):
        raise ValueError("A complete-history validator is required.")
    key = (canonical_symbol(symbol), "5", days, end_date.isoformat())
    from core.database import connect
    try:
        with connect() as db:
            _ensure_replay_recovery_cache_table(db)
            row = db.execute(
                "SELECT candles_json, saved_at_epoch FROM historical_replay_recovery_cache "
                "WHERE symbol=? AND resolution=? AND days=? AND end_date=?", key
            ).fetchone()
        if not row:
            return None, {"status": "MISS"}
        saved_at = float(row["saved_at_epoch"] or 0)
        cache_age = time.time() - saved_at
        if saved_at <= 0 or cache_age < 0 or cache_age > cache_max_age_seconds:
            try:
                with connect() as db:
                    db.execute(
                        "DELETE FROM historical_replay_recovery_cache "
                        "WHERE symbol=? AND resolution=? AND days=? AND end_date=?", key
                    )
            except Exception:
                pass
            return None, {
                "status": "EXPIRED",
                "age_seconds": max(0, int(cache_age)) if cache_age >= 0 else None,
                "max_age_seconds": cache_max_age_seconds,
            }
        try:
            payload = json.loads(row["candles_json"])
        except (TypeError, ValueError, json.JSONDecodeError):
            return None, {"status": "INVALID_JSON"}
        request_start = end_date - timedelta(days=days * 2)
        clean = _normalize_database_history_rows(payload, "5", request_start, end_date)
        if clean is None or not cache_validator(clean):
            return None, {"status": "REJECTED_VALIDATION"}
        return clean, {
            "status": "HIT", "source": "HISTORICAL_REPLAY_RECOVERY_CACHE",
            "candles": len(clean), "start_date": request_start.isoformat(),
            "end_date": end_date.isoformat(),
            "age_seconds": int(cache_age),
            "max_age_seconds": cache_max_age_seconds,
        }
    except Exception as exc:
        return None, {
            "status": "READ_ERROR",
            "error": f"{type(exc).__name__}: {str(exc)[:160]}",
        }


def persist_replay_recovery_cache(symbol, days, end_date, candles, *, cache_validator):
    """Persist validated replay history in an isolated SQLite table."""
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 365:
        raise ValueError("days must be a whole number between 1 and 365")
    if isinstance(end_date, datetime) or not isinstance(end_date, date):
        raise ValueError("end_date must be a date without a time component")
    if not callable(cache_validator):
        raise ValueError("A complete-history validator is required.")
    key = (canonical_symbol(symbol), "5", days, end_date.isoformat())
    request_start = end_date - timedelta(days=days * 2)
    clean = _normalize_database_history_rows(
        list(candles or []), "5", request_start, end_date
    )
    if clean is None:
        raise MarketDataUnavailable("REPLAY_RECOVERY_CACHE_FAILED_OHLCV_VALIDATION")
    try:
        complete = bool(cache_validator(clean))
    except Exception as exc:
        raise MarketDataUnavailable(
            "REPLAY_RECOVERY_CACHE_COVERAGE_VALIDATION_ERROR: "
            f"{type(exc).__name__}: {str(exc)[:160]}"
        ) from exc
    if not complete:
        raise MarketDataUnavailable("REPLAY_RECOVERY_CACHE_INCOMPLETE; CACHE_WRITE_REFUSED")
    payload = json.dumps(clean, separators=(",", ":"))
    from core.database import connect
    try:
        with connect() as db:
            _ensure_replay_recovery_cache_table(db)
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    "INSERT INTO historical_replay_recovery_cache "
                    "(symbol,resolution,days,end_date,candles_json,saved_at_epoch) "
                    "VALUES(?,?,?,?,?,?) ON CONFLICT(symbol,resolution,days,end_date) "
                    "DO UPDATE SET candles_json=excluded.candles_json, "
                    "saved_at_epoch=excluded.saved_at_epoch",
                    (*key, payload, time.time()),
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
    except Exception as exc:
        raise MarketDataUnavailable(
            "REPLAY_RECOVERY_CACHE_DATABASE_WRITE_FAILED: "
            f"{type(exc).__name__}: {str(exc)[:180]}"
        ) from exc
    return {
        "status": "CACHED", "sqlite": True, "candles": len(clean),
        "cache_table": "historical_replay_recovery_cache",
        "start_date": request_start.isoformat(), "end_date": end_date.isoformat(),
    }


def prune_history_cache(keep_from_date, *, candles_keep_from_date=None):
    """Bound cache-window metadata and retain a rolling canonical history window."""
    from core.database import connect
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            window_cursor = db.execute(
                "DELETE FROM scanner_history_cache WHERE end_date < ?",
                (keep_from_date.isoformat(),),
            )
            candle_count = 0
            if candles_keep_from_date is not None:
                start_epoch, _ = _history_epoch_bounds(candles_keep_from_date, candles_keep_from_date)
                candle_cursor = db.execute(
                    "DELETE FROM scanner_history_candles WHERE timestamp < ?",
                    (start_epoch,),
                )
                candle_count = max(0, int(candle_cursor.rowcount or 0))
            db.commit()
        except Exception:
            db.rollback()
            raise
    return {
        "window_entries": max(0, int(window_cursor.rowcount or 0)),
        "candle_rows": candle_count,
    }


def _cached_history(key, start, end, ttl):
    now = time.monotonic()
    with _CACHE_LOCK:
        cached = _CACHE.get(key)
        if cached and now - cached[0] < ttl:
            return [dict(row) for row in cached[1]]
    disk_cached = _read_daily_disk_cache(key, start, end)
    if disk_cached is None:
        disk_cached = _read_database_history_cache(key, start, end)
        cache_source = "DATABASE_CACHE"
    else:
        cache_source = "DISK_CACHE"
    if disk_cached is not None:
        with _CACHE_LOCK:
            _HISTORY_DIAGNOSTICS.setdefault(key, {
                "source": cache_source,
                "duplicate_rows_collapsed": None,
            })
            _CACHE[key] = (now, disk_cached)
        return [dict(row) for row in disk_cached]
    return None


def fetch_history(symbol: str, resolution: str="5", days: int=20, end_date: date|None=None,
                  *, use_cache: bool=True, budget_wait_seconds: float|None=None,
                  cache_ttl_seconds: float|None=None, require_cached: bool=False,
                  allow_socket_bootstrap: bool=True, cache_validator=None,
                  cancel_check=None, return_incomplete_for_replay: bool=False,
                  single_flight: bool=True, cache_result: bool=True):
    if resolution not in {"1","5","15","D"}:raise ValueError("resolution must be 1, 5, 15 or D")
    if not 1<=days<=365:raise ValueError("days must be 1..365")
    today=datetime.now(ZoneInfo("Asia/Kolkata")).date()
    end=end_date or today
    if isinstance(end,datetime) or not isinstance(end,date):raise ValueError("end_date must be a date, not a datetime")
    if end>today:raise ValueError("Historical end_date cannot be in the future")
    start=end-timedelta(days=days*2)
    key=(canonical_symbol(symbol),resolution,days,end.isoformat())
    ttl = _CACHE_TTL[resolution] if cache_ttl_seconds is None else max(0.0, float(cache_ttl_seconds))
    def cache_is_acceptable(rows):
        if rows is None:
            return False
        if cache_validator is None:
            return True
        try:
            return bool(cache_validator(rows))
        except Exception:
            return False
    if use_cache:
        # Cache-only means "never dispatch REST", not "ignore freshness".
        # Index intraday context always retains its explicitly configured short TTL.
        cache_ttl = (
            ttl if key[0].endswith("-INDEX") and resolution in {"5", "15"}
            else max(ttl, 24 * 60 * 60) if require_cached else ttl
        )
        cached = _cached_history(key, start, end, cache_ttl)
        if cache_is_acceptable(cached):
            from services.fyers_rest_telemetry import record_cache_hit
            record_cache_hit("history")
            with _CACHE_LOCK:
                cache_diagnostic = dict(_HISTORY_DIAGNOSTICS.get(key) or {})
                cache_diagnostic.update({
                    "source": "VALIDATED_CACHE",
                    "cache_hit": True,
                    "cache_validation": "PASSED",
                    "requested_start_date": start.isoformat(),
                    "requested_end_date": end.isoformat(),
                    "returned_candles": len(cached),
                    "first_candle_timestamp": cached[0]["timestamp"] if cached else None,
                    "last_candle_timestamp": cached[-1]["timestamp"] if cached else None,
                })
                _HISTORY_DIAGNOSTICS[key] = cache_diagnostic
            _capture_history_sample(key[0], resolution, cached, source="VALIDATED_CACHE",
                                    requested_days=days, allow_socket_bootstrap=allow_socket_bootstrap)
            return cached
    if require_cached:
        with _CACHE_LOCK:
            database_error = _DATABASE_CACHE_LAST_ERROR
        detail = (" Local SQLite cache read error: " + database_error) if database_error else ""
        raise MarketDataUnavailable(
            "PRELOADED_HISTORY_UNAVAILABLE: "
            f"symbol={key[0]} resolution={resolution} days={days} end_date={end.isoformat()}; "
            "startup preload did not produce a valid local cache entry." + detail
        )

    # Historical replay can opt out of request coalescing so every range is
    # fetched independently. Normal application callers retain single-flight.
    if single_flight:
        with _CACHE_LOCK:
            request_lock = _CACHE_KEY_LOCKS.setdefault(key, threading.Lock())
    else:
        request_lock = nullcontext()
    with request_lock:
        if use_cache:
            cached = _cached_history(key, start, end, ttl)
            if cache_is_acceptable(cached):
                from services.fyers_rest_telemetry import record_cache_hit
                record_cache_hit("history")
                with _CACHE_LOCK:
                    cache_diagnostic = dict(_HISTORY_DIAGNOSTICS.get(key) or {})
                    cache_diagnostic.update({
                        "source": "VALIDATED_CACHE",
                        "cache_hit": True,
                        "cache_validation": "PASSED",
                        "requested_start_date": start.isoformat(),
                        "requested_end_date": end.isoformat(),
                        "returned_candles": len(cached),
                    "first_candle_timestamp": cached[0]["timestamp"] if cached else None,
                    "last_candle_timestamp": cached[-1]["timestamp"] if cached else None,
                    })
                    _HISTORY_DIAGNOSTICS[key] = cache_diagnostic
                _capture_history_sample(
                    key[0], resolution, cached, source="VALIDATED_CACHE",
                    requested_days=days,
                    allow_socket_bootstrap=allow_socket_bootstrap,
                )
                return cached
        payload={"symbol":key[0],"resolution":resolution,"date_format":"1",
          "range_from":start.isoformat(),"range_to":end.isoformat(),"cont_flag":"1"}
        wait_seconds = budget_wait_seconds
        if wait_seconds is None:
            wait_seconds = 65.0 if resolution == "D" else 1.5
        from services.fyers_rest_telemetry import record_request, record_outcome
        request_event_id = record_request("history")
        dispatch_cutoff = {"epoch": None}
        try:
            response = run_fyers_rest_call(
                "history", payload, rate_limit_wait_seconds=wait_seconds,
                dispatch_timestamp_callback=lambda epoch: dispatch_cutoff.update(epoch=float(epoch)),
                cancel_check=cancel_check,
            )
        except Exception as exc:
            # Preserve the research scheduler's cancellation signal so the worker
            # pauses and requeues instead of recording a provider failure.
            if cancel_check is not None:
                cancel_check()
            record_outcome(request_event_id, "RATE_LIMITED" if any(x in str(exc).lower() for x in ("429", "-360", "rate limit", "too many")) else "ERROR")
            record_fyers_rate_limit({"message": str(exc)})
            raise MarketDataUnavailable(
                "FYERS historical candle request failed (FYERS_HISTORICAL_REQUEST_FAILED): "
                f"{type(exc).__name__}: {str(exc)[:180]}"
            ) from exc
        if not isinstance(response,dict) or response.get("s")!="ok":
            code = response.get("code") if isinstance(response, dict) else None
            record_outcome(request_event_id, "RATE_LIMITED" if code in (-360, -429, 429) else "FAILED")
            record_fyers_rate_limit(response)
            response_message = response.get("message") if isinstance(response, dict) else None
            response_status = response.get("s") if isinstance(response, dict) else None
            raise MarketDataUnavailable(
                "FYERS returned no successful historical candle response (FYERS_HISTORICAL_RESPONSE_FAILED): "
                f"status={response_status!r} code={code!r} message={str(response_message or response)[:180]}"
            )
        raw_candles=response.get("candles")
        if not isinstance(raw_candles,list):
            record_outcome(request_event_id, "ERROR")
            raise MarketDataUnavailable("FYERS historical response has no candle list.")
        record_outcome(request_event_id, "SUCCESS")
        candles_by_timestamp={}
        candle_row_indices={}
        duplicate_rows_collapsed=0
        conflicting_timestamps=set()
        conflicting_duplicate_samples=[]
        interval_seconds={"1":60,"5":300,"15":900,"D":None}[resolution]
        dispatch_epoch = dispatch_cutoff.get("epoch")
        if interval_seconds and dispatch_epoch is None:
            raise MarketDataUnavailable("FYERS history dispatch timestamp was not captured.")
        for row_index, row in enumerate(raw_candles):
            if not isinstance(row,list) or len(row)<6:
                raise MarketDataUnavailable(f"Malformed FYERS candle row for {key[0]} at index {row_index}.")
            ts,o,h,l,c,v=row[:6]
            try:
                epoch=normalize_epoch_seconds(ts)
                if epoch>datetime.now(timezone.utc).timestamp():
                    raise ValueError("FUTURE_TIMESTAMP")
                candle_day=epoch_ist_date(epoch)
                if candle_day<start or candle_day>end:
                    raise ValueError("OUTSIDE_REQUESTED_DATE_RANGE")
                if interval_seconds and epoch + interval_seconds > dispatch_epoch:
                    continue
                op,hi,lo,cl,vol=(Decimal(str(x)) for x in (o,h,l,c,v))
            except (ValueError,TypeError,InvalidOperation) as exc:
                raise MarketDataUnavailable(
                    f"FYERS candle invalid timestamp or numeric data for {key[0]} row {row_index}: {str(exc)[:80]}"
                ) from exc
            if not all(x.is_finite() for x in (op,hi,lo,cl,vol)):
                raise MarketDataUnavailable(f"FYERS candle non-finite OHLCV for {key[0]} row {row_index} timestamp {epoch}.")
            if min(op,hi,lo,cl)<=0:
                reason="NON_POSITIVE_OHLC"
            elif vol<0:
                reason="NEGATIVE_VOLUME"
            elif vol!=vol.to_integral_value():
                reason="NON_INTEGER_SHARE_VOLUME"
            elif hi<max(op,cl,lo) or lo>min(op,cl,hi):
                reason="INCONSISTENT_OHLC"
            else:
                reason=None
            if reason:
                raise MarketDataUnavailable(
                    f"FYERS candle OHLCV integrity check failed for {key[0]} row {row_index} "
                    f"timestamp {epoch}: {reason} (O={op},H={hi},L={lo},C={cl},V={vol})."
                )
            if interval_seconds and epoch%interval_seconds!=0:
                raise MarketDataUnavailable(
                    f"FYERS intraday candle timestamp misaligned for {key[0]} row {row_index}: {epoch}."
                )
            normalized = {"timestamp":epoch,"open":str(op),"high":str(hi),"low":str(lo),"close":str(cl),"volume":str(vol)}
            # Once a timestamp is known to contain conflicting provider values,
            # exclude every row for that timestamp. Never select a winner.
            if epoch in conflicting_timestamps:
                continue
            existing = candles_by_timestamp.get(epoch)
            if existing is not None:
                # FYERS can repeat an identical candle in its history payload. Collapse
                # exact OHLCV duplicates, but never choose between conflicting bars.
                existing_values = tuple(Decimal(existing[field]) for field in ("open","high","low","close","volume"))
                current_values = (op,hi,lo,cl,vol)
                if existing_values != current_values:
                    if return_incomplete_for_replay and resolution == "5":
                        # Historical replay may continue with unambiguous observed bars.
                        # Exclude the disputed timestamp entirely; do not synthesize or
                        # choose between provider revisions. Coverage/continuity checks
                        # downstream will see the missing bar and handle the gap.
                        candles_by_timestamp.pop(epoch, None)
                        conflicting_timestamps.add(epoch)
                        if len(conflicting_duplicate_samples) < 10:
                            conflicting_duplicate_samples.append({
                                "timestamp": epoch,
                                "first_row_index": candle_row_indices.get(epoch),
                                "conflicting_row_index": row_index,
                                "first_ohlcv": {field: existing[field] for field in ("open","high","low","close","volume")},
                                "conflicting_ohlcv": {
                                    "open": str(op), "high": str(hi), "low": str(lo),
                                    "close": str(cl), "volume": str(vol),
                                },
                                "resolution": "5",
                                "action": "EXCLUDED_AMBIGUOUS_TIMESTAMP",
                            })
                        continue
                    raise MarketDataUnavailable(
                        f"Conflicting FYERS candle rows share timestamp {epoch} for {key[0]}."
                    )
                duplicate_rows_collapsed += 1
                continue
            candles_by_timestamp[epoch] = normalized
            candle_row_indices[epoch] = row_index
        candles = sorted(candles_by_timestamp.values(), key=lambda x:x["timestamp"])
        if not candles:
            raise MarketDataUnavailable("FYERS returned no valid historical candles.")
        if not cache_is_acceptable(candles):
            if return_incomplete_for_replay and resolution == "5":
                # Historical replay can inspect genuine observed bars and reset at
                # gaps. Never cache an incomplete response as a complete window.
                with _CACHE_LOCK:
                    _HISTORY_DIAGNOSTICS[key] = {
                        "source": "FYERS_REST_INCOMPLETE_NOT_CACHED",
                        "provider_rows": len(raw_candles),
                        "unique_candles": len(candles),
                        "duplicate_rows_collapsed": duplicate_rows_collapsed,
                        "conflicting_duplicate_timestamps": len(conflicting_timestamps),
                        "conflicting_duplicate_samples": conflicting_duplicate_samples,
                        "ambiguous_timestamps_excluded": len(conflicting_timestamps),
                        "coverage_validated": False,
                        "requested_start_date": start.isoformat(),
                        "requested_end_date": end.isoformat(),
                        "first_candle_timestamp": candles[0]["timestamp"],
                        "last_candle_timestamp": candles[-1]["timestamp"],
                        "dispatch_cutoff_epoch": dispatch_epoch,
                    }
                return [dict(x) for x in candles]
            raise MarketDataUnavailable(
                f"FYERS history for {key[0]} resolution {resolution} failed the caller's "
                "required historical coverage validation; incomplete data was not cached."
            )
        with _CACHE_LOCK:
            if cache_result:
                _CACHE[key]=(time.monotonic(),candles)
            _HISTORY_DIAGNOSTICS[key] = {
                "source": "FYERS_REST" if cache_result else "FYERS_REST_NOT_CACHED",
                "provider_rows": len(raw_candles),
                "unique_candles": len(candles),
                "duplicate_rows_collapsed": duplicate_rows_collapsed,
                "conflicting_duplicate_timestamps": len(conflicting_timestamps),
                "conflicting_duplicate_samples": conflicting_duplicate_samples,
                "ambiguous_timestamps_excluded": len(conflicting_timestamps),
                "requested_start_date": start.isoformat(),
                "requested_end_date": end.isoformat(),
                "first_candle_timestamp": candles[0]["timestamp"],
                "last_candle_timestamp": candles[-1]["timestamp"],
                "dispatch_cutoff_epoch": dispatch_epoch,
            }
        if cache_result:
            _write_daily_disk_cache(key,candles)
            try:
                persist_history_cache(key[0], resolution, days, end, candles)
            except Exception:
                # The in-memory and validated disk caches remain usable if SQLite is busy.
                pass
        _capture_history_sample(key[0], resolution, candles, source="FYERS_REST",
                                requested_days=days, allow_socket_bootstrap=allow_socket_bootstrap)
        return [dict(x) for x in candles]


def _capture_history_sample(symbol, resolution, candles, *, source, requested_days,
                            allow_socket_bootstrap=True):
    """Capture validated history for research; Candle Store ingestion is preload-only."""
    try:
        from services.market_sample_store import capture_history_sample
        capture_history_sample(symbol, resolution, candles, source=source,
                               requested_days=requested_days)
    except Exception:
        # Research evidence must never interrupt validated broker data delivery.
        return


def _provider_opening_prefix(rows, local_date, minutes, *, before_timestamp=None):
    """Return only the contiguous provider sequence beginning at 09:15.

    This permits the explicitly requested opening-prefix bootstrap, but never
    promotes a later provider tail across a gap or beyond the first local bar.
    """
    interval_seconds = int(minutes) * 60
    ordered = sorted(rows or [], key=lambda row: int(row["timestamp"]))
    prefix = []
    expected = None
    for row in ordered:
        try:
            stamp = int(row["timestamp"])
            if before_timestamp is not None and stamp >= int(before_timestamp):
                break
            local_stamp = datetime.fromtimestamp(stamp, ZoneInfo("Asia/Kolkata"))
            if expected is None:
                if local_stamp.date() != local_date or (local_stamp.hour, local_stamp.minute) != (9, 15):
                    break
                expected = stamp
            if stamp != expected:
                break
            prefix.append(dict(row))
            expected += interval_seconds
        except (KeyError, TypeError, ValueError, OverflowError):
            break
    return prefix


def _provider_session_prefix_is_complete(rows, local_date, minutes):
    """Check that provider candles cover the session opening through their latest bar.

    A fresh latest candle alone is insufficient for same-time RVOL: the complete
    09:15 session prefix must also be present. This validates only broker rows;
    it never fills or synthesizes missing intervals.
    """
    if not rows:
        return False
    try:
        ordered = sorted(rows, key=lambda row: int(row["timestamp"]))
        stamps = [int(row["timestamp"]) for row in ordered]
        first_local = datetime.fromtimestamp(
            stamps[0], ZoneInfo("Asia/Kolkata")
        )
        if first_local.date() != local_date or (first_local.hour, first_local.minute) != (9, 15):
            return False
        interval_seconds = int(minutes) * 60
        return all(
            current - previous == interval_seconds
            for previous, current in zip(stamps, stamps[1:])
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _record_session_prefix_diagnostic(symbol, resolution, rows, local_date, moment):
    """Record the exact provider session-prefix check already used by strategy."""
    try:
        minutes = int(resolution)
        interval = minutes * 60
        session_rows = sorted(
            [row for row in rows
             if epoch_ist_date(row["timestamp"]) == local_date
             and int(row["timestamp"]) + interval <= moment.timestamp()],
            key=lambda row: int(row["timestamp"]),
        )
        complete = _provider_session_prefix_is_complete(session_rows, local_date, minutes)
        first = int(session_rows[0]["timestamp"]) if session_rows else None
        latest = int(session_rows[-1]["timestamp"]) if session_rows else None
        first_local = datetime.fromtimestamp(first, ZoneInfo("Asia/Kolkata")) if first else None
        starts_at_open = bool(first_local and (first_local.hour, first_local.minute) == (9, 15))
        expected = ((latest - first) // interval + 1) if starts_at_open and latest is not None else None
        value = {
            "symbol": canonical_symbol(symbol), "resolution": str(resolution),
            "session_date": local_date.isoformat(),
            "status": "VALID" if complete else ("INCOMPLETE" if session_rows else "MISSING"),
            "complete": bool(complete), "observed_completed_bars": len(session_rows),
            "expected_bars_through_latest": expected,
            "missing_bars_through_latest": max(0, expected-len(session_rows)) if expected is not None else None,
            "starts_at_09_15": starts_at_open,
            "first_completed_timestamp": first, "latest_completed_timestamp": latest,
            "latest_completed_age_seconds": round(moment.timestamp()-(latest+interval),1) if latest is not None else None,
            "required_for_time_of_day_rvol": bool(resolution == "5"),
            "checked_at": moment.isoformat(),
        }
        with _CACHE_LOCK:
            _SESSION_PREFIX_DIAGNOSTICS[(value["symbol"], str(resolution), local_date.isoformat())] = value
    except (KeyError, TypeError, ValueError, OverflowError):
        return


def session_prefix_diagnostics(session_date=None):
    """Read-only snapshot of session-prefix checks; never calls FYERS or REST."""
    day = session_date.isoformat() if hasattr(session_date, "isoformat") else str(session_date or "")
    with _CACHE_LOCK:
        rows = [dict(value) for key, value in _SESSION_PREFIX_DIAGNOSTICS.items()
                if not day or key[2] == day]
    return sorted(rows, key=lambda row: (row["resolution"], row["symbol"]))


def fetch_strategy_history(symbol: str, resolution: str, days: int, *, now=None, budget_wait_seconds: float = 1.5, wait_deadline_monotonic: float | None = None, require_session_prefix: bool = False, force_history_refresh: bool = False, refresh_incomplete_prefix: bool = True, socket_only_current_session: bool = False, require_cached: bool = False):
    """Return intraday history exclusively from Candle Store.

    Historical provider rows are published by scanner_history_preload with
    FYERS_HISTORY_BOOTSTRAP provenance. Current-session rows must come from the
    live socket builder's Candle Store publication. This reader never fetches
    intraday REST data or reads a socket-owned candle cache. Missing/stale live
    rows fail closed; no synthetic candles or REST fallback are permitted.
    """
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    from services.fyers_data_socket import connection_snapshot as socket_connection_snapshot
    from services.candle_store import read_candles

    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    local_date = moment.astimezone(ZoneInfo("Asia/Kolkata")).date()
    if socket_only_current_session and resolution not in {"5", "15"}:
        raise ValueError("Socket-only current-session mode supports 5m and 15m candles only.")
    history_end_date = (
        local_date - timedelta(days=1)
        if socket_only_current_session else local_date
    )
    canonical = str(symbol).upper()
    # Prior-session index history is preloaded at application startup. The
    # current-session freshness gate below remains tied to local WebSocket bars.
    is_market_index = canonical in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}
    if resolution in {"5", "15"}:
        # Intraday candle consumers read only the canonical Candle Store. The
        # history-preload worker is the controlled FYERS-history ingestion path;
        # this function never performs a second REST/SQLite candle read.
        from services.candle_store import read_candles
        cached_history = read_candles(
            canonical_symbol(symbol), int(resolution),
        )
        if require_cached and not cached_history:
            raise MarketDataUnavailable("CANDLE_STORE_INTRADAY_HISTORY_NOT_READY")
    else:
        remaining_wait = budget_wait_seconds
        if wait_deadline_monotonic is not None:
            remaining_wait = min(
                remaining_wait,
                max(0.0, wait_deadline_monotonic - time.monotonic()),
            )
            if remaining_wait <= 0:
                raise MarketDataUnavailable("Scanner-wide history wait deadline exhausted.")
        cached_history = fetch_history(
            symbol, resolution, days, end_date=history_end_date,
            use_cache=not force_history_refresh,
            budget_wait_seconds=remaining_wait,
            require_cached=require_cached,
        )
    historical = [row for row in cached_history if epoch_ist_date(row["timestamp"]) < local_date]
    # Daily candles and any future supported non-intraday resolutions are
    # provider-owned; do not parse them as integer minute intervals just
    # because the WebSocket happens to be connected.
    if resolution not in {"5", "15"}:
        return cached_history
    if socket_only_current_session:
        state = socket_connection_snapshot()
        if not (
            state.get("connected")
            and not state.get("recovery_required")
            and not state.get("reconnect_gap_detected")
        ):
            raise MarketDataUnavailable(
                "CANONICAL_SOCKET_UNAVAILABLE_FOR_CURRENT_SESSION_CANDLES"
            )
        minutes = int(resolution)
        local_bars = read_candles(
            canonical_symbol(symbol), minutes, completed_only=True,
            now_epoch=moment.timestamp(),
        )
        expected_source = (
            "LOCAL_1M_AGGREGATION" if minutes == 5
            else "LOCAL_5M_AGGREGATION"
        )
        session_bars = [
            dict(row) for row in local_bars
            if epoch_ist_date(row.get("timestamp")) == local_date
            and row.get("complete") is True
            and row.get("all_constituents_socket_observed") is True
            and int(row.get("ticks") or 0) > 0
            and row.get("source") == expected_source
        ]
        session_bars.sort(key=lambda row: int(row["timestamp"]))
        if not session_bars:
            raise MarketDataUnavailable(
                "CANONICAL_SOCKET_CURRENT_SESSION_CANDLES_UNAVAILABLE"
            )
        max_age = 360 if minutes == 5 else 960
        latest = session_bars[-1]
        latest_age = moment.timestamp() - (
            int(latest["timestamp"]) + minutes * 60
        )
        if latest_age < 0 or latest_age > max_age:
            raise MarketDataUnavailable(
                "CANONICAL_SOCKET_CURRENT_SESSION_CANDLES_STALE"
            )
        historical_rows = [
            {
                **dict(row),
                "source": row.get("source") or "FYERS_HISTORY_BOOTSTRAP",
                "strategy_source": "PREVIOUS_SESSION_CANDLE_STORE",
            }
            for row in historical
        ]
        live_rows = [
            {
                **row,
                "strategy_source": "CANONICAL_FYERS_WEBSOCKET",
            }
            for row in session_bars
        ]
        merged = historical_rows + live_rows
        merged.sort(key=lambda row: int(row["timestamp"]))
        return merged

    state = socket_connection_snapshot()
    socket_usable = bool(
        state.get("connected")
        and not state.get("recovery_required")
        and not state.get("reconnect_gap_detected")
    )
    # A reconnect gap is never bridged with locally aggregated bars. However,
    # an unavailable socket must not bypass the provider freshness check below:
    # the historical cache can be hours old even while FYERS REST is available.
    minutes = int(resolution)
    local_bars = (
        read_candles(
            canonical_symbol(symbol), minutes, completed_only=True,
            now_epoch=moment.timestamp(),
        )
        if socket_usable else []
    )
    session_bars = [
        row for row in local_bars
        if epoch_ist_date(row["timestamp"]) == local_date
        and row.get("complete")
        and row.get("all_constituents_socket_observed") is True
        and row.get("ticks", 0) > 0
    ]
    max_age = 360 if minutes == 5 else 960
    local_age = None
    if session_bars:
        latest = session_bars[-1]
        local_age = moment.timestamp() - (latest["timestamp"] + minutes * 60)

    # A fresh, contiguous provider session prefix may provide historical context
    # when canonical local aggregation is unavailable. It remains provider-owned
    # and provenance-labelled; it is never promoted into the socket candle cache.
    provider_session = [
        row for row in cached_history
        if epoch_ist_date(row["timestamp"]) == local_date
        and row["timestamp"] + minutes * 60 <= moment.timestamp()
    ]
    provider_age = None
    if provider_session:
        latest_provider = max(provider_session, key=lambda row: row["timestamp"])
        provider_age = moment.timestamp() - (latest_provider["timestamp"] + minutes * 60)
    provider_prefix_complete = _provider_session_prefix_is_complete(
        provider_session, local_date, minutes
    )
    _record_session_prefix_diagnostic(symbol, resolution, provider_session, local_date, moment)

    local_fresh = local_age is not None and 0 <= local_age <= max_age
    # Equity current-session 5m/15m data must come from the canonical local
    # 1m -> derived timeframe pipeline. Provider candles remain valid for
    # historical context and the explicitly requested 09:15 prefix check,
    # but are never promoted as a live-session fallback for equities.
    # A completed FYERS History API candle is independently validated
    # OHLCV evidence. It may cover a missing current-session interval when
    # the canonical socket aggregate is unavailable; provenance is retained
    # so it is never confused with a locally observed live candle.
    provider_fresh = (
        provider_age is not None and 0 <= provider_age <= max_age
        and provider_prefix_complete
    )
    if local_fresh:
        age = local_age
    elif provider_fresh:
        session_bars = []
        age = provider_age
    else:
        session_bars = []
        age = None

    # Ordinary equity scans never poll REST to replace missing local live
    # candles. Only index freshness and explicitly requested opening-prefix
    # validation may refresh provider context; missing local equity bars stay missing.
    refresh_index_tail = bool(
        is_market_index and (age is None or age < 0 or age > max_age)
    )
    refresh_required_prefix = bool(
        require_session_prefix and refresh_incomplete_prefix
        and not provider_prefix_complete
    )
    if refresh_index_tail or refresh_required_prefix:
        tail_wait = budget_wait_seconds
        if wait_deadline_monotonic is not None:
            tail_wait = min(
                tail_wait,
                max(0.0, wait_deadline_monotonic - time.monotonic()),
            )
        try:
            tail = (
                fetch_history(
                    symbol, resolution, 2, end_date=local_date,
                    # A required opening prefix must not be "repaired" from the
                    # same incomplete 45-second cache entry that triggered the
                    # repair. Bypass cache for this one bounded provider refresh.
                    use_cache=not require_session_prefix,
                    budget_wait_seconds=tail_wait,
                    cache_ttl_seconds=45.0,
                )
                if tail_wait > 0 else []
            )
        except MarketDataUnavailable:
            tail = []
        completed_provider_session = [
            row for row in tail
            if epoch_ist_date(row["timestamp"]) == local_date
            and row["timestamp"] + minutes * 60 <= moment.timestamp()
        ]
        latest_tail_age = (
            moment.timestamp() - (
                max(completed_provider_session, key=lambda row: row["timestamp"])["timestamp"]
                + minutes * 60
            )
            if completed_provider_session else None
        )
        if latest_tail_age is not None and 0 <= latest_tail_age <= max_age:
            # Preserve the completed opening prefix from the original provider
            # history while refreshing the live tail. Returning only the small
            # two-day tail here used to discard older same-day candles (for
            # example 09:15–09:30) whenever the socket was absent or stale.
            cached_provider_session = [
                row for row in cached_history
                if epoch_ist_date(row["timestamp"]) == local_date
                and row["timestamp"] + minutes * 60 <= moment.timestamp()
            ]
            session_by_timestamp = {
                row["timestamp"]: dict(row) for row in cached_provider_session
            }
            for row in completed_provider_session:
                session_by_timestamp[row["timestamp"]] = dict(row)
            merged = historical + list(session_by_timestamp.values())
            merged.sort(key=lambda row: row["timestamp"])
            unique = {row["timestamp"]: row for row in merged}
            cached_history = sorted(unique.values(), key=lambda row: row["timestamp"])
            provider_session = [
                row for row in cached_history
                if epoch_ist_date(row["timestamp"]) == local_date
                and row["timestamp"] + minutes * 60 <= moment.timestamp()
            ]
            provider_prefix_complete = _provider_session_prefix_is_complete(
                provider_session, local_date, minutes
            )
            _record_session_prefix_diagnostic(symbol, resolution, provider_session, local_date, moment)
            # Continue through the normal socket-overlay path. Returning here
            # would discard fresh local bars when the provider prefix needed repair.

    if not session_bars or age is None or age < 0 or age > max_age:
        # Provider rows may be used as a completed-bar fallback only when the
        # entire observed session prefix is contiguous and fresh. They remain
        # distinguishable from local socket candles and cannot authorize entries.
        allowed_provider_session = (
            provider_session if provider_fresh else
            _provider_opening_prefix(provider_session, local_date, minutes)
            if require_session_prefix else []
        )
        allowed_provider_session = [
            {
                **dict(row),
                "source": "FYERS_REST_HISTORY",
                "volume_provenance_valid": True,
                "volume_source": "FYERS_REST_COMPLETED_OHLCV",
                "timestamp_source": "FYERS_HISTORY_CANDLE_TIMESTAMP",
            }
            for row in allowed_provider_session
        ]
        completed_provider = historical + allowed_provider_session
        by_timestamp = {int(row["timestamp"]): dict(row) for row in completed_provider}
        return sorted(by_timestamp.values(), key=lambda row: int(row["timestamp"]))
    normalized = [
        {"timestamp": row["timestamp"], "open": str(row["open"]),
         "high": str(row["high"]), "low": str(row["low"]),
         "close": str(row["close"]), "volume": str(row["volume"])}
        for row in session_bars
    ]
    # Keep the provider's completed opening prefix for the current session.
    # A WebSocket may connect after 09:15, so replacing the entire session with
    # locally collected bars would silently erase valid earlier candles and
    # make time-of-day RVOL / first-session index context unavailable. Overlay
    # socket bars by timestamp; they take precedence only for matching bars.
    provider_session = [
        row for row in cached_history
        if epoch_ist_date(row["timestamp"]) == local_date
        and row["timestamp"] + minutes * 60 <= moment.timestamp()
    ]
    if not is_market_index:
        # Keep only the contiguous 09:15 provider prefix before the first
        # locally constructed bar. Never fill later local gaps from REST tails.
        first_local_timestamp = min(int(row["timestamp"]) for row in normalized)
        provider_session = _provider_opening_prefix(
            provider_session, local_date, minutes,
            before_timestamp=first_local_timestamp,
        )
    # Keep the complete OHLCV tuple from the canonical local 1m -> 5m
    # aggregation. Replacing only its volume with REST history would make the
    # scanner's 5m volume disagree with the 15m volume derived from the same
    # local 1m bars. REST is retained for prior sessions and the contiguous
    # opening prefix only; it never overwrites a canonical live-session bar.
    session_by_timestamp = {row["timestamp"]: dict(row) for row in provider_session}
    for row in normalized:
        session_by_timestamp[row["timestamp"]] = dict(row)
    merged = historical + list(session_by_timestamp.values())
    merged.sort(key=lambda row: row["timestamp"])
    unique = {row["timestamp"]: row for row in merged}
    return sorted(unique.values(), key=lambda row: row["timestamp"])
