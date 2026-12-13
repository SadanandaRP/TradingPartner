"""Read-only FYERS historical candle adapter; returns only broker-provided candles."""
from __future__ import annotations
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal,InvalidOperation
from zoneinfo import ZoneInfo
import threading,time,json,re
from pathlib import Path
from services.fyers_connection import get_fyers_client
from services.market_data import (MarketDataUnavailable, canonical_symbol,
    assert_fyers_rest_available, record_fyers_rate_limit, _wait_for_depth_rate_slot)
from core.time_utils import normalize_epoch_seconds,epoch_ist_date
from core.config import settings

_CACHE={}
_CACHE_LOCK=threading.RLock()
_CACHE_KEY_LOCKS={}
_HISTORY_DIAGNOSTICS={}
_SESSION_PREFIX_DIAGNOSTICS={}
# One bounded 1m recovery attempt per symbol/session, and only after an
# existing provider 5m candle proves that the local aggregate is incomplete.
_GAP_RECOVERY_ATTEMPTS={}
_DAILY_DISK_CACHE_DIR=Path("data")/"fyers_history_cache"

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
            if not all(v.is_finite() for v in values) or min(op,hi,lo,cl)<=0 or vol<0:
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
        return
    path=_daily_cache_path(key)
    try:
        path.parent.mkdir(parents=True,exist_ok=True)
        payload={"key":list(key),"saved_date":key[3],"candles":candles}
        temporary=path.with_suffix(path.suffix+".tmp")
        temporary.write_text(json.dumps(payload,separators=(",",":")),encoding="utf-8")
        temporary.replace(path)
    except OSError:
        # Disk caching is an optimization; validated live provider data remains usable.
        return
# Intraday candles must refresh inside the scanner freshness windows.
# The old 8-hour TTL froze the first 5m/15m response for the rest of the
# session, so the strategy later rejected it as stale even while FYERS was live.
# These TTLs also bound REST usage: the automatic scanner runs every 5 minutes.
# Provider history is the stable completed-session base. Live completed socket
# candles are overlaid separately and their freshness is checked independently.
# Reuse the base for the session instead of re-downloading it every scan.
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


def _cached_history(key, start, end, ttl):
    now = time.monotonic()
    with _CACHE_LOCK:
        cached = _CACHE.get(key)
        if cached and now - cached[0] < ttl:
            return [dict(row) for row in cached[1]]
    disk_cached = _read_daily_disk_cache(key, start, end)
    if disk_cached is not None:
        with _CACHE_LOCK:
            _HISTORY_DIAGNOSTICS.setdefault(key, {
                "source": "DISK_CACHE",
                "duplicate_rows_collapsed": None,
            })
        with _CACHE_LOCK:
            _CACHE[key] = (now, disk_cached)
        return [dict(row) for row in disk_cached]
    return None


def fetch_history(symbol: str, resolution: str="5", days: int=20, end_date: date|None=None,
                  *, use_cache: bool=True, budget_wait_seconds: float|None=None,
                  cache_ttl_seconds: float|None=None):
    if resolution not in {"1","5","15","D"}:raise ValueError("resolution must be 1, 5, 15 or D")
    if not 1<=days<=365:raise ValueError("days must be 1..365")
    today=datetime.now(ZoneInfo("Asia/Kolkata")).date()
    end=end_date or today
    if isinstance(end,datetime) or not isinstance(end,date):raise ValueError("end_date must be a date, not a datetime")
    if end>today:raise ValueError("Historical end_date cannot be in the future")
    start=end-timedelta(days=days*2)
    key=(canonical_symbol(symbol),resolution,days,end.isoformat())
    ttl = _CACHE_TTL[resolution] if cache_ttl_seconds is None else max(0.0, float(cache_ttl_seconds))
    if use_cache:
        cached = _cached_history(key, start, end, ttl)
        if cached is not None:
            from services.fyers_rest_telemetry import record_cache_hit
            record_cache_hit("history")
            _capture_history_sample(key[0], resolution, cached, source="VALIDATED_CACHE", requested_days=days)
            return cached

    # Single-flight per symbol/resolution/range. Scanner, dashboard and audit
    # callers share one provider request instead of racing and consuming quota.
    with _CACHE_LOCK:
        key_lock = _CACHE_KEY_LOCKS.setdefault(key, threading.Lock())
    with key_lock:
        if use_cache:
            cached = _cached_history(key, start, end, ttl)
            if cached is not None:
                from services.fyers_rest_telemetry import record_cache_hit
                record_cache_hit("history")
                _capture_history_sample(key[0], resolution, cached, source="VALIDATED_CACHE", requested_days=days)
                return cached
        client=get_fyers_client()
        if client is None:raise MarketDataUnavailable("FYERS disconnected; historical candles unavailable.")
        payload={"symbol":key[0],"resolution":resolution,"date_format":"1",
          "range_from":start.isoformat(),"range_to":end.isoformat(),"cont_flag":"1"}
        assert_fyers_rest_available()
        wait_seconds = budget_wait_seconds
        if wait_seconds is None:
            wait_seconds = 65.0 if resolution == "D" else 1.5
        _wait_for_depth_rate_slot(max_wait_seconds=wait_seconds)
        from services.fyers_rest_telemetry import record_request, record_outcome
        request_event_id = record_request("history")
        try:response=client.history(payload)
        except Exception as exc:
            record_outcome(request_event_id, "RATE_LIMITED" if any(x in str(exc).lower() for x in ("429", "-360", "rate limit", "too many")) else "ERROR")
            record_fyers_rate_limit({"message": str(exc)})
            raise MarketDataUnavailable("FYERS historical candle request failed.") from exc
        if not isinstance(response,dict) or response.get("s")!="ok":
            code = response.get("code") if isinstance(response, dict) else None
            record_outcome(request_event_id, "RATE_LIMITED" if code in (-360, -429, 429) else "FAILED")
            record_fyers_rate_limit(response)
            raise MarketDataUnavailable("FYERS returned no successful historical candle response.")
        raw_candles=response.get("candles")
        if not isinstance(raw_candles,list):
            record_outcome(request_event_id, "ERROR")
            raise MarketDataUnavailable("FYERS historical response has no candle list.")
        record_outcome(request_event_id, "SUCCESS")
        candles_by_timestamp={}
        duplicate_rows_collapsed=0
        interval_seconds={"1":60,"5":300,"15":900,"D":None}[resolution]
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
            existing = candles_by_timestamp.get(epoch)
            if existing is not None:
                # FYERS can repeat an identical candle in its history payload. Collapse
                # exact OHLCV duplicates, but never choose between conflicting bars.
                existing_values = tuple(Decimal(existing[field]) for field in ("open","high","low","close","volume"))
                current_values = (op,hi,lo,cl,vol)
                if existing_values != current_values:
                    raise MarketDataUnavailable(
                        f"Conflicting FYERS candle rows share timestamp {epoch} for {key[0]}."
                    )
                duplicate_rows_collapsed += 1
                continue
            candles_by_timestamp[epoch] = normalized
        candles = sorted(candles_by_timestamp.values(), key=lambda x:x["timestamp"])
        if not candles:
            raise MarketDataUnavailable("FYERS returned no valid historical candles.")
        with _CACHE_LOCK:
            _CACHE[key]=(time.monotonic(),candles)
            _HISTORY_DIAGNOSTICS[key] = {
                "source": "FYERS_REST",
                "provider_rows": len(raw_candles),
                "unique_candles": len(candles),
                "duplicate_rows_collapsed": duplicate_rows_collapsed,
            }
        _write_daily_disk_cache(key,candles)
        _capture_history_sample(key[0], resolution, candles, source="FYERS_REST",
                                requested_days=days)
        return [dict(x) for x in candles]


def _capture_history_sample(symbol, resolution, candles, *, source, requested_days):
    """Capture validated history for research and feed diagnostics, best effort."""
    if resolution in {"1", "5", "15"}:
        try:
            from services.fyers_data_socket import record_history_bootstrap
            record_history_bootstrap(
                canonical_symbol(symbol), int(resolution), candles,
                replace_existing=(resolution == "1"),
            )
        except Exception:
            # Diagnostics must never interrupt validated broker data delivery.
            pass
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


def _recover_confirmed_1m_gaps(
    symbol: str, provider_session, local_date, moment, *,
    budget_wait_seconds: float, wait_deadline_monotonic: float | None = None,
) -> bool:
    """Backfill absent 1m constituents only when FYERS 5m history confirms a gap.

    Uses the existing REST adapter and its existing 1m bootstrap/cache path.
    It makes at most one bounded request per equity symbol per session; it
    never fabricates candles or substitutes REST 5m bars for canonical bars.
    """
    from services.fyers_data_socket import candle_snapshot
    from services.candle_integrity import confirmed_recovery_candidates

    provider_rows = [
        row for row in (provider_session or [])
        if epoch_ist_date(row.get("timestamp")) == local_date
        and int(row.get("timestamp", 0)) + 300 <= moment.timestamp()
    ]
    if not provider_rows:
        return False

    # A provider candle is a recoverable gap only after this feed generation
    # has observed at least one current-session 1m candle for the symbol.
    # With zero local observations there is no evidence of an interrupted
    # stream for this symbol; do not fan out REST requests just because the
    # socket is connected but has not delivered the symbol yet.
    local_1m_rows = candle_snapshot(symbol, 1, completed_only=False)
    if not any(epoch_ist_date(row.get("timestamp")) == local_date
               for row in local_1m_rows if isinstance(row, dict)):
        return False

    local_rows = candle_snapshot(symbol, 5, completed_only=False)
    local_by_timestamp = {
        int(row["timestamp"]): row for row in local_rows
        if isinstance(row, dict) and row.get("timestamp") is not None
    }
    complete_local_timestamps = [
        stamp for stamp, row in local_by_timestamp.items()
        if row.get("complete") is True
    ]
    confirmed_gaps = confirmed_recovery_candidates(
        [int(row["timestamp"]) for row in provider_rows],
        complete_local_timestamps,
    )
    if not confirmed_gaps:
        return False

    wait_seconds = max(0.0, float(budget_wait_seconds))
    if wait_deadline_monotonic is not None:
        wait_seconds = min(
            wait_seconds,
            max(0.0, wait_deadline_monotonic - time.monotonic()),
        )
    if wait_seconds <= 0:
        return False

    key = (canonical_symbol(symbol), local_date.isoformat())
    with _CACHE_LOCK:
        if key in _GAP_RECOVERY_ATTEMPTS:
            return False
        _GAP_RECOVERY_ATTEMPTS[key] = {
            "attempted_at": moment.isoformat(),
            "confirmed_missing_5m_timestamps": sorted(set(confirmed_gaps)),
        }
        if len(_GAP_RECOVERY_ATTEMPTS) > 1000:
            for old_key in list(_GAP_RECOVERY_ATTEMPTS)[:500]:
                _GAP_RECOVERY_ATTEMPTS.pop(old_key, None)

    try:
        # A fresh, bounded 1m request is made only for a provider-confirmed
        # missing/incomplete 5m bucket. fetch_history already validates rows,
        # caches provenance and seeds absent current-session 1m bars.
        recovered_rows = fetch_history(
            symbol, "1", 2, end_date=local_date, use_cache=False,
            budget_wait_seconds=wait_seconds,
        )
    except MarketDataUnavailable:
        return False
    if not recovered_rows:
        return False

    recovered_local = candle_snapshot(symbol, 5, completed_only=False)
    recovered_by_timestamp = {
        int(row["timestamp"]): row for row in recovered_local
        if isinstance(row, dict) and row.get("timestamp") is not None
    }
    return all(
        stamp in recovered_by_timestamp
        and recovered_by_timestamp[stamp].get("complete") is True
        for stamp in confirmed_gaps
    )


def fetch_strategy_history(symbol: str, resolution: str, days: int, *, now=None, budget_wait_seconds: float = 1.5, wait_deadline_monotonic: float | None = None, require_session_prefix: bool = False, force_history_refresh: bool = False, refresh_incomplete_prefix: bool = True):
    """Return session history with validated local stream bars preferred for today.

    Historical REST candles remain the bootstrap and recovery source. Equity
    socket bars require verified in-interval volume deltas; index bars have no
    traded-volume field and use explicitly labelled exchange-feed or receive
    timestamps. No missing candles are synthesized.
    """
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    from services.fyers_data_socket import snapshot as socket_snapshot, candle_snapshot

    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    local_date = moment.astimezone(ZoneInfo("Asia/Kolkata")).date()
    canonical = str(symbol).upper()
    # Index context must not reuse an intraday REST snapshot for hours. The
    # index websocket is not consistently delivering ticks on every account;
    # refresh the official FYERS index history often enough to keep the
    # completed-bar freshness gate meaningful. Equity bootstrap history keeps
    # its longer cache to protect the shared REST quota.
    is_market_index = canonical in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}
    # FYERS intraday history is capped by candle count. Keep bounded,
    # non-overlapping windows so every provider response can cover several
    # complete sessions; never assume a broad response is complete.
    history_windows=[]
    if resolution == "5" and not is_market_index and days >= 16:
        window_end=local_date
        remaining_calendar_days=days*2
        while remaining_calendar_days>0:
            window_days=min(8,(remaining_calendar_days+1)//2)
            remaining_wait=budget_wait_seconds
            if wait_deadline_monotonic is not None:
                remaining_wait=min(remaining_wait,max(0.0,wait_deadline_monotonic-time.monotonic()))
                if remaining_wait<=0:
                    raise MarketDataUnavailable("Scanner-wide history wait deadline exhausted.")
            window=fetch_history(
                symbol,resolution,window_days,end_date=window_end,use_cache=True,
                budget_wait_seconds=remaining_wait,
            )
            history_windows.extend(window)
            window_start=window_end-timedelta(days=window_days*2)
            window_end=window_start-timedelta(days=1)
            remaining_calendar_days-=window_days*2
        unique={row["timestamp"]:row for row in history_windows}
        cached_history=sorted(unique.values(),key=lambda row:row["timestamp"])
    else:
        remaining_wait=budget_wait_seconds
        if wait_deadline_monotonic is not None:
            remaining_wait=min(remaining_wait,max(0.0,wait_deadline_monotonic-time.monotonic()))
            if remaining_wait<=0:
                raise MarketDataUnavailable("Scanner-wide history wait deadline exhausted.")
        cached_history = fetch_history(
            symbol, resolution, days, end_date=local_date,
            use_cache=not force_history_refresh,
            budget_wait_seconds=remaining_wait,
            cache_ttl_seconds=45.0 if is_market_index and resolution in {"5", "15"} else None,
        )
    historical = [row for row in cached_history if epoch_ist_date(row["timestamp"]) < local_date]
    # Daily candles and any future supported non-intraday resolutions are
    # provider-owned; do not parse them as integer minute intervals just
    # because the WebSocket happens to be connected.
    if resolution not in {"5", "15"}:
        return cached_history
    state = socket_snapshot()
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
        candle_snapshot(canonical_symbol(symbol), minutes, completed_only=True)
        if socket_usable else []
    )
    index_without_traded_volume = canonical in {"NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"}
    session_bars = [
        row for row in local_bars
        if epoch_ist_date(row["timestamp"]) == local_date
        and row.get("complete")
        and row.get("all_constituents_socket_observed") is True
        and (row.get("volume_baseline_valid") or index_without_traded_volume)
        and row.get("ticks", 0) > 0
    ]
    max_age = 360 if minutes == 5 else 960
    local_age = None
    if session_bars:
        latest = session_bars[-1]
        local_age = moment.timestamp() - (latest["timestamp"] + minutes * 60)

    # A fresh, contiguous provider session prefix may cover a completed-bar gap
    # when canonical local aggregation is unavailable. It remains provider-owned
    # and provenance-labelled; it is never promoted into the socket candle cache.
    provider_session = [
        row for row in cached_history
        if epoch_ist_date(row["timestamp"]) == local_date
        and row["timestamp"] + minutes * 60 <= moment.timestamp()
    ]
    # Optional automatic repair is explicitly disabled by default. When enabled,
    # an official completed 5m candle can confirm a missing local aggregate and
    # authorize one bounded 1m REST repair attempt.
    # The existing bootstrap callback seeds only missing 1m timestamps and
    # rebuilds 5m/15m through the existing aggregator.
    if (settings.fyers_candle_recovery_enabled
            and socket_usable and not is_market_index and resolution == "5"):
        if _recover_confirmed_1m_gaps(
            canonical, provider_session, local_date, moment,
            budget_wait_seconds=budget_wait_seconds,
            wait_deadline_monotonic=wait_deadline_monotonic,
        ):
            local_bars = candle_snapshot(canonical_symbol(symbol), minutes, completed_only=True)
            session_bars = [
                row for row in local_bars
                if epoch_ist_date(row["timestamp"]) == local_date
                and row.get("complete")
                and (row.get("volume_baseline_valid") or index_without_traded_volume)
                and row.get("ticks", 0) > 0
            ]
            local_age = (
                moment.timestamp() - (session_bars[-1]["timestamp"] + minutes * 60)
                if session_bars else None
            )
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
    # candles. Only index recovery and the explicit opening-prefix repair may
    # request a bounded provider tail; all other missing local data stays
    # missing and blocks scanner readiness.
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
