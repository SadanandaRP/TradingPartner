"""Independent read-only cache of FYERS quote observations.

A background worker copies already-published socket quote snapshots into this
store. Consumers read this cache and never call the WebSocket implementation.
No tick parsing, candle construction, socket callbacks or socket locks change.
"""
from __future__ import annotations
import math
import threading
import time
from typing import Iterable

_LOCK = threading.RLock()
_STOP = threading.Event()
_THREAD: threading.Thread | None = None
_QUOTES: dict[str, dict] = {}
_DEPTHS: dict[str, dict] = {}
_ACTIVE_FEED_GENERATION: int | None = None
_STATE = {"last_poll_at": None, "last_new_quote_at": None, "poll_count": 0,
          "new_quote_count": 0, "last_error": None}
_MAX_AGE_SECONDS = 15.0
_POLL_INTERVAL_SECONDS = 5.0
_INDEX_SYMBOLS = ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX")


def _expected_symbols():
    """Load the configured equity universe plus the two market indices.

    Let import/configuration failures reach the caller so the worker can retry
    instead of silently treating an index-only fallback as the full universe.
    """
    from services.market_data import WATCHLIST
    equities = [symbol for symbol in WATCHLIST.values() if symbol]
    if not equities:
        raise RuntimeError("EMPTY_CONFIGURED_EQUITY_UNIVERSE")
    return equities + [symbol for symbol in _INDEX_SYMBOLS if symbol not in equities]


def invalidate_feed_generation(generation: int) -> dict:
    """Atomically invalidate quote/depth observations from earlier socket generations."""
    global _ACTIVE_FEED_GENERATION
    try:
        generation = int(generation)
    except (TypeError, ValueError, OverflowError):
        return {"invalidated": False, "reason": "INVALID_FEED_GENERATION"}
    if generation < 0:
        return {"invalidated": False, "reason": "INVALID_FEED_GENERATION"}
    with _LOCK:
        if _ACTIVE_FEED_GENERATION is not None and generation < _ACTIVE_FEED_GENERATION:
            return {"invalidated": False, "reason": "STALE_FEED_GENERATION",
                    "active_feed_generation": _ACTIVE_FEED_GENERATION}
        _ACTIVE_FEED_GENERATION = generation
        removed_quotes, removed_depths = len(_QUOTES), len(_DEPTHS)
        _QUOTES.clear()
        _DEPTHS.clear()
        _STATE["last_new_quote_at"] = None
    return {"invalidated": True, "feed_generation": generation,
            "quotes_cleared": removed_quotes, "depths_cleared": removed_depths}


def publish_quote(row: dict) -> bool:
    """Publish one detached socket observation; reject malformed/out-of-order data."""
    global _ACTIVE_FEED_GENERATION
    if not isinstance(row, dict):
        return False
    symbol = str(row.get("symbol") or "").strip().upper()
    try:
        received_at = float(row.get("received_at"))
    except (TypeError, ValueError, OverflowError):
        return False
    if not symbol or not math.isfinite(received_at) or received_at <= 0:
        return False
    if row.get("source") != "FYERS_DATA_SOCKET":
        return False
    raw_generation = row.get("feed_generation")
    if (not isinstance(raw_generation, int) or isinstance(raw_generation, bool)
            or raw_generation <= 0):
        return False
    row_generation = raw_generation
    fields = ("symbol", "ltp", "bid", "ask", "volume", "last_trade_timestamp",
        "observation_timestamp", "timestamp_source", "received_at", "exchange_feed_time",
        "open", "high", "low", "previous_close", "change", "change_pct", "source",
        "candle_eligible", "candle_skip_reason", "feed_generation")
    detached = {key: row.get(key) for key in fields}
    detached["fyers_symbol"] = symbol
    with _LOCK:
        if _ACTIVE_FEED_GENERATION is not None and row_generation != _ACTIVE_FEED_GENERATION:
            return False
        if _ACTIVE_FEED_GENERATION is None and row_generation is not None:
            _ACTIVE_FEED_GENERATION = row_generation
        previous = _QUOTES.get(symbol)
        if previous and received_at <= float(previous.get("received_at") or 0):
            return False
        _QUOTES[symbol] = detached
        _STATE["new_quote_count"] += 1
        _STATE["last_new_quote_at"] = received_at
    return True


def publish_depth(row: dict) -> bool:
    """Publish a detached FYERS socket depth observation without touching socket state."""
    global _ACTIVE_FEED_GENERATION
    if not isinstance(row, dict) or row.get("source") != "FYERS_DEPTH_SOCKET":
        return False
    symbol = str(row.get("symbol") or "").strip().upper()
    try:
        received_at = float(row.get("received_at"))
    except (TypeError, ValueError, OverflowError):
        return False
    if not symbol or not math.isfinite(received_at) or received_at <= 0:
        return False
    raw_generation = row.get("feed_generation")
    if (not isinstance(raw_generation, int) or isinstance(raw_generation, bool)
            or raw_generation <= 0):
        return False
    row_generation = raw_generation
    bids, asks = row.get("bids"), row.get("asks")
    if not isinstance(bids, list) or not isinstance(asks, list):
        return False
    detached = {
        "symbol": symbol, "fyers_symbol": symbol,
        "bids": [dict(level) for level in bids if isinstance(level, dict)],
        "asks": [dict(level) for level in asks if isinstance(level, dict)],
        "bid": row.get("bid"), "ask": row.get("ask"),
        "bid_size": row.get("bid_size"), "ask_size": row.get("ask_size"),
        "received_at": received_at, "valid": row.get("valid") is True,
        "feed_generation": row_generation,
        "source": "FYERS_DEPTH_SOCKET",
    }
    with _LOCK:
        if _ACTIVE_FEED_GENERATION is not None and row_generation != _ACTIVE_FEED_GENERATION:
            return False
        if _ACTIVE_FEED_GENERATION is None and row_generation is not None:
            _ACTIVE_FEED_GENERATION = row_generation
        previous = _DEPTHS.get(symbol)
        if previous and received_at <= float(previous.get("received_at") or 0):
            return False
        _DEPTHS[symbol] = detached
    return True


def read_depths(symbols: Iterable[str] | None = None, *, max_age_seconds: float = _MAX_AGE_SECONDS) -> dict[str, dict]:
    """Return fresh detached L2 observations; stale depth is never made fresh by reading."""
    now = time.time()
    with _LOCK:
        requested = list(symbols) if symbols is not None else list(_DEPTHS)
        rows = {}
        for value in requested:
            symbol = str(value or "").strip().upper()
            if symbol in _DEPTHS:
                stored = _DEPTHS[symbol]
                rows[symbol] = {
                    **stored,
                    "bids": [dict(level) for level in stored.get("bids", [])],
                    "asks": [dict(level) for level in stored.get("asks", [])],
                }
    fresh = {}
    for symbol, row in rows.items():
        try:
            age = now - float(row.get("received_at"))
        except (TypeError, ValueError, OverflowError):
            continue
        if not math.isfinite(age) or age < 0 or age > max_age_seconds:
            continue
        row["snapshot_store_age_seconds"] = round(age, 6)
        fresh[symbol] = row
    return fresh


def read_quotes(symbols: Iterable[str] | None = None, *, max_age_seconds: float = _MAX_AGE_SECONDS) -> dict[str, dict]:
    """Return fresh quote observations by symbol; stale rows fail closed."""
    now = time.time()
    with _LOCK:
        requested = list(symbols) if symbols is not None else list(_QUOTES)
        rows = {}
        for value in requested:
            symbol = str(value or "").strip().upper()
            if symbol in _QUOTES:
                rows[symbol] = dict(_QUOTES[symbol])
    fresh = {}
    for symbol, row in rows.items():
        try:
            age = now - float(row.get("received_at"))
        except (TypeError, ValueError, OverflowError):
            continue
        if not math.isfinite(age) or age < 0 or age > max_age_seconds:
            continue
        row["snapshot_store_age_seconds"] = round(age, 6)
        fresh[symbol] = row
    return fresh


def snapshot() -> dict:
    """Return compact worker and quote-coverage diagnostics without socket access."""
    try:
        expected = _expected_symbols()
        universe_error = None
    except Exception as exc:
        # Keep diagnostics available during startup/import failures, but do not
        # represent the index-only fallback as a successfully loaded universe.
        expected = list(_INDEX_SYMBOLS)
        universe_error = "UNIVERSE_LOAD_FAILED:" + type(exc).__name__
    fresh = read_quotes(expected)
    fresh_depth = read_depths(expected)
    now = time.time()
    with _LOCK:
        thread, state, stored = _THREAD, dict(_STATE), len(_QUOTES)
        active_feed_generation = _ACTIVE_FEED_GENERATION
        stored_rows = {symbol: dict(_QUOTES[symbol]) for symbol in expected if symbol in _QUOTES}
    per_symbol = []
    for symbol in expected:
        row = stored_rows.get(symbol)
        if not row:
            per_symbol.append({"symbol": symbol, "status": "WAITING"})
            continue
        try:
            age = now - float(row.get("received_at"))
        except (TypeError, ValueError, OverflowError):
            age = None
        status = "FRESH" if age is not None and 0 <= age <= _MAX_AGE_SECONDS else "STALE"
        bid, ask = row.get("bid"), row.get("ask")
        try:
            bid_n, ask_n = float(bid), float(ask)
            spread = round(ask_n - bid_n, 4) if bid_n > 0 and ask_n >= bid_n else None
            spread_pct = round((spread / ((ask_n + bid_n) / 2)) * 100, 4) if spread is not None and (ask_n + bid_n) > 0 else None
        except (TypeError, ValueError, OverflowError):
            spread, spread_pct = None, None
        per_symbol.append({
            "symbol": symbol, "status": status, "ltp": row.get("ltp"),
            "bid": bid, "ask": ask, "spread": spread, "spread_pct": spread_pct,
            "snapshot_age_seconds": round(age, 2) if age is not None else None,
            "received_at": row.get("received_at"),
            "last_trade_timestamp": row.get("last_trade_timestamp"),
        })
    alive = bool(thread and thread.is_alive())
    if universe_error is not None:
        status = "DEGRADED"
    else:
        status = "RUNNING" if alive and fresh else "WAITING_FOR_QUOTES" if alive else "STOPPED"
    equity_expected = len(expected) - len([x for x in _INDEX_SYMBOLS if x in expected])
    return {"status": status, "source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "active_feed_generation": active_feed_generation,
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT", "worker_alive": alive,
        "symbols_expected": len(expected), "symbols_fresh": len(fresh), "symbols_stored": stored,
        "equity_symbols_expected": equity_expected,
        "equity_symbols_fresh": sum(1 for symbol in expected if symbol not in _INDEX_SYMBOLS and symbol in fresh),
        "index_symbols_expected": len([x for x in _INDEX_SYMBOLS if x in expected]),
        "index_symbols_fresh": sum(1 for symbol in _INDEX_SYMBOLS if symbol in fresh),
        "symbols_with_fresh_depth": len(fresh_depth),
        "per_symbol": per_symbol,
        "max_quote_age_seconds": _MAX_AGE_SECONDS, "poll_interval_seconds": _POLL_INTERVAL_SECONDS,
        "last_poll_at": state.get("last_poll_at"), "last_new_quote_at": state.get("last_new_quote_at"),
        "poll_count": int(state.get("poll_count") or 0), "new_quote_count": int(state.get("new_quote_count") or 0),
        "last_error": universe_error or state.get("last_error"), "read_only": True,
        "universe_loaded": universe_error is None,
        "entry_authorized": False, "live_orders_enabled": False}


def _run() -> None:
    symbols: list[str] = []
    while not _STOP.is_set():
        # Retry universe loading until the configured equity list is available.
        # This avoids an index-only worker that appears healthy after an import
        # or startup-order failure.
        if not symbols:
            try:
                symbols = _expected_symbols()
                if not symbols:
                    raise RuntimeError("EMPTY_EXPECTED_SYMBOL_UNIVERSE")
                with _LOCK:
                    _STATE["last_error"] = None
            except Exception as exc:
                with _LOCK:
                    _STATE["last_error"] = "UNIVERSE_LOAD_FAILED:" + type(exc).__name__
                _STOP.wait(_POLL_INTERVAL_SECONDS)
                continue
        try:
            from services.fyers_data_socket import quote_snapshot, depth_snapshot
            cycle_errors = []
            for symbol in symbols:
                if _STOP.is_set():
                    break
                try:
                    row = quote_snapshot(symbol, max_age_seconds=_MAX_AGE_SECONDS)
                    if row:
                        publish_quote(row)
                    depth = depth_snapshot(symbol, max_age_seconds=_MAX_AGE_SECONDS)
                    if depth:
                        publish_depth(depth)
                except Exception as exc:
                    cycle_errors.append(type(exc).__name__)
            with _LOCK:
                _STATE["last_poll_at"] = time.time()
                _STATE["poll_count"] += 1
                if cycle_errors:
                    _STATE["last_error"] = "QUOTE_READ_FAILED:" + ",".join(sorted(set(cycle_errors)))
                elif not _STOP.is_set():
                    _STATE["last_error"] = None
        except Exception as exc:
            with _LOCK:
                _STATE["last_error"] = "POLL_FAILED:" + type(exc).__name__
        _STOP.wait(_POLL_INTERVAL_SECONDS)


def start_worker() -> dict:
    """Start the isolated quote snapshot poller once per application process."""
    global _THREAD
    with _LOCK:
        if _THREAD and _THREAD.is_alive():
            return snapshot()
        _STOP.clear()
        _THREAD = threading.Thread(target=_run, name="TradingPartnerQuoteSnapshotStore", daemon=True)
        _THREAD.start()
    return snapshot()


def stop_worker(*, timeout: float = 2.0) -> dict:
    """Stop the poller without waiting on or mutating the socket/candle pipeline."""
    global _THREAD
    _STOP.set()
    with _LOCK:
        thread = _THREAD
    if thread and thread.is_alive():
        thread.join(timeout=max(0.0, float(timeout)))
    with _LOCK:
        if thread and not thread.is_alive() and _THREAD is thread:
            _THREAD = None
    return snapshot()
