"""Auditable feed coverage and scanner-cadence diagnostics.

These checks are observational only. They never turn missing market data into
permission to trade and never claim an opportunity was missed without a signal.
"""
from __future__ import annotations

import math
from datetime import datetime, time as local_time
from zoneinfo import ZoneInfo

_IST = ZoneInfo("Asia/Kolkata")


def audit_socket_feed(snapshot: dict, *, expected_symbols: list[str] | tuple[str, ...],
                      now_epoch: float, required_15m_symbols: list[str] | tuple[str, ...] = (),
                      max_quote_age_seconds: float = 15.0,
                      max_5m_age_seconds: float = 360.0,
                      max_15m_age_seconds: float = 1200.0,
                      required_trade_symbols: list[str] | tuple[str, ...] | None = None,
                      max_trade_age_seconds: float = 15.0,
                      require_1m_continuity: bool = False,
                      max_queue_age_ms: float = 1000.0,
                      max_pending_queue_age_ms: float = 2000.0,
                      max_pending_messages: int = 500) -> dict:
    if not isinstance(snapshot, dict):
        snapshot = {}
    health = snapshot.get("symbol_health")
    if not isinstance(health, dict):
        health = {}
    expected = list(dict.fromkeys(str(s) for s in expected_symbols))
    required_15m = set(str(s) for s in required_15m_symbols) & set(expected)
    required_trade = ({s for s in expected if not s.endswith("-INDEX")} if required_trade_symbols is None
                      else set(str(s) for s in required_trade_symbols) & set(expected))
    try:
        local_now = datetime.fromtimestamp(float(now_epoch), _IST)
        session_weekday = local_now.weekday() < 5
        one_due = session_weekday and local_now.time().replace(tzinfo=None) >= local_time(9, 16)
        fifteen_due = session_weekday and local_now.time().replace(tzinfo=None) >= local_time(9, 30)
    except (TypeError, ValueError, OverflowError, OSError):
        one_due = True
        fifteen_due = True
    if not expected:
        return {"status": "DEGRADED", "reason": "EMPTY_EXPECTED_UNIVERSE",
                "expected_symbols": 0, "fresh_quotes": 0, "stale_or_missing_quotes": [],
                "symbols_missing_5m": [], "symbols_missing_15m": []}
    stale_quotes = []
    missing_5m = []
    missing_live_5m = []
    history_fallback_5m = []
    local_5m_present = []
    valid_local_5m = []
    missing_5m_reasons = {}
    missing_15m = []
    missing_15m_reasons = {}
    per_symbol_candle_diagnostics = []
    local_15m_present = []
    live_local_15m_present = []
    valid_local_15m = []
    not_yet_due_15m = []
    stale_trades = []
    live_1m_present = []
    missing_1m = []
    not_yet_due_1m = []
    missing_1m_continuity = []
    quote_ages = {}
    for symbol in expected:
        row = health.get(symbol) if isinstance(health.get(symbol), dict) else {}
        age = row.get("quote_age_seconds")
        fresh = (row.get("quote_fresh") is True and isinstance(age, (int, float))
                 and not isinstance(age, bool) and math.isfinite(age)
                 and 0 <= age <= max_quote_age_seconds)
        if not fresh:
            stale_quotes.append(symbol)
        else:
            quote_ages[symbol] = round(float(age), 2)
        trade_age = row.get("last_trade_age_seconds")
        trade_fresh = (row.get("last_trade_fresh") is True
                       and isinstance(trade_age, (int, float)) and not isinstance(trade_age, bool)
                       and math.isfinite(trade_age) and 0 <= trade_age <= max_trade_age_seconds)
        if symbol in required_trade and not trade_fresh:
            stale_trades.append(symbol)
        continuity = row.get("local_1m_session_continuity") if isinstance(row.get("local_1m_session_continuity"), dict) else {}
        if require_1m_continuity and not (
            continuity.get("status") == "VALID"
            and isinstance(continuity.get("completed_minutes"), int)
            and not isinstance(continuity.get("completed_minutes"), bool)
            and continuity.get("completed_minutes", 0) > 0
            and continuity.get("missing_minutes") == 0
            and continuity.get("source") == "OBSERVED_1M_ROWS_ONLY"
        ):
            missing_1m_continuity.append(symbol)
        frames = dict(row.get("candles")) if isinstance(row.get("candles"), dict) else {}
        # Candle coverage and provenance are sourced from the canonical store,
        # never from a socket-cache or caller-provided candle snapshot.
        store_frames = (
            ((snapshot.get("candle_store") or {}).get("per_symbol") or {}).get(symbol)
            if isinstance(snapshot.get("candle_store"), dict) else None
        )
        if isinstance(store_frames, dict):
            for frame_key in ("1m", "5m", "15m"):
                stored = store_frames.get(frame_key) if isinstance(store_frames.get(frame_key), dict) else {}
                frame = dict(frames.get(frame_key) or {})
                frame.update({
                    "feed_generation": stored.get("feed_generation", 0),
                    "completed_candles": stored.get("socket_completed_candles", 0),
                    "latest_completed_timestamp": stored.get("socket_latest_completed_timestamp"),
                    "latest_completed_age_seconds": stored.get("socket_latest_completed_age_seconds"),
                    "all_constituents_socket_observed": stored.get("socket_latest_all_constituents_observed") is True,
                    "latest_completed_constituents": stored.get("socket_latest_constituents") or [],
                })
                if frame_key == "5m":
                    frame["history_bootstrap"] = {
                        "completed_candles": stored.get("history_completed_candles", 0),
                        "latest_completed_timestamp": stored.get("history_latest_completed_timestamp"),
                        "latest_completed_age_seconds": stored.get("history_latest_completed_age_seconds"),
                        "source": "FYERS_HISTORY_BOOTSTRAP" if stored.get("history_completed_candles", 0) else None,
                    }
                frames[frame_key] = frame
        one = frames.get("1m") if isinstance(frames.get("1m"), dict) else {}
        one_count = one.get("completed_candles", 0)
        one_quality = (
            one.get("latest_socket_quality")
            if isinstance(one.get("latest_socket_quality"), dict)
            else one.get("latest_quality") if isinstance(one.get("latest_quality"), dict) else {}
        )
        expected_feed_generation = int(snapshot.get("feed_generation") or 0)
        one_generation_match = int(one.get("feed_generation", expected_feed_generation) or 0) == expected_feed_generation
        one_live = (isinstance(one_count, int) and not isinstance(one_count, bool)
                    and one_count > 0 and one.get("all_constituents_socket_observed") is True
                    and one_generation_match)
        if one_live:
            live_1m_present.append(symbol)
        if not one_due:
            not_yet_due_1m.append(symbol)
        elif not one_live:
            missing_1m.append(symbol)
        five = frames.get("5m") if isinstance(frames.get("5m"), dict) else {}
        five_history = five.get("history_bootstrap") if isinstance(five.get("history_bootstrap"), dict) else {}
        age5 = five.get("latest_completed_age_seconds")
        history_age5 = five_history.get("latest_completed_age_seconds")
        local_5m_count = five.get("completed_candles", 0)
        history_5m_count = five_history.get("completed_candles", 0)
        if isinstance(local_5m_count, int) and not isinstance(local_5m_count, bool) and local_5m_count > 0:
            local_5m_present.append(symbol)
        local_5m_valid = (
            isinstance(local_5m_count, int) and not isinstance(local_5m_count, bool)
            and local_5m_count >= 1
            and five.get("all_constituents_socket_observed") is True
            and int(five.get("feed_generation", expected_feed_generation) or 0) == expected_feed_generation
            and isinstance(age5, (int, float)) and not isinstance(age5, bool)
            and math.isfinite(age5) and 0 <= age5 <= max_5m_age_seconds
        )
        if local_5m_valid:
            valid_local_5m.append(symbol)
        # Validated provider OHLCV can recover historical coverage, but
        # never substitutes for a current-session socket-observed price bar.
        # Volume-baseline attribution is reported separately for candidate gating.
        history_5m_valid = (
            isinstance(history_5m_count, int) and not isinstance(history_5m_count, bool)
            and history_5m_count >= 1
            and isinstance(history_age5, (int, float)) and not isinstance(history_age5, bool)
            and math.isfinite(history_age5) and 0 <= history_age5 <= max_5m_age_seconds
            and five_history.get("source") == "FYERS_HISTORY_BOOTSTRAP"
        )
        if not local_5m_valid:
            missing_live_5m.append(symbol)
            if history_5m_valid:
                history_fallback_5m.append(symbol)
            else:
                missing_5m.append(symbol)
            reasons = []
            if not local_5m_valid:
                if not isinstance(local_5m_count, int) or isinstance(local_5m_count, bool) or local_5m_count < 1:
                    reasons.append("NO_COMPLETED_LOCAL_5M_BAR")
                elif five.get("all_constituents_socket_observed") is not True:
                    reasons.append("LOCAL_5M_CONTAINS_NON_SOCKET_1M_CONSTITUENTS")
                elif int(five.get("feed_generation", expected_feed_generation) or 0) != expected_feed_generation:
                    reasons.append("LOCAL_5M_FEED_GENERATION_MISMATCH")
                if not isinstance(age5, (int, float)) or isinstance(age5, bool) or not math.isfinite(age5):
                    reasons.append("LOCAL_5M_COMPLETED_AGE_UNAVAILABLE")
                elif age5 < 0:
                    reasons.append("LOCAL_5M_TIMESTAMP_IN_FUTURE")
                elif age5 > max_5m_age_seconds:
                    reasons.append("LOCAL_5M_BAR_STALE")
            if not history_5m_valid:
                missing_5m_reasons[symbol] = reasons or ["5M_COVERAGE_VALIDATION_FAILED"]
        # 15m is optional for symbols outside the required 15m universe,
        # but diagnostics below are emitted for every expected symbol.
        # Always initialize its frame so non-required symbols remain auditable.
        fifteen = frames.get("15m") if isinstance(frames.get("15m"), dict) else {}
        age15 = fifteen.get("latest_completed_age_seconds")
        # India VIX is deliberately 5m-only in the socket recovery contract.
        # Measure 15m record presence independently of whether the timeframe
        # has reached its validation start time.
        if symbol in required_15m:
            local_15m_count = fifteen.get("completed_candles", 0)
            if isinstance(local_15m_count, int) and not isinstance(local_15m_count, bool) and local_15m_count > 0:
                local_15m_present.append(symbol)
            if fifteen.get("all_constituents_socket_observed") is True:
                live_local_15m_present.append(symbol)
            local_15m_valid = (
                isinstance(age15, (int, float)) and not isinstance(age15, bool)
                and math.isfinite(age15) and 0 <= age15 <= max_15m_age_seconds
                and isinstance(local_15m_count, int) and not isinstance(local_15m_count, bool)
                and local_15m_count >= 1
                and fifteen.get("all_constituents_socket_observed") is True
                and int(fifteen.get("feed_generation", expected_feed_generation) or 0) == expected_feed_generation
            )
            if local_15m_valid:
                valid_local_15m.append(symbol)
            fifteen_reasons = []
            if not local_15m_valid:
                if not isinstance(local_15m_count, int) or isinstance(local_15m_count, bool) or local_15m_count < 1:
                    fifteen_reasons.append("NO_COMPLETED_LOCAL_15M_BAR")
                elif fifteen.get("all_constituents_socket_observed") is not True:
                    fifteen_reasons.append("LOCAL_15M_CONTAINS_NON_SOCKET_1M_CONSTITUENTS")
                elif int(fifteen.get("feed_generation", expected_feed_generation) or 0) != expected_feed_generation:
                    fifteen_reasons.append("LOCAL_15M_FEED_GENERATION_MISMATCH")
                if not isinstance(age15, (int, float)) or isinstance(age15, bool) or not math.isfinite(age15):
                    fifteen_reasons.append("LOCAL_15M_COMPLETED_AGE_UNAVAILABLE")
                elif age15 < 0:
                    fifteen_reasons.append("LOCAL_15M_TIMESTAMP_IN_FUTURE")
                elif age15 > max_15m_age_seconds:
                    fifteen_reasons.append("LOCAL_15M_BAR_STALE")
            if not fifteen_due:
                not_yet_due_15m.append(symbol)
            elif not local_15m_valid:
                # Current-session 15m readiness is satisfied only by the
                # canonical local 1m -> 15m aggregation path.
                missing_15m.append(symbol)
                missing_15m_reasons[symbol] = fifteen_reasons or ["15M_COVERAGE_VALIDATION_FAILED"]
        if symbol in expected:
            per_symbol_candle_diagnostics.append({
                "symbol": symbol,
                "1m": {
                    "price_quality": one_quality.get("price_quality", "UNKNOWN"),
                    "coverage_status": one_quality.get("coverage_status", "UNKNOWN"),
                    "freshness": one_quality.get("freshness", "UNKNOWN"),
                    "source_provenance": one_quality.get("source_provenance", "UNKNOWN"),
                    "price_only_usable": one_quality.get("price_only_usable") is True,
                    "strategy_eligible": one_quality.get("strategy_eligible") is True,
                    "reasons": [reason for reason in (one_quality.get("reasons") or []) if not str(reason).startswith("VOLUME_")],
                },
                "5m": {
                    "valid": symbol in valid_local_5m,
                    "price_quality": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("price_quality", "UNKNOWN"),
                    "coverage_status": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("coverage_status", "UNKNOWN"),
                    "freshness": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("freshness", "UNKNOWN"),
                    "source_provenance": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("source_provenance", "UNKNOWN"),
                    "price_only_usable": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("price_only_usable") is True,
                    "strategy_eligible": (five.get("latest_socket_quality") or five.get("latest_quality") or {}).get("strategy_eligible") is True,
                    "reasons": [reason for reason in (missing_5m_reasons.get(symbol) or ([] if symbol in valid_local_5m else ["LIVE_5M_NOT_VALIDATED"])) if not str(reason).startswith("VOLUME_")],
                    "completed_count": five.get("completed_candles", 0),
                    "age_seconds": age5,
                    "socket_observed": five.get("all_constituents_socket_observed") is True,
                    "socket_constituents": five.get("socket_observed_constituent_count", 0),
                    "expected_constituents": 5,
                    "constituents": [{"timestamp": item.get("timestamp")} for item in (five.get("latest_completed_constituents") or five.get("latest_observed_constituents") or [])],
                },
                "15m": {
                    "required": symbol in required_15m,
                    "valid": symbol in valid_local_15m,
                    "price_quality": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("price_quality", "UNKNOWN"),
                    "coverage_status": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("coverage_status", "UNKNOWN"),
                    "freshness": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("freshness", "UNKNOWN"),
                    "source_provenance": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("source_provenance", "UNKNOWN"),
                    "price_only_usable": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("price_only_usable") is True,
                    "strategy_eligible": (fifteen.get("latest_socket_quality") or fifteen.get("latest_quality") or {}).get("strategy_eligible") is True,
                    "reasons": [reason for reason in (missing_15m_reasons.get(symbol) or ([] if symbol in valid_local_15m else (["NOT_REQUIRED"] if symbol not in required_15m else ["LIVE_15M_NOT_VALIDATED"]))) if not str(reason).startswith("VOLUME_")],
                    "completed_count": fifteen.get("completed_candles", 0) if symbol in required_15m else 0,
                    "age_seconds": age15 if symbol in required_15m else None,
                    "socket_observed": fifteen.get("all_constituents_socket_observed") is True if symbol in required_15m else False,
                    "socket_constituents": fifteen.get("socket_observed_constituent_count", 0) if symbol in required_15m else 0,
                    "expected_constituents": 15,
                    "constituents": ([{"timestamp": item.get("timestamp")} for item in (fifteen.get("latest_completed_constituents") or fifteen.get("latest_observed_constituents") or [])] if symbol in required_15m else []),
                },
            })
    fresh_count = len(expected) - len(stale_quotes)
    queue = snapshot.get("message_queue_diagnostics") if isinstance(snapshot.get("message_queue_diagnostics"), dict) else {}
    queue_last_age = queue.get("last_queue_age_ms")
    queue_oldest_age = queue.get("oldest_pending_age_ms")
    queue_pending = queue.get("pending")
    pending_count_valid = (
        isinstance(queue_pending, int) and not isinstance(queue_pending, bool)
        and 0 <= queue_pending <= max_pending_messages
    )
    # An empty queue has no pending age to validate. When work is pending,
    # require both recent consumer processing and a bounded oldest-message age.
    pending_age_valid = queue_pending == 0 or (
        isinstance(queue_last_age, (int, float)) and not isinstance(queue_last_age, bool)
        and math.isfinite(queue_last_age) and 0 <= queue_last_age <= max_queue_age_ms
        and isinstance(queue_oldest_age, (int, float)) and not isinstance(queue_oldest_age, bool)
        and math.isfinite(queue_oldest_age) and 0 <= queue_oldest_age <= max_pending_queue_age_ms
    )
    queue_valid = (
        pending_count_valid and pending_age_valid
        and queue.get("overflow_latched") is not True
    )
    reconnect_gap = snapshot.get("reconnect_gap_detected") is True
    # Global feed health is transport health, not a per-symbol freshness
    # quorum. A stale/missing quote must isolate that symbol at candidate
    # preparation; it must not disable healthy symbols across the universe.
    # Keep stale_quotes/fresh_count as diagnostics while evaluating only the
    # shared socket, recovery, reconnect, and queue state here.
    quote_stream_valid = (
        snapshot.get("connected") is True
        and snapshot.get("recovery_required") is not True
        and not reconnect_gap
    )
    healthy = quote_stream_valid and queue_valid
    return {
        "status": "VALID" if healthy else "DEGRADED",
        "transport_status": "VALID" if quote_stream_valid else "DEGRADED",
        # Backward-compatible alias; this reports shared transport only, not quote coverage.
        "quote_stream_status": "VALID" if quote_stream_valid else "DEGRADED",
        "connected": snapshot.get("connected") is True,
        "recovery_required": snapshot.get("recovery_required") is True,
        "reconnect_gap_detected": reconnect_gap,
        "queue_status": "VALID" if queue_valid else "DEGRADED",
        "queue_last_age_ms": queue_last_age,
        "queue_oldest_pending_age_ms": queue_oldest_age,
        "queue_pending": queue_pending,
        "symbols_missing_1m": missing_1m,
        "symbols_with_live_local_1m_candle_records": live_1m_present,
        "symbols_1m_not_yet_due": not_yet_due_1m,
        "required_1m_symbols_count": len(expected),
        "symbols_missing_1m_continuity": missing_1m_continuity,
        "expected_symbols": len(expected),
        "fresh_quotes": fresh_count,
        "stale_or_missing_quotes": stale_quotes,
        "stale_or_missing_last_trades": stale_trades,
        "symbols_missing_5m": missing_5m,
        "symbols_missing_live_5m": missing_live_5m,
        "symbols_using_5m_history_fallback": history_fallback_5m,
        "symbols_missing_5m_reasons": missing_5m_reasons,
        "symbols_missing_15m_reasons": missing_15m_reasons,
        "per_symbol_candle_diagnostics": per_symbol_candle_diagnostics,
        "symbols_with_local_5m_candle_records": local_5m_present,
        "symbols_with_valid_local_5m": valid_local_5m,
        "local_5m_candle_records_count": len(local_5m_present),
        "valid_local_5m_symbols_count": len(valid_local_5m),
        "required_15m_symbols_count": len(required_15m),
        "symbols_missing_15m": missing_15m,
        "symbols_with_local_15m_candle_records": local_15m_present,
        "symbols_with_live_local_15m_candle_records": live_local_15m_present,
        "symbols_with_valid_local_15m": valid_local_15m,
        "local_15m_candle_records_count": len(local_15m_present),
        "live_local_15m_candle_records_count": len(live_local_15m_present),
        "valid_local_15m_symbols_count": len(valid_local_15m),
        "symbols_using_15m_5m_fallback": sorted(s for s in required_15m if isinstance((health.get(s) or {}).get("candles"), dict) and isinstance(((health.get(s) or {}).get("candles") or {}).get("15m"), dict) and (((((health.get(s) or {}).get("candles") or {}).get("15m") or {}).get("history_derived_from_5m") or {}).get("source") == "FYERS_HISTORY_5M_DERIVED_15M") and s not in missing_15m),
        "symbols_15m_not_yet_due": not_yet_due_15m,
        "quote_age_seconds": quote_ages,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def audit_scan_cadence(*, previous_completed_epoch: float | None,
                       current_started_epoch: float, interval_seconds: int = 300,
                       grace_seconds: int = 60) -> dict:
    if interval_seconds <= 0 or grace_seconds < 0:
        raise ValueError("scan interval must be positive and grace cannot be negative")
    if previous_completed_epoch is None:
        return {"status": "BASELINE", "gap_seconds": None, "missed_cycles": 0,
                "entry_authorized": False}
    gap = current_started_epoch - previous_completed_epoch
    if not math.isfinite(gap) or gap < 0:
        return {"status": "INVALID_CLOCK", "gap_seconds": None, "missed_cycles": 0,
                "entry_authorized": False}
    missed = max(0, int(math.floor((gap - grace_seconds) / interval_seconds)))
    return {
        "status": "MISSED_CYCLES" if missed else "ON_SCHEDULE",
        "gap_seconds": round(gap, 2),
        "missed_cycles": missed,
        "expected_interval_seconds": interval_seconds,
        "grace_seconds": grace_seconds,
        "entry_authorized": False,
    }
