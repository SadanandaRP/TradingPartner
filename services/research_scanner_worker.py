"""Quota-aware automatic paper scanner. Creates simulated positions only after all entry gates pass."""
from __future__ import annotations

import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

_logger = logging.getLogger("tradingpartner.research_scanner")
_ist = ZoneInfo("Asia/Kolkata")
_stop = threading.Event()
_thread = None
_lock = threading.Lock()
_lifecycle_lock = threading.RLock()
_scan_execution_lock = threading.Lock()
_scan_slot_state_lock = threading.Lock()
_scan_execution_owner: int | None = None
_state = {
    "last_market_regime": None,
    "last_market_regime_details": {},
    "last_universe_ranked": 0,
    "last_universe_requested": 0,
    "last_audit_persisted": 0,
    "last_paper_entries_opened": 0,
    "last_paper_entries_rejected": 0,
    "last_missed_trade_protection": {"status": "NOT_RUN", "eligible_signal_count": 0, "paper_entry_confirmed": 0, "blocked_by_final_entry_gate": 0, "execution_unconfirmed": 0, "execution_gap_rate_pct": None, "live_orders_enabled": False},
    "last_paper_rejection_reasons": [],
    "last_scan_cycle_id": None,
    "last_scan_duration_seconds": None,
    "last_symbol_scan_timings": {},
    "last_scan_signal_count": 0,
    "last_slot_opportunity_metrics": {"signal_opportunities": 0, "paper_entries_opened": 0, "signal_bucket": "ZERO", "entry_bucket": "ZERO", "interpretation": "STRATEGY_SIGNALS_BEFORE_FINAL_ENTRY_GATES"},
    "last_watchlist_only_count": 0,
    "last_scan_audit_status": "NOT_RUN",
    "last_market_data_audit_status": "NOT_RUN",
    "last_market_data_audit": {},
    "last_scan_validation": {"status": "NOT_RUN", "checks_performed": 0},
    "last_scan_coverage": {},
    "last_scan_cadence_audit": {"status": "BASELINE", "missed_cycles": 0},
    "last_fyers_rest_budget": {},
    "last_missed_scan_cycles": 0,
    "enabled": True,
    "mode": "AUTOMATIC_PAPER_ONLY",
    "interval_seconds": 300,
    "last_scan_at": None,
    "next_scan_at": None,
    "last_status": "WAITING_FOR_MARKET_SESSION",
    "last_reason": "Automatic paper scans run every 5 minutes during eligible NSE sessions; failed entry gates block simulated fills.",
    "last_signals": [],
    "scans_today": 0,
    "scan_date": None,
    "quota_paused_date": None,
    "entry_authorized": False,
    "live_orders_enabled": False,
    "worker_started_at": None,
    "last_heartbeat_at": None,
    "startup_scan_pending": True,
    "data_readiness": {"status": "WAITING", "reason": "Waiting for FYERS and market data."},
    "scan_progress": {"stage": "IDLE", "detail": "Waiting for the next scan.", "started_at": None, "updated_at": None},
}
_INTERVAL = 300
_MAX_SCANS_PER_SESSION = 75
_last_scan_completed_epoch = None
_last_readiness_master_check_epoch = 0.0
_last_readiness_master_result = None
_startup_scan_pending = True
# Session-prefix bootstrap is research-only. It runs only after a fresh socket
# observation passes, one equity at a time, before the scanner's data gate.
_prefix_bootstrap_lock = threading.Lock()
_prefix_bootstrap_state = {"session_date": None, "attempts": {}, "failures": {}}


def _prefix_bootstrap_retry_delay(failure_count: int) -> float:
    """Return exponential retry delay: 120s after first failure, capped at 15m."""
    try:
        failures = max(0, int(failure_count))
    except (TypeError, ValueError, OverflowError):
        failures = 0
    return min(60.0 * (2 ** failures), 900.0)


_BUDGET_KEYS = ("automatic_research_scan_date", "automatic_research_scans_today", "automatic_research_last_scan_epoch", "automatic_research_quota_paused")


def _load_budget():
    from core.database import connect
    with connect() as db:
        rows = {r["key"]: r["value"] for r in db.execute(
            "SELECT key, value FROM app_state WHERE key IN (?, ?, ?, ?)", _BUDGET_KEYS
        ).fetchall()}
    return rows


def _save_budget(day, count, last_epoch, quota_paused=False):
    from core.database import connect
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)", (_BUDGET_KEYS[0], str(day)))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)", (_BUDGET_KEYS[1], str(count)))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)", (_BUDGET_KEYS[2], str(last_epoch)))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)", (_BUDGET_KEYS[3], "1" if quota_paused else "0"))


def _research_decisions(result):
    """Keep every symbol outcome visible; surface missing rows as explicit diagnostics."""
    rows = result.get("signals") or []
    decisions = [dict(row) for row in rows if isinstance(row, dict)]
    if decisions:
        return decisions
    coverage = result.get("scan_coverage") or {}
    skipped = coverage.get("symbol_skip_reasons") or {}
    requested = int(result.get("universe_requested") or coverage.get("requested") or 0)
    if requested <= 0:
        return []
    try:
        from services.market_data import WATCHLIST
        symbols = list(WATCHLIST.keys())[:requested]
    except Exception:
        symbols = list(skipped.keys())
    # Never display an empty result as a successful zero-signal scan. These
    # rows are diagnostics only; they are not setup evaluations or trade signals.
    return [{"symbol": symbol, "status": "SKIPPED" if symbol in skipped else "DIAGNOSTIC_ONLY",
             "reason": skipped.get(symbol, "NO_PER_SYMBOL_OUTCOME_RETURNED_BY_SCAN"),
             "source": "SCANNER_COVERAGE_DIAGNOSTIC",
             "entry_authorized": False, "live_orders_enabled": False}
            for symbol in symbols]


def acquire_scan_slot() -> bool:
    """Acquire the single-process scanner slot and record its owning thread."""
    global _scan_execution_owner
    owner = threading.get_ident()
    with _scan_slot_state_lock:
        if _scan_execution_owner is not None:
            return False
        if not _scan_execution_lock.acquire(blocking=False):
            return False
        _scan_execution_owner = owner
        return True


def release_scan_slot() -> bool:
    """Release only when called by the thread that acquired the scanner slot."""
    global _scan_execution_owner
    owner = threading.get_ident()
    with _scan_slot_state_lock:
        if _scan_execution_owner != owner:
            return False
        _scan_execution_owner = None
        _scan_execution_lock.release()
        return True


def begin_scan_progress(stage, detail=""):
    """Initialize progress timing consistently for manual and automatic scans."""
    now = datetime.now(timezone.utc).isoformat()
    with _lock:
        _state["scan_progress"] = {
            "stage": str(stage), "detail": str(detail or ""),
            "started_at": now, "updated_at": now,
        }
        _state["last_heartbeat_at"] = now


def update_scan_progress(stage, detail=""):
    now = datetime.now(timezone.utc).isoformat()
    with _lock:
        progress = dict(_state.get("scan_progress") or {})
        progress.update({"stage": str(stage), "detail": str(detail or ""), "updated_at": now})
        _state["scan_progress"] = progress
        # Progress events are also worker heartbeats while the synchronous
        # strategy pipeline is doing long FYERS history operations.
        _state["last_heartbeat_at"] = now


def snapshot() -> dict:
    with _lock:
        result = {**_state, "last_signals": list(_state["last_signals"])}
    result["worker_alive"] = bool(_thread and _thread.is_alive())
    return result


def _set(**values):
    with _lock:
        _state.update(values)


def _run_scan():
    global _last_scan_completed_epoch
    from routers.strategy import run_paper_strategy
    from services.market_data import WATCHLIST, fyers_rest_budget_snapshot
    from core.journal import append_event
    from monitoring.market_data_audit import audit_scan_cadence, audit_socket_feed
    cycle_id = uuid.uuid4().hex
    cycle_started_epoch = time.time()
    cadence_audit = audit_scan_cadence(
        previous_completed_epoch=_last_scan_completed_epoch,
        current_started_epoch=cycle_started_epoch,
        interval_seconds=_INTERVAL,
    )
    started = time.monotonic()
    update_scan_progress("RUNNING", "Initializing strategy pipeline; stage updates will identify the active market-data and ranking step.")
    with _lock:
        _state["scan_progress"]["started_at"] = datetime.now(timezone.utc).isoformat()
    execution = run_paper_strategy(",".join(WATCHLIST.keys()))
    result = execution.get("scan") or {}
    try:
        from services.fyers_data_socket import snapshot as socket_snapshot
        feed_snapshot = socket_snapshot()
    except Exception:
        feed_snapshot = {}
    expected_feed_symbols = list(WATCHLIST.values()) + [
        "NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"
    ]
    feed_audit = audit_socket_feed(
        feed_snapshot, expected_symbols=expected_feed_symbols,
        now_epoch=time.time(),
    )
    rest_budget = fyers_rest_budget_snapshot()
    all_decisions = _research_decisions(result)
    scan_coverage = dict(result.get("scan_coverage") or {})
    if result.get("universe_requested") and not (result.get("signals") or []):
        scan_coverage["outcome_integrity"] = "MISSING_ROWS_RECONSTRUCTED_AS_DIAGNOSTICS"
        scan_coverage["diagnostic_rows_synthesized"] = len(all_decisions)
    else:
        scan_coverage["outcome_integrity"] = "SOURCE_ROWS_PRESENT"
        scan_coverage["diagnostic_rows_synthesized"] = 0
    signals = [row for row in all_decisions if row.get("status") == "SIGNAL"]
    watchlist_only = [row for row in all_decisions if row.get("status") == "WATCHLIST_ONLY"]
    opened = list(execution.get("opened") or [])
    rejected = list(execution.get("rejected") or [])
    from services.missed_trade_audit import build_execution_reconciliation
    protection = build_execution_reconciliation(all_decisions, opened, rejected)
    protection["scan_cycle_id"] = cycle_id
    slot_metrics = {
        "signal_opportunities": len(signals),
        "paper_entries_opened": len(opened),
        "signal_bucket": "ZERO" if len(signals) == 0 else "ONE" if len(signals) == 1 else "TWO_OR_MORE",
        "entry_bucket": "ZERO" if len(opened) == 0 else "ONE" if len(opened) == 1 else "TWO",
        "interpretation": "STRATEGY_SIGNALS_BEFORE_FINAL_ENTRY_GATES",
    }
    protection["slot_opportunity_metrics"] = slot_metrics
    protection["scan_validation_status"] = (result.get("scan_validation") or {}).get("status", "NOT_AVAILABLE")
    protection["market_data_status"] = feed_audit.get("status", "UNKNOWN")
    protection["scan_coverage"] = scan_coverage
    _set(last_missed_trade_protection=protection, last_slot_opportunity_metrics=slot_metrics)
    # Per-symbol outcomes are already journaled by run_paper_strategy and
    # open_position. Add one truthful cycle summary; do not duplicate those
    # events as RESEARCH_ONLY decisions.
    audit_status = "VALID"
    try:
        append_event("AUTOMATIC_PAPER_SCAN_SUMMARY", {
            "scan_cycle_id": cycle_id,
            "scan_status": result.get("status", execution.get("status", "UNKNOWN")),
            "signal_count": len(signals),
            "paper_entries_opened": len(opened),
            "slot_opportunity_metrics": slot_metrics,
            "paper_entries_rejected": len(rejected),
            "opened_symbols": [row.get("symbol") for row in opened if row.get("symbol")],
            "rejected_symbols": [row.get("symbol") for row in rejected if row.get("symbol")],
            "universe_requested": result.get("universe_requested", 0),
            "universe_ranked": result.get("universe_ranked", 0),
            "source": "FYERS",
            "mode": "AUTOMATIC_PAPER_ONLY",
            "paper_entry_authority": "PER_SYMBOL_FINAL_GATES",
            "live_orders_enabled": False,
            "feed_audit": feed_audit,
            "scan_validation": result.get("scan_validation") or {"status": "NOT_AVAILABLE"},
            "scan_cadence_audit": cadence_audit,
            "fyers_rest_budget": rest_budget,
        })
    except Exception:
        audit_status = "FAILED"
        _logger.exception("Automatic paper scan summary could not be journaled.")
    try:
        append_event("MISSED_TRADE_PROTECTION_CYCLE", {
            **protection,
            "scan_started_at": datetime.fromtimestamp(cycle_started_epoch, timezone.utc).isoformat(),
            "scan_completed_at": datetime.now(timezone.utc).isoformat(),
            "scanner_decision_count": len(all_decisions),
            "scanner_outcomes": [{"symbol": row.get("symbol"), "status": row.get("status"),
                "reason": row.get("reason"), "trigger_bar_timestamp": row.get("trigger_bar_timestamp")}
                for row in all_decisions],
            "market_data_audit": feed_audit,
            "scan_cadence_audit": cadence_audit,
            "fyers_rest_budget": rest_budget,
        })
        _set(last_missed_trade_protection={
            **protection,
            "audit_persisted": True,
        })
    except Exception:
        _set(last_missed_trade_protection={
            **protection,
            "status": "AUDIT_PERSISTENCE_FAILED", "audit_persisted": False,
        })
        _logger.exception("Missed-trade protection reconciliation could not be journaled.")
    now = datetime.now(_ist)
    status = result.get("status", execution.get("status", "UNKNOWN"))
    scan_reason = result.get("reason")
    scan_detail = result.get("detail")
    reason = scan_detail or scan_reason
    if scan_reason and scan_detail:
        reason = f"{scan_reason}: {scan_detail}"
    if opened:
        status = "PAPER_ENTRIES_OPENED"
    elif rejected:
        status = "PAPER_ENTRIES_BLOCKED"
        reason = reason or rejected[0].get("reason")
    elif watchlist_only:
        status = "WATCHLIST_ONLY"
        reason = "Ranked stock setups are shown for research; the market-regime or confirmation gate blocks paper entries."
    duration = round(max(0.0, time.monotonic() - started), 3)
    _last_scan_completed_epoch = time.time()
    _set(last_scan_at=now.isoformat(), last_scan_cycle_id=cycle_id,
        last_scan_duration_seconds=duration, last_symbol_scan_timings=result.get("symbol_scan_timings") or {}, last_scan_signal_count=len(signals),
        last_watchlist_only_count=len(watchlist_only),
        last_scan_audit_status=audit_status,
        last_market_data_audit_status=feed_audit.get("status", "DEGRADED"),
        last_market_data_audit=feed_audit,
        last_scan_validation=result.get("scan_validation") or {"status": "NOT_AVAILABLE", "checks_performed": 0},
        last_scan_coverage=scan_coverage,
        last_scan_cadence_audit=cadence_audit,
        last_fyers_rest_budget=rest_budget,
        last_missed_scan_cycles=cadence_audit.get("missed_cycles", 0),
        last_status=status, last_reason=reason,
        last_scan_error_detail=scan_detail,
        last_signals=all_decisions[:len(WATCHLIST)], last_audit_persisted=len(all_decisions) + 1 if audit_status == "VALID" else 0,
        last_market_regime=(result.get("market_regime") or {}).get("regime"),
        last_market_regime_details=result.get("market_regime") or {},
        last_universe_ranked=result.get("universe_ranked", 0),
        last_universe_requested=result.get("universe_requested", 0),
        last_paper_entries_opened=len(execution.get("opened") or []),
        last_paper_entries_rejected=len(rejected),
        last_paper_rejection_reasons=[{"symbol": row.get("symbol"), "reason": row.get("reason")} for row in rejected[:10]],
        entry_authorized=False, live_orders_enabled=False)
    detail = str(reason or result.get("detail") or execution.get("reason") or "")
    normalized_detail = detail.lower()
    if ("5,000 requests/day" in normalized_detail or "5000 requests/day" in normalized_detail
            or "limit of 5,000" in normalized_detail or "standard plan limit" in normalized_detail
            or "code=-360" in normalized_detail or "code: -360" in normalized_detail):
        _set(quota_paused_date=now.date().isoformat(), last_reason="FYERS daily API quota exhausted; automatic scans paused for the rest of this NSE date.")
        _save_budget(now.date().isoformat(), int(snapshot().get("scans_today", 0)), time.time(), True)
        _logger.error("Automatic paper scanner paused for the day after FYERS quota exhaustion.")
    try:
        from monitoring.paper_session_evidence import record_scan_cycle
        record_scan_cycle(now.date().isoformat(), {
            "scan_cycle_id": cycle_id,
            "feed_audit": feed_audit,
            "scan_cadence_audit": cadence_audit,
            "signal_count": len(signals),
            "paper_entries_opened": len(opened),
            "paper_entries_rejected": len(rejected),
            "slot_opportunity_metrics": slot_metrics,
        })
    except Exception:
        _logger.exception("Daily paper-session evidence aggregation failed.")
    update_scan_progress("COMPLETE", "Scan completed in " + str(duration) + " seconds · " + str(len(all_decisions)) + " per-symbol outcomes · " + str(len(signals)) + " signals · " + str(len(watchlist_only)) + " watchlist-only.")
    _logger.info("Automatic paper cycle completed cycle=%s status=%s signals=%s opened=%s rejected=%s audit=%s duration_s=%.3f", cycle_id, status, len(signals), len(opened), len(rejected), audit_status, duration)

def _data_quality_readiness(quality: dict) -> dict:
    """Require an explicitly completed fresh check and currently valid scanner feed."""
    fresh_status = str(quality.get("fresh_check_status") or "NOT_STARTED").upper()
    scanner_status = str(quality.get("scanner_feed_status") or "UNKNOWN").upper()
    overall_status = str(quality.get("status") or "UNKNOWN").upper()
    if fresh_status != "VALID":
        return {
            "status": "WAITING_FOR_DATA_QUALITY",
            "reason": f"Fresh Data Feed Quality check must be VALID; current status is {fresh_status}.",
            "fresh_check_status": fresh_status,
            "scanner_feed_status": scanner_status,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    diagnostics = quality.get("feed_diagnostics") if isinstance(quality.get("feed_diagnostics"), dict) else {}
    prefix = diagnostics.get("strategy_session_prefix") if isinstance(diagnostics.get("strategy_session_prefix"), dict) else None
    if prefix is not None and str(prefix.get("status") or "NOT_OBSERVED").upper() != "VALID":
        return {
            "status": "WAITING_FOR_SESSION_PREFIX",
            "reason": (
                "The official 09:15 completed 5m session prefix is not yet validated "
                f"({prefix.get('valid_symbols', 0)}/{prefix.get('expected_symbols', 0)} equities)."
            ),
            "fresh_check_status": fresh_status,
            "scanner_feed_status": scanner_status,
            "strategy_session_prefix_status": str(prefix.get("status") or "NOT_OBSERVED").upper(),
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    if scanner_status != "VALID" or overall_status not in {"HEALTHY", "VALID"}:
        return {
            "status": "WAITING_FOR_DATA_QUALITY",
            "reason": f"Current scanner feed quality is not valid (scanner={scanner_status}, overall={overall_status}).",
            "fresh_check_status": fresh_status,
            "scanner_feed_status": scanner_status,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    return {
        "status": "READY",
        "reason": "Fresh Data Feed Quality check and current scanner feed quality are VALID.",
        "fresh_check_status": fresh_status,
        "scanner_feed_status": scanner_status,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _bootstrap_one_session_prefix(quality: dict, *, now=None) -> dict:
    """Refresh one stale 5m history tail or validate one missing 09:15 prefix.

    This runs only after live quote freshness is proven. It is deliberately
    quota-paced globally as well as per symbol, uses one-day provider history
    for a stale tail, and never creates candles or authorizes entries.
    """
    from services.market_data import WATCHLIST
    from services.fyers_history import (
        fetch_history, fetch_strategy_history, session_prefix_diagnostics,
    )

    moment = now or datetime.now(timezone.utc)
    local_moment = moment.astimezone(_ist)
    local_date = local_moment.date()
    local_date_key = local_date.isoformat()
    if (str(quality.get("fresh_check_status") or "").upper() != "VALID"
            or str(quality.get("live_feed_status") or "").upper() != "HEALTHY"):
        return {"status": "WAITING_FOR_LIVE_FEED", "symbol": None,
                "entry_authorized": False, "live_orders_enabled": False}

    # A 09:15 five-minute candle cannot be completed before 09:20 IST.
    # Avoid dispatching history requests that the completed-bar validator
    # must reject during this interval.
    if (local_moment.hour, local_moment.minute) < (9, 20):
        return {
            "status": "WAITING_FOR_FIRST_COMPLETED_5M_BAR",
            "symbol": None,
            "reason": "The first NSE 5-minute candle is not complete until 09:20 IST.",
            "entry_authorized": False,
            "live_orders_enabled": False,
        }

    rows = session_prefix_diagnostics(local_date_key)
    valid_prefix = {
        row.get("symbol") for row in rows
        if row.get("resolution") == "5" and row.get("status") == "VALID"
    }
    symbols = list(dict.fromkeys(WATCHLIST.values()))
    missing_tail = set(quality.get("scanner_missing_5m_symbols") or [])
    missing_prefix = {symbol for symbol in symbols if symbol not in valid_prefix}
    pending = [
        symbol for symbol in symbols
        if symbol in missing_prefix or symbol in missing_tail
    ]
    if not pending:
        return {"status": "COMPLETE", "symbol": None, "pending_symbols": [],
                "valid_symbols": len(symbols), "expected_symbols": len(symbols),
                "entry_authorized": False, "live_orders_enabled": False}

    now_monotonic = time.monotonic()
    with _prefix_bootstrap_lock:
        if _prefix_bootstrap_state.get("session_date") != local_date_key:
            _prefix_bootstrap_state["session_date"] = local_date_key
            _prefix_bootstrap_state["attempts"] = {}
            _prefix_bootstrap_state["failures"] = {}
            _prefix_bootstrap_state["last_attempt_at"] = None
        attempts = _prefix_bootstrap_state.setdefault("attempts", {})
        last_attempt_at = _prefix_bootstrap_state.get("last_attempt_at")
        # At most five bootstrap dispatch starts per minute across the entire
        # watchlist. The shared FYERS limiter remains the final quota guard.
        if (last_attempt_at is not None
                and now_monotonic - float(last_attempt_at) < 12.0):
            return {"status": "COOLDOWN", "symbol": None,
                    "pending_symbols": pending,
                    "retry_after_seconds": round(12.0 - (now_monotonic - float(last_attempt_at)), 1),
                    "entry_authorized": False, "live_orders_enabled": False}
        failures = _prefix_bootstrap_state.setdefault("failures", {})
        candidate = next((
            symbol for symbol in pending
            if symbol not in attempts or now_monotonic - attempts[symbol] >=
            _prefix_bootstrap_retry_delay(failures.get(symbol, 0))
        ), None)
        if candidate is None:
            return {"status": "COOLDOWN", "symbol": None,
                    "pending_symbols": pending,
                    "valid_symbols": len(symbols) - len(pending),
                    "expected_symbols": len(symbols),
                    "entry_authorized": False, "live_orders_enabled": False}
        attempts[candidate] = now_monotonic
        _prefix_bootstrap_state["last_attempt_at"] = now_monotonic

    try:
        # fetch_history also attempts to populate this cache as a side effect.
        # Verify the accepted count explicitly: a successful REST response may
        # contain no completed same-session bars (especially around the open).
        from services.fyers_data_socket import (
            record_history_bootstrap, history_bootstrap_snapshot,
        )
        # Keep the last validated bootstrap while the provider refresh runs.
        # record_history_bootstrap publishes the new validated rows atomically;
        # failed/empty responses leave the prior data intact and still subject
        # to the normal completed-bar freshness gate.
        provider_rows = fetch_history(
            candidate, "5", 1, end_date=local_date,
            use_cache=False, budget_wait_seconds=1.5,
        )
        accepted_bootstrap_bars = record_history_bootstrap(
            candidate, 5, provider_rows, replace_existing=True
        )
        if accepted_bootstrap_bars < 1:
            with _prefix_bootstrap_lock:
                failures = _prefix_bootstrap_state.setdefault("failures", {})
                failures[candidate] = min(8, int(failures.get(candidate, 0)) + 1)
            return {
                "status": "WAITING_FOR_COMPLETED_HISTORY",
                "symbol": candidate,
                "refresh_kind": "SESSION_PREFIX" if candidate in missing_prefix else "FRESH_5M_TAIL",
                "provider_rows_received": len(provider_rows) if isinstance(provider_rows, (list, tuple)) else 0,
                "bootstrap_bars_accepted": accepted_bootstrap_bars,
                "pending_symbols": pending,
                "entry_authorized": False,
                "live_orders_enabled": False,
            }
        if candidate in missing_prefix:
            # The strategy adapter reads the same one-day provider cache and
            # records the authoritative 09:15 prefix result.
            fetch_strategy_history(
                candidate, "5", 1, now=moment,
                budget_wait_seconds=1.5, require_session_prefix=True,
                force_history_refresh=False, refresh_incomplete_prefix=False,
            )
            refresh_kind = "SESSION_PREFIX"
        else:
            refresh_kind = "FRESH_5M_TAIL"
    except Exception as exc:
        with _prefix_bootstrap_lock:
            failures = _prefix_bootstrap_state.setdefault("failures", {})
            failures[candidate] = min(8, int(failures.get(candidate, 0)) + 1)
        _logger.warning("5m history bootstrap unavailable for %s: %s",
                        candidate, str(exc)[:180])
        return {"status": "RETRY_LATER", "symbol": candidate,
                "refresh_kind": "SESSION_PREFIX" if candidate in missing_prefix else "FRESH_5M_TAIL",
                "error": type(exc).__name__, "pending_symbols": pending,
                "entry_authorized": False, "live_orders_enabled": False}

    refreshed = session_prefix_diagnostics(local_date_key)
    current = next((row for row in refreshed
                    if row.get("symbol") == candidate and row.get("resolution") == "5"), None)
    prefix_valid = bool(current and current.get("status") == "VALID")
    tail_snapshot = history_bootstrap_snapshot(candidate, 5) if candidate in missing_tail else {}
    tail_age = tail_snapshot.get("latest_completed_age_seconds")
    tail_fresh = (
        isinstance(tail_age, (int, float)) and not isinstance(tail_age, bool)
        and 0 <= tail_age <= 360
    ) if candidate in missing_tail else True
    if refresh_kind == "SESSION_PREFIX":
        status = "VALID" if prefix_valid and tail_fresh else (
            "WAITING_FOR_FRESH_HISTORY" if prefix_valid else "INCOMPLETE"
        )
        attempt_succeeded = prefix_valid and tail_fresh
    else:
        status = "HISTORY_REFRESHED" if tail_fresh else "WAITING_FOR_FRESH_HISTORY"
        attempt_succeeded = tail_fresh
    with _prefix_bootstrap_lock:
        failures = _prefix_bootstrap_state.setdefault("failures", {})
        if attempt_succeeded:
            failures.pop(candidate, None)
        else:
            failures[candidate] = min(8, int(failures.get(candidate, 0)) + 1)
    return {
        "status": status, "symbol": candidate, "refresh_kind": refresh_kind,
        "diagnostic": current,
        "history_tail_age_seconds": tail_age,
        "valid_symbols": sum(1 for row in refreshed
                             if row.get("resolution") == "5" and row.get("status") == "VALID"),
        "expected_symbols": len(symbols), "pending_symbols": pending,
        "entry_authorized": False, "live_orders_enabled": False,
    }


def _check_market_data_readiness():
    """Fail closed until FYERS, the official master and live breadth feed are ready."""
    global _last_readiness_master_check_epoch, _last_readiness_master_result
    from services.fyers_connection import fyers_status
    from services.fyers_data_socket import snapshot as socket_snapshot
    from services.candle_history_bootstrap import snapshot as candle_history_snapshot
    from services.market_data import WATCHLIST
    from services.scanner import load_instrument_tick_sizes
    connection = fyers_status()
    if not connection.get("connected"):
        return {"status": "WAITING_FOR_FYERS", "reason": "FYERS read-only authorization is not connected.", "entry_authorized": False, "live_orders_enabled": False}
    feed = socket_snapshot()
    if feed.get("reconnect_gap_detected"):
        return {"status": "WAITING_FOR_RECONNECT_GAP_RECOVERY",
                "reason": "FYERS reconnected after a data gap. Live candles remain blocked until a fresh feed generation is initialized.",
                "reconnect_gap_detected": True, "entry_authorized": False, "live_orders_enabled": False}
    if not feed.get("connected") or feed.get("recovery_required"):
        return {"status": "WAITING_FOR_SOCKET", "reason": "FYERS market-data socket is connecting or recovering.", "entry_authorized": False, "live_orders_enabled": False}
    candle_history = candle_history_snapshot()
    if candle_history.get("status") != "COMPLETE":
        return {
            "status": "WAITING_FOR_CANDLE_HISTORY_BOOTSTRAP",
            "reason": "Initial FYERS 1m, 5m and 15m history is still loading or retrying; strategy scans and paper entries remain blocked.",
            "candle_history_bootstrap": candle_history,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    from routers.api import data_feed_quality
    quality = data_feed_quality()
    # Bootstrap the official 09:15 5m history prefix before applying the
    # scanner-ready gate. The diagnostic endpoint remains read-only; this
    # bounded preflight runs only in the scanner worker after live-feed proof.
    feed_diagnostics = quality.get("feed_diagnostics") if isinstance(quality.get("feed_diagnostics"), dict) else {}
    prefix_diagnostics = feed_diagnostics.get("strategy_session_prefix") if isinstance(feed_diagnostics.get("strategy_session_prefix"), dict) else {}
    prefix_status = str(prefix_diagnostics.get("status") or "NOT_OBSERVED").upper()
    if (quality.get("fresh_check_status") == "VALID"
            and quality.get("live_feed_status") == "HEALTHY"
            and (quality.get("scanner_feed_status") != "VALID" or prefix_status != "VALID")):
        bootstrap = _bootstrap_one_session_prefix(quality)
        if bootstrap.get("status") not in {"WAITING_FOR_LIVE_FEED", "COOLDOWN", "COMPLETE"}:
            quality = data_feed_quality()
    quality_readiness = _data_quality_readiness(quality)
    if quality_readiness.get("status") != "READY":
        return quality_readiness
    health = feed.get("symbol_health") or {}
    fresh = sum(1 for symbol in WATCHLIST.values() if (health.get(symbol) or {}).get("quote_fresh"))
    required = len(WATCHLIST)
    if fresh < required:
        return {"status": "WAITING_FOR_LIVE_QUOTES", "reason": f"Waiting for fresh FYERS ticks: {fresh}/{len(WATCHLIST)}; at least {required} are required.", "fresh_symbols": fresh, "required_fresh_symbols": required, "entry_authorized": False, "live_orders_enabled": False}
    from monitoring.market_data_audit import audit_socket_feed
    feed_integrity = audit_socket_feed(
        feed, expected_symbols=list(WATCHLIST.values()),
        required_trade_symbols=list(WATCHLIST.values()),
        required_15m_symbols=list(WATCHLIST.values()),
        now_epoch=time.time(), require_1m_continuity=True,
    )
    if feed_integrity.get("status") != "VALID":
        return {"status": "WAITING_FOR_LIVE_CANDLE_INTEGRITY",
                "reason": "Live 1m continuity, locally derived 5m/15m coverage, or socket queue health is not valid.",
                "feed_integrity": feed_integrity, "entry_authorized": False, "live_orders_enabled": False}
    now = time.time()
    if _last_readiness_master_result is None or now - _last_readiness_master_check_epoch >= 30:
        _last_readiness_master_result = load_instrument_tick_sizes()
        _last_readiness_master_check_epoch = now
    master = _last_readiness_master_result
    if not master.get("valid"):
        return {"status": "WAITING_FOR_INSTRUMENT_MASTER", "reason": master.get("detail") or master.get("reason") or "Official FYERS instrument master is not valid.", "entry_authorized": False, "live_orders_enabled": False}
    return {"status": "READY", "reason": "FYERS connected, live breadth feed fresh, and instrument master validated.", "fresh_symbols": fresh, "required_fresh_symbols": required, "entry_authorized": False, "live_orders_enabled": False}

def _run():
    global _startup_scan_pending
    try:
        persisted = _load_budget()
        today = datetime.now(_ist).date().isoformat()
        count = int(persisted.get(_BUDGET_KEYS[1], "0")) if persisted.get(_BUDGET_KEYS[0]) == today else 0
        last_epoch = float(persisted.get(_BUDGET_KEYS[2], "0")) if persisted.get(_BUDGET_KEYS[0]) == today else 0.0
        quota_paused = persisted.get(_BUDGET_KEYS[3], "0") == "1" if persisted.get(_BUDGET_KEYS[0]) == today else False
        _set(scan_date=today, scans_today=count, quota_paused_date=today if quota_paused else None)
        last_scan_monotonic = time.monotonic() - max(0.0, time.time() - last_epoch) if last_epoch else 0.0
    except Exception:
        _logger.exception("Could not restore automatic scanner daily budget; failing closed for this process.")
        _set(last_status="ERROR", last_reason="Daily scan budget could not be restored from local database.")
        return
    while not _stop.is_set():
        _set(last_heartbeat_at=datetime.now(timezone.utc).isoformat())
        try:
            now = datetime.now(_ist)
            date_key = now.date().isoformat()
            state = snapshot()
            if state.get("scan_date") != date_key:
                _set(scan_date=date_key, scans_today=0, quota_paused_date=None)
                _save_budget(date_key, 0, 0)
                last_scan_monotonic = 0.0
                state = snapshot()

            from services.session_guard import session_policy, is_nse_trading_day
            from services.exchange_calendar import load_nse_holidays
            calendar = load_nse_holidays()
            # Finalize the day's evidence automatically after the regular NSE
            # close. This records an explicit insufficient-evidence result if
            # the app was offline or no valid scan cycles were collected.
            if (calendar.get("available")
                    and is_nse_trading_day(now.date(), calendar.get("holidays", []))
                    and (now.hour, now.minute) >= (15, 35)):
                from monitoring.paper_session_evidence import finalize_paper_session
                finalize_paper_session(
                    date_key,
                    exchange_session_verified=bool(calendar.get("available")),
                )
            policy = session_policy(now)
            trading_day = bool(
                calendar.get("available")
                and is_nse_trading_day(now.date(), calendar.get("holidays", []))
            )
            # Research remains active throughout regular NSE hours. The strategy
            # API downgrades all off-window setups to WATCHLIST_ONLY.
            session_live = ((now.hour, now.minute) >= (9, 15)
                            and (now.hour, now.minute) < (15, 30))
            eligible = trading_day and session_live
            if not calendar.get("available"):
                _set(
                    next_scan_at=None,
                    last_status="WAITING_FOR_MARKET_SESSION",
                    last_reason="Waiting for the NSE exchange calendar to be available; no scan or paper entry will run until the session is verified.",
                )
            elif not trading_day:
                _set(
                    next_scan_at=None,
                    last_status="WAITING_FOR_MARKET_SESSION",
                    last_reason="Today is not a verified NSE trading day. Automatic scans and new paper entries are paused.",
                )
            elif not eligible:
                activity = policy.get("activity", "OUTSIDE_REGULAR_SESSION")
                _set(
                    next_scan_at=None,
                    last_status="WAITING_FOR_MARKET_SESSION",
                    last_reason=f"Outside regular NSE research session ({activity}). Research and paper-entry checks are paused until the next session.",
                )
            elif state.get("quota_paused_date") == date_key:
                _set(next_scan_at=None, last_status="PAUSED_FYERS_QUOTA")
            elif int(state.get("scans_today", 0)) >= _MAX_SCANS_PER_SESSION:
                _set(next_scan_at=None, last_status="DAILY_SCAN_LIMIT_REACHED")
            else:
                readiness = _check_market_data_readiness()
                _set(data_readiness=readiness)
                if readiness.get("status") != "READY":
                    _set(next_scan_at=None, last_status="WAITING_FOR_MARKET_DATA", last_reason=readiness.get("reason", "Waiting for required market data."))
                elif _startup_scan_pending or time.monotonic() - last_scan_monotonic >= _INTERVAL:
                    if _stop.is_set():
                        break
                    _set(last_status="SCANNING", next_scan_at=None, last_reason="Market data is ready. Starting the automatic strategy scan.")
                    update_scan_progress("STARTING", "Readiness checks passed; initializing automatic strategy scan.")
                    # Measure the five-minute cadence from scan start, not
                    # completion, so a quota-paced full-universe scan does not
                    # silently add its runtime to the next interval.
                    last_scan_monotonic = time.monotonic()
                    if not acquire_scan_slot():
                        _set(last_status="SCAN_ALREADY_RUNNING",
                             last_reason="Another manual or automatic scanner cycle is already running; this cycle was skipped.")
                    else:
                        try:
                            _run_scan()
                        finally:
                            release_scan_slot()
                            _startup_scan_pending = False
                        new_count = int(snapshot().get("scans_today", 0)) + 1
                        _set(scans_today=new_count, startup_scan_pending=False)
                        _save_budget(date_key, new_count, time.time(), snapshot().get("quota_paused_date") == date_key)
                else:
                    remaining = max(1, int(_INTERVAL - (time.monotonic() - last_scan_monotonic)))
                    _set(next_scan_at=(now.timestamp() + remaining))
        except Exception:
            update_scan_progress("ERROR", "Automatic scan failed. Check the local application log for the exception.")
            _set(last_status="ERROR", last_reason="Automatic research scan failed; see local application logs.",
                 entry_authorized=False, live_orders_enabled=False)
            _logger.exception("Automatic research scanner cycle failed")
        _stop.wait(5)


def start_research_scanner():
    global _thread
    with _lifecycle_lock:
        if _thread and _thread.is_alive():
            return snapshot()
        _stop.clear()
        _set(worker_started_at=datetime.now(timezone.utc).isoformat())
        _thread = threading.Thread(target=_run, name="TradingPartnerResearchScanner", daemon=True)
        _thread.start()
        return snapshot()


def stop_research_scanner():
    _stop.set()
    with _lifecycle_lock:
        thread = _thread
    if thread and thread.is_alive():
        thread.join(timeout=3)
    return snapshot()
