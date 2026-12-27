"""Quota-aware automatic paper scanner. Creates simulated positions only after all entry gates pass."""
from __future__ import annotations

import logging
import threading
import time
import traceback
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
    "last_scan_performance": {},
    "last_scan_diagnostics": {},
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
    "last_scan_error": None,
}
_INTERVAL = 300
_MAX_SCANS_PER_SESSION = 75
_last_scan_completed_epoch = None
_last_readiness_master_check_epoch = 0.0
_last_readiness_master_result = None
_startup_scan_pending = True
# Legacy retry-delay calculation retained for diagnostics; scanner-side history
# bootstrap has been removed and historical requests belong to app startup.
def _prefix_bootstrap_retry_delay(failure_count: int) -> float:
    """Legacy diagnostic backoff calculation; no longer dispatches scanner REST."""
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
    """Merge final decisions with complete per-symbol stage diagnostics."""
    def roster_key(value):
        key = str(value or "").strip().upper()
        if key.startswith("NSE:") and key.endswith("-EQ"):
            return key[4:-3]
        return key

    rows = result.get("signals") or []
    decisions_by_symbol = {
        roster_key(row.get("symbol")): dict(row)
        for row in rows if isinstance(row, dict) and row.get("symbol")
    }
    diagnostics = result.get("symbol_diagnostics") or {}
    for symbol, diagnostic in diagnostics.items():
        if not isinstance(diagnostic, dict):
            continue
        key = roster_key(symbol)
        existing = decisions_by_symbol.get(key, {})
        outcome = diagnostic.get("outcome") or {}
        merged = {**outcome, **existing}
        merged["symbol"] = existing.get("symbol") or str(symbol)
        merged["diagnostics"] = diagnostic
        # Promote execution details onto the decision row for downstream consumers.
        paper_entry = diagnostic.get("paper_entry") or existing.get("paper_entry")
        if isinstance(paper_entry, dict):
            merged["paper_entry"] = dict(paper_entry)
        decisions_by_symbol[key] = merged
    coverage = result.get("scan_coverage") or {}
    requested_symbols = list(coverage.get("requested_symbols") or [])
    skip_reasons = coverage.get("symbol_skip_reasons") or {}

    # Coverage payloads from older/partial scan paths may omit requested_symbols.
    # When a universe size is known, reconstruct the full configured roster;
    # sparse skip-reason keys must not silently truncate the symbol ledger.
    if not requested_symbols and result.get("universe_requested"):
        try:
            from services.market_data import WATCHLIST
            requested_symbols = list(WATCHLIST)
        except Exception:
            requested_symbols = []
    if not requested_symbols:
        requested_symbols = list(skip_reasons)

    for symbol in requested_symbols:
        key = roster_key(symbol)
        if key not in decisions_by_symbol:
            reason = skip_reasons.get(symbol) or skip_reasons.get(key) or skip_reasons.get(str(symbol))
            decisions_by_symbol[key] = {
                "symbol": str(symbol),
                "status": "SKIPPED" if reason else "DIAGNOSTIC_ONLY",
                "reason": reason or "NO_PER_SYMBOL_OUTCOME_RETURNED_BY_SCAN",
                "source": "SCANNER_COVERAGE_DIAGNOSTIC",
                "diagnostics": diagnostics.get(symbol) or diagnostics.get(key),
                "entry_authorized": False, "live_orders_enabled": False,
            }
    return list(decisions_by_symbol.values())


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
    expected_feed_symbols = list(WATCHLIST.values()) + [
        "NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"
    ]
    try:
        from services.fyers_data_socket import snapshot as socket_snapshot
        feed_snapshot = socket_snapshot()
    except Exception:
        feed_snapshot = {}
    # Keep transport/quote evidence socket-owned, but obtain all candle
    # coverage/provenance independently from the canonical read-only store.
    try:
        from services.candle_store import diagnostics as candle_store_diagnostics
        feed_snapshot["candle_store"] = candle_store_diagnostics(
            expected_symbols=expected_feed_symbols, now_epoch=time.time(),
        )
    except Exception:
        feed_snapshot["candle_store"] = {
            "status": "DEGRADED", "worker_alive": False,
            "per_symbol": {}, "read_only": True,
        }
    feed_audit = audit_socket_feed(
        feed_snapshot, expected_symbols=expected_feed_symbols,
        required_15m_symbols=list(WATCHLIST.values()) + ["NSE:NIFTY50-INDEX"],
        required_trade_symbols=list(WATCHLIST.values()),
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
            "scanner_outcomes": [{"symbol": row.get("symbol"), "side": row.get("side"),
                "status": row.get("status"), "reason": row.get("reason"),
                "trigger_bar_timestamp": row.get("trigger_bar_timestamp"),
                "scan_observed_bar_timestamp": row.get("scan_observed_bar_timestamp"),
                "paper_entry": row.get("paper_entry"),
                "diagnostics": row.get("diagnostics")}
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
        reason = "No setup passed its own final entry conditions in this cycle; each symbol is evaluated independently."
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
        last_scan_performance=result.get("scan_performance") or {},
        last_scan_diagnostics=result.get("symbol_diagnostics") or {},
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
        last_paper_opened_symbols=[row.get("symbol") for row in opened if row.get("symbol")],
        last_paper_rejected_symbols=[row.get("symbol") for row in rejected if row.get("symbol")],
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
    """Use only the canonical overall and scanner feed-quality statuses."""
    overall_status = str(quality.get("status") or "UNKNOWN").upper()
    scanner_status = str(quality.get("scanner_feed_status") or "UNKNOWN").upper()
    preparation = quality.get("data_preparation") or {}
    no_symbols_ready = (
        str(preparation.get("status") or "").upper() == "DEGRADED"
        and int(preparation.get("symbols_prepared") or 0) == 0
        and not preparation.get("symbols_ready")
    )
    # Overall status may be DEGRADED solely because no symbol has passed its
    # independent preparation stages yet. Do not deadlock the scanner: it is
    # the existing scanner preparation pass that populates those outcomes.
    # Global transport must still be valid; candidate admission remains per-symbol.
    transport_ok = (
        quality.get("transport_connected") is True
        and quality.get("recovery_required") is not True
        and quality.get("reconnect_gap_detected") is not True
    )
    if scanner_status != "VALID" or not transport_ok or (
        overall_status not in {"HEALTHY", "VALID"} and not no_symbols_ready
    ):
        return {
            "status": "WAITING_FOR_DATA_QUALITY",
            "reason": (
                "Global transport/feed checks must be valid; "
                f"current overall={overall_status}, scanner_feed={scanner_status}."
            ),
            "overall_status": overall_status,
            "scanner_feed_status": scanner_status,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    return {
        "status": "READY",
        "reason": "Data Feed Quality is valid. Scanner startup gate passed.",
        "overall_status": overall_status,
        "scanner_feed_status": scanner_status,
        "entry_authorized": False,
        "live_orders_enabled": False,
    }



def _check_market_data_readiness(*, now=None):
    """Use Data Feed Quality as the sole global scanner start gate.

    Startup history and instrument metadata remain independently observable.
    Each symbol is admitted only when its own required cached history and
    candidate-level checks are ready; one slow preload row must not pause the
    entire scanner or prevent other clean symbols from being evaluated.
    """
    try:
        # Runtime import avoids a module-import cycle with the API router.
        from routers.api import data_feed_quality
        quality = data_feed_quality()
    except Exception as exc:
        return {
            "status": "WAITING_FOR_DATA_QUALITY",
            "reason": "Data Feed Quality could not be evaluated; scanner remains paused.",
            "diagnostic_error": type(exc).__name__,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }

    readiness = _data_quality_readiness(quality if isinstance(quality, dict) else {})
    try:
        from services.scanner_history_preload import snapshot as history_preload_snapshot
        history_preload = history_preload_snapshot()
    except Exception as exc:
        history_preload = {
            "status": "UNAVAILABLE",
            "diagnostic_error": type(exc).__name__,
        }
    readiness["data_feed_quality"] = {
        "status": quality.get("status") if isinstance(quality, dict) else "UNKNOWN",
        "scanner_feed_status": quality.get("scanner_feed_status") if isinstance(quality, dict) else "UNKNOWN",
        "reason": quality.get("scanner_feed_reason") if isinstance(quality, dict) else None,
    }
    readiness["history_preload"] = history_preload
    readiness["history_preload_is_global_gate"] = False
    readiness["symbol_history_policy"] = "PER_SYMBOL_READINESS"
    readiness["entry_authorized"] = False
    readiness["live_orders_enabled"] = False
    return readiness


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
            calendar_available = bool(calendar.get("available"))
            # Research scheduling may use weekdays when the holiday feed is
            # unavailable. The final paper broker still requires a verified
            # NSE calendar before it can commit any simulated entry.
            trading_day = (
                is_nse_trading_day(now.date(), calendar.get("holidays", []))
                if calendar_available else now.weekday() < 5
            )
            # Research remains active throughout regular NSE hours. The strategy
            # API downgrades all off-window setups to WATCHLIST_ONLY.
            session_live = ((now.hour, now.minute) >= (9, 15)
                            and (now.hour, now.minute) < (15, 30))
            eligible = trading_day and session_live
            if not trading_day:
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
            elif (now.hour, now.minute) >= (9, 15) and (now.hour, now.minute) < (9, 20):
                # Keep full-universe strategy work off the opening candle warmup.
                # The socket and candle workers continue normally; scanner starts at 09:20.
                _set(next_scan_at=now.replace(hour=9, minute=20, second=0, microsecond=0).timestamp(),
                     last_status="WAITING_FOR_OPENING_WARMUP",
                     last_reason="Automatic full-universe scanning is deferred until 09:20 IST.")
            else:
                readiness = _check_market_data_readiness()
                _set(data_readiness=readiness)
                if readiness.get("status") != "READY":
                    _set(next_scan_at=None, last_status="WAITING_FOR_MARKET_DATA", last_reason=readiness.get("reason", "Waiting for required market data."))
                elif _startup_scan_pending or time.monotonic() - last_scan_monotonic >= _INTERVAL:
                    if _stop.is_set():
                        break
                    _set(last_status="SCANNING", last_scan_error=None, next_scan_at=None,
                         last_reason=("Starting research scan; NSE calendar unavailable, so paper entries remain fail-closed."
                                      if not calendar_available else "Starting automatic strategy scan."))
                    update_scan_progress("STARTING", "Starting research scan; per-symbol data availability determines candidate eligibility.")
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
        except Exception as exc:
            # Retain failure details for the Strategy Scanner diagnostics panel.
            progress = snapshot().get("scan_progress") or {}
            failure = {
                "timestamp": datetime.now(_ist).isoformat(),
                "stage": str(progress.get("stage") or "UNKNOWN"),
                "exception_type": type(exc).__name__,
                "message": str(exc)[:4000] or "(no exception message)",
                "traceback": traceback.format_exc()[-16000:],
            }
            update_scan_progress("ERROR", "{} failed: {}: {}".format(failure["stage"], failure["exception_type"], failure["message"]))
            _set(last_status="ERROR",
                 last_reason="Automatic research scan failed at {}: {}: {}".format(failure["stage"], failure["exception_type"], failure["message"]),
                 last_scan_error=failure, entry_authorized=False, live_orders_enabled=False)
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
        # A scan may be in the middle of a quota-paced, read-only FYERS cycle.
        # Give it a bounded opportunity to observe shutdown and release its
        # scan slot before the application evaluates remaining workers.
        thread.join(timeout=18.0)
    result = snapshot()
    result["worker_alive"] = bool(thread and thread.is_alive())
    return result
