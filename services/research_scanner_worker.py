"""Quota-aware automatic paper scanner. Creates simulated positions only after all entry gates pass."""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

_logger = logging.getLogger("tradingpartner.research_scanner")
_ist = ZoneInfo("Asia/Kolkata")
_stop = threading.Event()
_thread = None
_lock = threading.Lock()
_state = {
    "last_market_regime": None,
    "last_universe_ranked": 0,
    "last_universe_requested": 0,
    "last_audit_persisted": 0,
    "last_paper_entries_opened": 0,
    "last_paper_entries_rejected": 0,
    "last_paper_rejection_reasons": [],
    "enabled": True,
    "mode": "AUTOMATIC_PAPER_ONLY",
    "interval_seconds": 900,
    "last_scan_at": None,
    "next_scan_at": None,
    "last_status": "WAITING_FOR_MARKET_SESSION",
    "last_reason": "Automatic paper scans run every 15 minutes during eligible NSE sessions; failed entry gates block simulated fills.",
    "last_signals": [],
    "scans_today": 0,
    "scan_date": None,
    "quota_paused_date": None,
    "entry_authorized": False,
    "live_orders_enabled": False,
}
_INTERVAL = 900
_MAX_SCANS_PER_SESSION = 24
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


def snapshot() -> dict:
    with _lock:
        return {**_state, "last_signals": list(_state["last_signals"])}


def _set(**values):
    with _lock:
        _state.update(values)


def _run_scan():
    from routers.strategy import run_paper_strategy, _persist_research_scan_decisions
    from services.market_data import WATCHLIST
    execution = run_paper_strategy(",".join(WATCHLIST.keys()))
    result = execution.get("scan") or {}
    audit = _persist_research_scan_decisions(result) if result else {"persisted_decisions": 0}
    now = datetime.now(_ist)
    status = result.get("status", execution.get("status", "UNKNOWN"))
    reason = result.get("reason") or result.get("detail")
    signals = [row for row in (result.get("signals") or []) if row.get("status") == "SIGNAL"]
    rejected = execution.get("rejected") or []
    _set(last_scan_at=now.isoformat(), last_status=status, last_reason=reason,
        last_signals=signals, last_audit_persisted=audit.get("persisted_decisions", 0),
        last_market_regime=(result.get("market_regime") or {}).get("regime"),
        last_universe_ranked=result.get("universe_ranked", 0),
        last_universe_requested=result.get("universe_requested", 0),
        last_paper_entries_opened=len(execution.get("opened") or []),
        last_paper_entries_rejected=len(rejected),
        last_paper_rejection_reasons=[{"symbol": row.get("symbol"), "reason": row.get("reason")} for row in rejected[:10]],
        entry_authorized=False, live_orders_enabled=False)
    detail = str(reason or result.get("detail") or "")
    if "5,000 requests/day" in detail or "5000 requests/day" in detail or "limit of 5,000" in detail or "Standard plan limit" in detail:
        _set(quota_paused_date=now.date().isoformat(), last_reason="FYERS daily API quota exhausted; automatic scans paused for the rest of this NSE date.")
        _save_budget(now.date().isoformat(), int(snapshot().get("scans_today", 0)), time.time(), True)
        _logger.error("Automatic paper scanner paused for the day after FYERS quota exhaustion.")
    _logger.info("Automatic paper cycle completed status=%s signals=%s opened=%s rejected=%s audited=%s", status, len(signals), len(execution.get("opened") or []), len(rejected), audit.get("persisted_decisions", 0))

def _run():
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
            eligible = (
                calendar.get("available")
                and is_nse_trading_day(now.date(), calendar.get("holidays", []))
                and session_policy(now.astimezone(timezone.utc))["new_entries_allowed_by_clock"]
            )
            if not eligible:
                _set(next_scan_at=None, last_status="WAITING_FOR_MARKET_SESSION")
            elif state.get("quota_paused_date") == date_key:
                _set(next_scan_at=None, last_status="PAUSED_FYERS_QUOTA")
            elif int(state.get("scans_today", 0)) >= _MAX_SCANS_PER_SESSION:
                _set(next_scan_at=None, last_status="DAILY_SCAN_LIMIT_REACHED")
            elif time.monotonic() - last_scan_monotonic >= _INTERVAL:
                if _stop.is_set():
                    break
                last_scan_monotonic = time.monotonic()
                _set(last_status="SCANNING", last_reason="Fetching and validating FYERS research data.")
                _run_scan()
                new_count = int(snapshot().get("scans_today", 0)) + 1
                _set(scans_today=new_count)
                _save_budget(date_key, new_count, time.time(), snapshot().get("quota_paused_date") == date_key)
            else:
                remaining = max(1, int(_INTERVAL - (time.monotonic() - last_scan_monotonic)))
                _set(next_scan_at=(now.timestamp() + remaining))
        except Exception:
            _set(last_status="ERROR", last_reason="Automatic research scan failed; see local application logs.",
                 entry_authorized=False, live_orders_enabled=False)
            _logger.exception("Automatic research scanner cycle failed")
        _stop.wait(5)


def start_research_scanner():
    global _thread
    if _thread and _thread.is_alive():
        return
    _stop.clear()
    _thread = threading.Thread(target=_run, name="TradingPartnerResearchScanner", daemon=True)
    _thread.start()


def stop_research_scanner():
    _stop.set()
    if _thread and _thread.is_alive():
        _thread.join(timeout=3)
