"""Automatic daily paper-session evidence aggregation.

Stores only operational counters and health diagnostics. It never stores FYERS
credentials, raw authentication responses, or authorizes paper/live entries.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from core.database import connect
from core.journal import append_event_in_transaction


def _nonnegative_int(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError):
        return 0
    return max(0, result)


def _session_key(session_date: str) -> str:
    parsed = datetime.strptime(session_date, "%Y-%m-%d").date()
    return f"paper_session_evidence:{parsed.isoformat()}"


def record_scan_cycle(session_date: str, cycle: dict) -> dict:
    """Aggregate one completed scanner cycle atomically into the daily record."""
    key = _session_key(session_date)
    feed = cycle.get("feed_audit") if isinstance(cycle.get("feed_audit"), dict) else {}
    cadence = cycle.get("scan_cadence_audit") if isinstance(cycle.get("scan_cadence_audit"), dict) else {}
    now = datetime.now(timezone.utc).isoformat()
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute("SELECT value FROM app_state WHERE key=?", (key,)).fetchone()
            current = json.loads(row["value"]) if row else {
                "session_date": session_date, "cycles": 0, "valid_feed_cycles": 0,
                "degraded_feed_cycles": 0, "missed_scan_cycles": 0,
                "signals": 0, "paper_entries_opened": 0, "paper_entries_rejected": 0,
                "signal_opportunity_cycles": {"zero": 0, "one": 0, "two_or_more": 0},
                "paper_entry_cycles": {"zero": 0, "one": 0, "two": 0},
                "max_signals_in_cycle": 0, "max_paper_entries_in_cycle": 0,
                "finalized": False, "first_cycle_at": now,
            }
            if current.get("finalized"):
                raise ValueError("PAPER_SESSION_EVIDENCE_ALREADY_FINALIZED")
            current["cycles"] = _nonnegative_int(current.get("cycles")) + 1
            if feed.get("status") == "VALID":
                current["valid_feed_cycles"] = _nonnegative_int(current.get("valid_feed_cycles")) + 1
            else:
                current["degraded_feed_cycles"] = _nonnegative_int(current.get("degraded_feed_cycles")) + 1
            current["missed_scan_cycles"] = _nonnegative_int(current.get("missed_scan_cycles")) + _nonnegative_int(cadence.get("missed_cycles"))
            current["signals"] = _nonnegative_int(current.get("signals")) + _nonnegative_int(cycle.get("signal_count"))
            current["paper_entries_opened"] = _nonnegative_int(current.get("paper_entries_opened")) + _nonnegative_int(cycle.get("paper_entries_opened"))
            current["paper_entries_rejected"] = _nonnegative_int(current.get("paper_entries_rejected")) + _nonnegative_int(cycle.get("paper_entries_rejected"))
            signal_count = _nonnegative_int(cycle.get("signal_count"))
            opened_count = _nonnegative_int(cycle.get("paper_entries_opened"))
            signal_bucket = "zero" if signal_count == 0 else "one" if signal_count == 1 else "two_or_more"
            entry_bucket = "zero" if opened_count == 0 else "one" if opened_count == 1 else "two"
            signal_cycles = current.setdefault("signal_opportunity_cycles", {"zero": 0, "one": 0, "two_or_more": 0})
            entry_cycles = current.setdefault("paper_entry_cycles", {"zero": 0, "one": 0, "two": 0})
            signal_cycles[signal_bucket] = _nonnegative_int(signal_cycles.get(signal_bucket)) + 1
            entry_cycles[entry_bucket] = _nonnegative_int(entry_cycles.get(entry_bucket)) + 1
            current["max_signals_in_cycle"] = max(_nonnegative_int(current.get("max_signals_in_cycle")), signal_count)
            current["max_paper_entries_in_cycle"] = max(_nonnegative_int(current.get("max_paper_entries_in_cycle")), opened_count)
            current["last_cycle_at"] = now
            current["last_cycle_id"] = str(cycle.get("scan_cycle_id") or "")[:64]
            current["last_feed_status"] = str(feed.get("status") or "UNKNOWN")[:32]
            current["last_expected_symbols"] = _nonnegative_int(feed.get("expected_symbols"))
            current["last_fresh_quotes"] = _nonnegative_int(feed.get("fresh_quotes"))
            current["entry_authorized"] = False
            current["live_orders_enabled"] = False
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                       (key, json.dumps(current, sort_keys=True, separators=(",", ":"))))
            db.commit()
            return current
        except Exception:
            db.rollback()
            raise


def finalize_paper_session(session_date: str, *, exchange_session_verified: bool) -> dict:
    """Finalize once after close; missing cycles remain explicitly visible."""
    key = _session_key(session_date)
    now = datetime.now(timezone.utc).isoformat()
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            row = db.execute("SELECT value FROM app_state WHERE key=?", (key,)).fetchone()
            current = json.loads(row["value"]) if row else {
                "session_date": session_date, "cycles": 0, "valid_feed_cycles": 0,
                "degraded_feed_cycles": 0, "missed_scan_cycles": 0, "signals": 0,
                "paper_entries_opened": 0, "paper_entries_rejected": 0,
                "entry_authorized": False, "live_orders_enabled": False,
            }
            if current.get("finalized"):
                db.commit()
                return current
            cycles = _nonnegative_int(current.get("cycles"))
            valid = _nonnegative_int(current.get("valid_feed_cycles"))
            current.update({
                "finalized": True,
                "finalized_at": now,
                "exchange_session_verified": bool(exchange_session_verified),
                "session_evidence_status": (
                    "COLLECTED_REQUIRES_REVIEW" if exchange_session_verified and cycles > 0
                    else "INSUFFICIENT_SESSION_EVIDENCE"
                ),
                "feed_health_ratio": round(valid / cycles, 4) if cycles else None,
                "entry_authorized": False,
                "live_orders_enabled": False,
            })
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                       (key, json.dumps(current, sort_keys=True, separators=(",", ":"))))
            append_event_in_transaction(db, "PAPER_SESSION_EVIDENCE_FINALIZED", {
                "session_date": session_date,
                "session_evidence_status": current["session_evidence_status"],
                "cycles": cycles,
                "valid_feed_cycles": valid,
                "degraded_feed_cycles": _nonnegative_int(current.get("degraded_feed_cycles")),
                "missed_scan_cycles": _nonnegative_int(current.get("missed_scan_cycles")),
                "signals": _nonnegative_int(current.get("signals")),
                "paper_entries_opened": _nonnegative_int(current.get("paper_entries_opened")),
                "paper_entries_rejected": _nonnegative_int(current.get("paper_entries_rejected")),
                "signal_opportunity_cycles": current.get("signal_opportunity_cycles", {"zero": 0, "one": 0, "two_or_more": 0}),
                "paper_entry_cycles": current.get("paper_entry_cycles", {"zero": 0, "one": 0, "two": 0}),
                "max_signals_in_cycle": _nonnegative_int(current.get("max_signals_in_cycle")),
                "max_paper_entries_in_cycle": _nonnegative_int(current.get("max_paper_entries_in_cycle")),
                "exchange_session_verified": bool(exchange_session_verified),
                "entry_authorized": False,
                "live_orders_enabled": False,
            }, created_at=now)
            db.commit()
            return current
        except Exception:
            db.rollback()
            raise


def get_paper_session_evidence(session_date: str) -> dict | None:
    key = _session_key(session_date)
    with connect() as db:
        row = db.execute("SELECT value FROM app_state WHERE key=?", (key,)).fetchone()
    return json.loads(row["value"]) if row else None
