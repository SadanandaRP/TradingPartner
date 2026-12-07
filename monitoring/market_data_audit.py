"""Auditable feed coverage and scanner-cadence diagnostics.

These checks are observational only. They never turn missing market data into
permission to trade and never claim an opportunity was missed without a signal.
"""
from __future__ import annotations

import math
from typing import Any


def audit_socket_feed(snapshot: dict, *, expected_symbols: list[str] | tuple[str, ...],
                      now_epoch: float, max_quote_age_seconds: float = 15.0,
                      max_5m_age_seconds: float = 600.0,
                      max_15m_age_seconds: float = 1200.0) -> dict:
    if not isinstance(snapshot, dict):
        snapshot = {}
    health = snapshot.get("symbol_health")
    if not isinstance(health, dict):
        health = {}
    expected = list(dict.fromkeys(str(s) for s in expected_symbols))
    if not expected:
        return {"status": "DEGRADED", "reason": "EMPTY_EXPECTED_UNIVERSE",
                "expected_symbols": 0, "fresh_quotes": 0, "stale_or_missing_quotes": [],
                "symbols_missing_5m": [], "symbols_missing_15m": []}
    stale_quotes = []
    missing_5m = []
    missing_15m = []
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
        frames = row.get("candles") if isinstance(row.get("candles"), dict) else {}
        five = frames.get("5m") if isinstance(frames.get("5m"), dict) else {}
        age5 = five.get("latest_completed_age_seconds")
        if (not isinstance(age5, (int, float)) or isinstance(age5, bool)
                or not math.isfinite(age5) or age5 < 0 or age5 > max_5m_age_seconds
                or five.get("completed_candles", 0) < 1):
            missing_5m.append(symbol)
        # India VIX is deliberately 5m-only in the socket recovery contract.
        if not symbol.endswith("INDIAVIX-INDEX"):
            fifteen = frames.get("15m") if isinstance(frames.get("15m"), dict) else {}
            age15 = fifteen.get("latest_completed_age_seconds")
            if (not isinstance(age15, (int, float)) or isinstance(age15, bool)
                    or not math.isfinite(age15) or age15 < 0 or age15 > max_15m_age_seconds
                    or fifteen.get("completed_candles", 0) < 1):
                missing_15m.append(symbol)
    fresh_count = len(expected) - len(stale_quotes)
    healthy = (snapshot.get("connected") is True and snapshot.get("recovery_required") is not True
               and not stale_quotes and not missing_5m and not missing_15m)
    return {
        "status": "VALID" if healthy else "DEGRADED",
        "connected": snapshot.get("connected") is True,
        "recovery_required": snapshot.get("recovery_required") is True,
        "expected_symbols": len(expected),
        "fresh_quotes": fresh_count,
        "stale_or_missing_quotes": stale_quotes,
        "symbols_missing_5m": missing_5m,
        "symbols_missing_15m": missing_15m,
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
