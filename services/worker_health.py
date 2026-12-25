"""Fail-closed process health evaluation for paper-trading background workers."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def _epoch(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.timestamp()
    except (TypeError, ValueError, OverflowError):
        return None


def evaluate_worker_health(
    guardian: dict[str, Any],
    scanner: dict[str, Any],
    *,
    now_epoch: float,
    stale_after_seconds: float = 30.0,
) -> dict[str, Any]:
    """Report degraded health when either safety-critical worker is stopped/stale."""
    checks = {
        "paper_guardian": {
            "alive": bool(guardian.get("thread_alive")),
            "heartbeat": _epoch(guardian.get("last_heartbeat_at")),
        },
        "research_scanner": {
            "alive": bool(scanner.get("worker_alive")),
            "heartbeat": _epoch(scanner.get("last_heartbeat_at")),
        },
    }
    failures = []
    for name, check in checks.items():
        heartbeat = check["heartbeat"]
        age = None if heartbeat is None else now_epoch - heartbeat
        healthy = (
            check["alive"]
            and age is not None
            and 0 <= age <= stale_after_seconds
        )
        check["heartbeat_age_seconds"] = round(age, 1) if age is not None else None
        check["healthy"] = healthy
        if not healthy:
            failures.append(
                f"{name} is {'stopped' if not check['alive'] else 'missing or stale'}"
            )
    return {
        "status": "ok" if not failures else "degraded",
        "paper_only": True,
        "live_orders_enabled": False,
        "workers": checks,
        "failures": failures,
        "stale_after_seconds": stale_after_seconds,
    }
