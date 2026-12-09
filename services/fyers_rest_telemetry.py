"""Process-local FYERS REST usage counters for the Overview dashboard."""
from __future__ import annotations
from collections import Counter
from datetime import datetime
from threading import Lock
from zoneinfo import ZoneInfo

_LOCK = Lock()
_COUNTS = Counter()
_IST = ZoneInfo("Asia/Kolkata")

def record_request(category: str) -> None:
    with _LOCK:
        _COUNTS["requests"] += 1
        _COUNTS[f"{category}_requests"] += 1

def record_cache_hit(category: str) -> None:
    with _LOCK:
        _COUNTS["cache_hits"] += 1
        _COUNTS[f"{category}_cache_hits"] += 1

def record_queue_wait(category: str, elapsed_seconds: float, status: str) -> None:
    elapsed_ms = max(0.0, float(elapsed_seconds)) * 1000.0
    with _LOCK:
        _COUNTS[f"{category}_queue_wait_count"] += 1
        _COUNTS[f"{category}_queue_wait_ms_total"] += elapsed_ms
        _COUNTS[f"{category}_queue_wait_ms_max"] = max(
            float(_COUNTS.get(f"{category}_queue_wait_ms_max", 0.0)), elapsed_ms
        )
        _COUNTS[f"{category}_queue_wait_ms_last"] = elapsed_ms
        if str(status).upper() != "ACQUIRED":
            _COUNTS[f"{category}_queue_wait_timeouts"] += 1


def record_provider_latency(category: str, elapsed_seconds: float) -> None:
    elapsed_ms = max(0.0, float(elapsed_seconds)) * 1000.0
    with _LOCK:
        _COUNTS[f"{category}_provider_ms_total"] += elapsed_ms
        _COUNTS[f"{category}_provider_ms_max"] = max(
            float(_COUNTS.get(f"{category}_provider_ms_max", 0.0)), elapsed_ms
        )
        _COUNTS[f"{category}_provider_ms_last"] = elapsed_ms


def snapshot() -> dict:
    with _LOCK:
        values = dict(_COUNTS)
    requests = int(values.get("requests", 0))
    avoided = int(values.get("cache_hits", 0))
    return {
        "period": "SINCE_APP_START",
        "date_ist": datetime.now(_IST).date().isoformat(),
        "rest_requests": requests,
        "history_requests": int(values.get("history_requests", 0)),
        "quotes_requests": int(values.get("quotes_requests", 0)),
        "depth_requests": int(values.get("depth_requests", 0)),
        "history_cache_hits": int(values.get("history_cache_hits", 0)),
        "cache_hits": avoided,
        "estimated_requests_avoided": avoided,
        "history_queue_wait_count": int(values.get("history_queue_wait_count", 0)),
        "history_queue_wait_ms_total": round(float(values.get("history_queue_wait_ms_total", 0.0)), 2),
        "history_queue_wait_ms_max": round(float(values.get("history_queue_wait_ms_max", 0.0)), 2),
        "history_queue_wait_ms_last": round(float(values.get("history_queue_wait_ms_last", 0.0)), 2),
        "history_queue_wait_timeouts": int(values.get("history_queue_wait_timeouts", 0)),
        "history_provider_ms_total": round(float(values.get("history_provider_ms_total", 0.0)), 2),
        "history_provider_ms_max": round(float(values.get("history_provider_ms_max", 0.0)), 2),
        "history_provider_ms_last": round(float(values.get("history_provider_ms_last", 0.0)), 2),
        "note": "Queue-wait and provider-latency counters are process-local milliseconds; counters reset when the app process restarts.",
    }
