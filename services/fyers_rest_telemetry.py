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
        "note": "Cache hits count avoided history REST calls; counters reset when the app process restarts.",
    }
