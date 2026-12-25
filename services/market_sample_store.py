"""Local-only, append-only market-data samples for scanner research.

This store is deliberately best-effort: capture failures never interrupt scanning,
history retrieval, validation, or paper-only execution. Do not commit captured data.
"""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo
import threading

_LOCK = threading.RLock()
_SEEN_IDS = {}
_DEFAULT_ROOT = Path("data") / "market_samples"
_IST = ZoneInfo("Asia/Kolkata")


def _root() -> Path:
    configured = os.getenv("TRADINGPARTNER_SAMPLE_DIR", "").strip()
    return Path(configured).expanduser() if configured else _DEFAULT_ROOT


def _json_value(value):
    """Convert common timestamp/container values without accepting NaN/Infinity."""
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("sample timestamps must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("non-finite sample number")
        return value
    # Decimal and other numeric-like values are preserved exactly as strings,
    # but non-finite Decimal values must not be hidden inside JSON strings.
    if hasattr(value, "as_tuple"):
        is_finite = getattr(value, "is_finite", None)
        if callable(is_finite) and not is_finite():
            raise ValueError("non-finite sample number")
        return str(value)
    raise TypeError(f"unsupported sample value: {type(value).__name__}")


def _write_sample(kind: str, payload: dict, *, observed_at=None) -> dict:
    if kind not in {"history", "scans"}:
        raise ValueError("sample kind must be history or scans")
    if not isinstance(payload, dict):
        raise TypeError("sample payload must be a dictionary")
    observed = observed_at or datetime.now(timezone.utc)
    if not isinstance(observed, datetime) or observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")
    clean_payload = _json_value(payload)
    # Stable content hash makes retries idempotent. Scan callers include a
    # scan_started_at value so two genuinely separate scans remain distinct.
    identity_payload = dict(clean_payload)
    if kind == "history":
        # Source/cache provenance can differ while the underlying candle sample
        # is identical. Store that candle set once per day, retaining first source.
        identity_payload.pop("source", None)
        identity_payload.pop("requested_days", None)
    canonical = json.dumps(identity_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    sample_id = sha256((kind + "\n" + canonical).encode("utf-8")).hexdigest()
    captured_at = observed.astimezone(timezone.utc).isoformat()
    day = observed.astimezone(_IST).date().isoformat()
    path = _root() / kind / f"{day}.jsonl"
    record = {
        "schema_version": 1,
        "sample_id": sample_id,
        "kind": kind,
        "captured_at": captured_at,
        "payload": clean_payload,
    }
    encoded = (json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    try:
        with _LOCK:
            path.parent.mkdir(parents=True, exist_ok=True)
            existing_ids = _SEEN_IDS.get(path)
            if existing_ids is None:
                existing_ids = set()
                if path.exists():
                    with path.open("r", encoding="utf-8") as stream:
                        for line in stream:
                            try:
                                existing_ids.add(json.loads(line).get("sample_id"))
                            except (json.JSONDecodeError, AttributeError):
                                # Preserve malformed prior evidence; never rewrite it.
                                continue
                _SEEN_IDS[path] = existing_ids
            if sample_id in existing_ids:
                return {"stored": False, "duplicate": True, "sample_id": sample_id, "path": str(path)}
            # Append one complete record; the in-process lock prevents
            # duplicate writes from concurrent scanner history workers.
            with path.open("ab") as stream:
                stream.write(encoded)
                stream.flush()
            existing_ids.add(sample_id)
        return {"stored": True, "duplicate": False, "sample_id": sample_id, "path": str(path)}
    except OSError as exc:
        return {"stored": False, "duplicate": False, "sample_id": sample_id,
                "path": str(path), "error": type(exc).__name__}


def capture_history_sample(symbol: str, resolution: str, candles: list[dict], *,
                           source: str, requested_days: int | None = None,
                           observed_at: datetime | None = None) -> dict:
    """Store one validated history snapshot; identical snapshots are written once."""
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("symbol is required")
    if resolution not in {"1", "5", "15", "D"}:
        raise ValueError("unsupported history resolution")
    if not isinstance(candles, list) or not candles:
        return {"stored": False, "duplicate": False, "reason": "EMPTY_CANDLES"}
    try:
        return _write_sample("history", {
            "symbol": symbol.strip().upper(),
            "resolution": resolution,
            "source": str(source),
            "requested_days": requested_days,
            "candles": candles,
        }, observed_at=observed_at)
    except Exception as exc:
        return {"stored": False, "duplicate": False, "error": type(exc).__name__}


def capture_scan_sample(snapshot: dict, *, observed_at: datetime | None = None) -> dict:
    """Store a curated scan input/output snapshot once by content hash."""
    try:
        return _write_sample("scans", snapshot, observed_at=observed_at)
    except Exception as exc:
        return {"stored": False, "duplicate": False, "error": type(exc).__name__}
