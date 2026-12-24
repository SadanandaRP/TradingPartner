"""Scanner-facing candle evidence adapter backed only by the canonical Candle Store.

This module deliberately has no FYERS socket import and never reads transport,
quote, tick, lock, or in-memory candle state. Transport and candle construction
remain owned by the protected socket pipeline; this adapter validates only
detached, completed Candle Store rows.
"""
from __future__ import annotations

from datetime import datetime, timezone

from core.time_utils import IST, epoch_ist_date

_INDEX_SYMBOLS = ("NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX")


def _blocked(reason: str, *, store_bundle: dict, feed_generation=None) -> dict:
    return {
        "synchronized": False,
        "status": "BLOCKED",
        "reason": reason,
        "feed_generation": feed_generation,
        "candles_5m": list(store_bundle.get("5m") or []),
        "candles_15m": [],
        "store_status": store_bundle.get("store_status"),
        "store_revision": store_bundle.get("store_revision"),
        "entry_authorized": False,
        "live_orders_enabled": False,
        "evidence_source": "CANONICAL_CANDLE_STORE_ONLY",
    }


def strategy_candle_bundle(
    symbol: str,
    five_minute_history=None,
    *,
    now=None,
    include_volume_diagnostics: bool = True,
    store_bundle: dict | None = None,
) -> dict:
    """Build a generation-consistent scanner bundle from detached store rows.

    The legacy history argument is accepted but ignored. All candle inputs are
    read from the supplied Candle Store bundle (or one atomic store read).
    """
    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    now_epoch = observed_at.timestamp()
    session_date = observed_at.astimezone(IST).date()
    is_index = symbol in _INDEX_SYMBOLS
    is_vix = symbol == "NSE:INDIAVIX-INDEX"

    if store_bundle is None:
        from services.candle_store import read_bundle
        store_bundle = read_bundle(
            symbol, now_epoch=now_epoch, timeframes=(5, 15),
        )

    queue_depth = int(store_bundle.get("store_queue_depth") or 0)
    if (
        store_bundle.get("store_status") != "RUNNING"
        or store_bundle.get("store_worker_alive") is not True
        or queue_depth > 1024
        or store_bundle.get("overflow_latched") is True
        or store_bundle.get("store_last_error")
    ):
        reason = (
            "CANDLE_STORE_PUBLICATION_OVERFLOW"
            if store_bundle.get("overflow_latched") is True
            else "CANDLE_STORE_WRITER_ERROR"
            if store_bundle.get("store_last_error")
            else "CANDLE_STORE_BACKLOG_EXCESSIVE"
            if queue_depth > 1024
            else "CANDLE_STORE_NOT_RUNNING"
        )
        return _blocked(reason, store_bundle=store_bundle)

    generation_5m = int(store_bundle.get("5m_generation") or 0)
    generation_15m = int(store_bundle.get("15m_generation") or 0)
    if generation_5m <= 0:
        return _blocked(
            "CANDLE_STORE_HAS_NO_LIVE_5M_GENERATION",
            store_bundle=store_bundle,
            feed_generation=generation_5m,
        )
    if not is_vix and generation_15m != generation_5m:
        return _blocked(
            "CANDLE_STORE_TIMEFRAME_GENERATIONS_MISMATCH",
            store_bundle=store_bundle,
            feed_generation=generation_5m,
        )

    local_5m = list(store_bundle.get("5m") or [])
    local_15m = list(store_bundle.get("15m") or [])

    def eligible_current(rows, minutes):
        accepted = []
        for row in rows:
            try:
                stamp = int(row["timestamp"])
                if (
                    epoch_ist_date(stamp) != session_date
                    or stamp + minutes * 60 > now_epoch
                    or row.get("complete") is not True
                    or row.get("all_constituents_socket_observed") is not True
                    or int(row.get("ticks") or 0) <= 0
                ):
                    continue
                accepted.append(row)
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
        return sorted(accepted, key=lambda row: int(row["timestamp"]))

    canonical_5m = eligible_current(local_5m, 5)
    if not canonical_5m:
        return _blocked(
            "NO_VALIDATED_CANONICAL_CURRENT_SESSION_5M",
            store_bundle=store_bundle,
            feed_generation=generation_5m,
        )

    historical_5m = [
        row for row in local_5m
        if epoch_ist_date(row.get("timestamp")) < session_date
    ]
    historical_15m = [
        row for row in local_15m
        if epoch_ist_date(row.get("timestamp")) < session_date
    ]
    history_15m = [
        row for row in local_15m
        if row.get("store_ingest_source") == "FYERS_HISTORY_BOOTSTRAP"
    ]
    current_session_history_15m = [
        row for row in history_15m
        if epoch_ist_date(row.get("timestamp")) == session_date
    ]
    canonical_15m = eligible_current(local_15m, 15)
    # Indicator verification needs the same chronological history-plus-live
    # series used by the rolling worker. Keep current-session history here;
    # live socket-built rows replace history at matching timestamps.
    merged_15m = {int(row["timestamp"]): row for row in history_15m}
    merged_15m.update({int(row["timestamp"]): row for row in canonical_15m})
    combined_15m = [merged_15m[stamp] for stamp in sorted(merged_15m)]

    result = {
        "synchronized": True,
        "status": "SYNCED",
        "reason": None,
        "feed_generation": generation_5m,
        "store_revision": store_bundle.get("store_revision"),
        "canonical_5m_count": len(canonical_5m),
        "canonical_15m_count": len(canonical_15m),
        "historical_15m_count": len(historical_15m),
        "history_15m_count": len(history_15m),
        "current_session_history_15m_count": len(current_session_history_15m),
        "candles_5m": local_5m,
        "candles_15m": combined_15m,
        "source": "CANDLE_STORE_HISTORY_PLUS_CANONICAL_WEBSOCKET_CANDLES",
        "evidence_source": "CANONICAL_CANDLE_STORE_ONLY",
        "observed_at": observed_at.isoformat(),
        "live_orders_enabled": False,
        "entry_authorized": False,
    }

    if include_volume_diagnostics:
        latest_5m = canonical_5m[-1]
        volume_evidence = dict(
            latest_5m.get("volume_observation_diagnostic") or {}
        )
        try:
            cumulative_volume = int(volume_evidence.get("last_cumulative_volume"))
        except (TypeError, ValueError, OverflowError):
            cumulative_volume = None
        try:
            observation_stamp = int(volume_evidence.get("last_trade_timestamp"))
        except (TypeError, ValueError, OverflowError):
            observation_stamp = None
        bucket_stamp = int(latest_5m.get("timestamp") or 0)
        bucket_matches = (
            int(volume_evidence.get("bucket_timestamp") or 0) == bucket_stamp
        )
        bucket_volume_verified = bool(
            bucket_matches
            and latest_5m.get("volume_baseline_valid") is True
            and latest_5m.get("volume_integrity_invalidated") is not True
        )
        observation_in_bucket = bool(
            observation_stamp is not None
            and bucket_stamp <= observation_stamp < bucket_stamp + 300
        )
        session_counter_valid = bool(
            volume_evidence.get("session_cumulative_volume_valid") is True
        )
        session_volume_valid = bool(
            not is_index
            and bucket_volume_verified
            and observation_in_bucket
            and session_counter_valid
            and cumulative_volume is not None
            and cumulative_volume > 0
        )
        volume_reason = (
            "NOT_APPLICABLE_INDEX"
            if is_index
            else str(
                volume_evidence.get("session_cumulative_volume_reason")
                or latest_5m.get("volume_baseline_reason")
                or (
                    "SESSION_VOLUME_VALID" if session_volume_valid
                    else "SESSION_VOLUME_EVIDENCE_UNAVAILABLE"
                )
            )
        )
        if not is_index and session_volume_valid:
            volume_reason = "SESSION_VOLUME_VALID"

        result.update({
            "current_5m_volume_verified": bool(
                is_index or bucket_volume_verified
            ),
            "current_5m_volume_timestamp": bucket_stamp or None,
            "current_5m_volume_unverified_timestamps": (
                [] if is_index or bucket_volume_verified
                else [bucket_stamp] if bucket_stamp else []
            ),
            "current_session_cumulative_volume_valid": bool(
                is_index or session_volume_valid
            ),
            "current_session_cumulative_volume_reason": volume_reason,
            "current_session_cumulative_volume": (
                cumulative_volume if session_volume_valid else None
            ),
            "current_session_cumulative_volume_timestamp": (
                bucket_stamp if session_volume_valid else None
            ),
            "current_session_cumulative_volume_observation_timestamp": (
                observation_stamp if session_volume_valid else None
            ),
            # Quote receive-age is intentionally not fabricated. The completed
            # candle's own bucket-scoped evidence is the source of truth here.
            "current_session_cumulative_volume_observed_at": None,
            "current_session_cumulative_volume_quote_age_seconds": None,
            "current_5m_volume_diagnostics": [] if is_index else [{
                "timestamp": bucket_stamp,
                "volume": latest_5m.get("volume"),
                "volume_baseline_valid": latest_5m.get("volume_baseline_valid") is True,
                "volume_integrity_invalidated": latest_5m.get("volume_integrity_invalidated") is True,
                "volume_source": latest_5m.get("volume_source"),
                "volume_baseline_reason": latest_5m.get("volume_baseline_reason"),
                "volume_observation": volume_evidence,
                "session_cumulative_volume_valid": session_volume_valid,
                "session_cumulative_volume_reason": volume_reason,
                "session_cumulative_volume": cumulative_volume,
                "session_cumulative_volume_observation_timestamp": observation_stamp,
                "session_cumulative_volume_quote_age_seconds": None,
                "constituent_count": latest_5m.get("constituent_count"),
                "expected_constituent_count": latest_5m.get("expected_constituent_count"),
                "constituents": [
                    {
                        "timestamp": item.get("timestamp"),
                        "source": item.get("source"),
                        "ticks": item.get("ticks"),
                        "volume_baseline_valid": item.get("volume_baseline_valid") is True,
                        "volume_baseline_reason": item.get("volume_baseline_reason"),
                        "volume_integrity_invalidated": item.get("volume_integrity_invalidated") is True,
                        "volume_source": item.get("volume_source"),
                        "volume_observation": dict(item.get("volume_observation_diagnostic") or {}),
                    }
                    for item in (latest_5m.get("constituent_diagnostics") or [])
                ],
            }],
        })

    return result
