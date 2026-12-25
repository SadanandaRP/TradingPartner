"""Contract tests for the active bucket-based 5m/15m candle builder."""
from __future__ import annotations

import inspect
from pathlib import Path

from services import fyers_data_socket as builder


def _one_minute_rows(start: int):
    rows = []
    for index in range(5):
        price = 100 + index
        rows.append({
            "timestamp": start + index * 60,
            "open": price,
            "high": price + 2,
            "low": price - 1,
            "close": price + 1,
            "volume": 100 + index,
            "ticks": 1,
            "complete": True,
            "minute_coverage_valid": True,
            "source": "FYERS_SOCKET_1M",
            "timestamp_source": "FYERS_EXCHANGE",
            "timestamp_sources": ["FYERS_EXCHANGE"],
            "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
        })
    return rows


def _five_minute_rows(start: int):
    rows = []
    for index in range(3):
        price = 100 + index * 5
        rows.append({
            "timestamp": start + index * 300,
            "open": price,
            "high": price + 4,
            "low": price - 2,
            "close": price + 3,
            "volume": 500 + index,
            "ticks": 5,
            "complete": True,
            "minute_coverage_valid": True,
            "source": "LOCAL_1M_AGGREGATION",
            "source_timeframe": "1m",
            "constituent_count": 5,
            "expected_constituent_count": 5,
            "all_constituents_socket_observed": True,
            "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
            "socket_observed_constituent_count": 5,
            "history_constituent_count": 0,
            "timestamp_source": "FYERS_EXCHANGE",
            "timestamp_sources": ["FYERS_EXCHANGE"],
            "constituent_diagnostics": [],
        })
    return rows


def test_live_pipeline_uses_bucket_builder_not_event_driven_aggregator():
    source = "\n".join((
        inspect.getsource(builder._publish_completed_one_minute_store_rows),
        inspect.getsource(builder._finalize_due_candles_locked),
        inspect.getsource(builder._ensure_pipeline_workers),
        inspect.getsource(builder._validate_completed_candles),
    ))
    assert "candle_aggregation" not in source
    assert "submit_completed_1m" not in source
    assert "_rebuild_5m_candles_unlocked" in source
    assert "_rebuild_15m_candles_unlocked" in source
    assert "read_candles" in inspect.getsource(builder._rebuild_15m_candles_unlocked)
    assert builder._CANDLE_BUILD_STATE["stage"] != "EVENT_DRIVEN_AGGREGATION"
    assert not (Path(__file__).parents[1] / "services" / "candle_aggregation.py").exists()


def test_5m_bucket_requires_exactly_five_completed_socket_minutes():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)
    volume_state = {
        "bucket_timestamp": start,
        "baseline_valid": True,
        "integrity_invalidated": False,
        "volume": 515,
        "reason": "VALIDATED",
    }

    result = builder._aggregate_minute_rows(
        "NSE:TEST-EQ", 5, rows, start + 300,
        volume_states={start: volume_state},
    )

    assert result[start]["complete"] is True
    assert result[start]["open"] == rows[0]["open"]
    assert result[start]["high"] == max(row["high"] for row in rows)
    assert result[start]["low"] == min(row["low"] for row in rows)
    assert result[start]["close"] == rows[-1]["close"]
    assert result[start]["volume"] == 515
    assert result[start]["volume_baseline_valid"] is True
    assert result[start]["constituent_count"] == 5


def test_5m_bucket_with_a_missing_minute_is_not_complete_or_synthesized():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)
    rows.pop(2)

    result = builder._aggregate_minute_rows(
        "NSE:TEST-EQ", 5, rows, start + 300,
        volume_states={},
    )

    assert result[start]["complete"] is False
    assert result[start]["constituent_count"] == 4
    assert [row["timestamp"] for row in rows] == [
        start, start + 60, start + 180, start + 240
    ]


def test_15m_bucket_requires_three_committed_completed_5m_rows():
    start = 1_800_000_000 - (1_800_000_000 % 900)
    rows = _five_minute_rows(start)

    result = builder._aggregate_five_minute_rows(
        "NSE:TEST-EQ", {row["timestamp"]: row for row in rows}, start + 900
    )

    assert result[start]["complete"] is True
    assert result[start]["open"] == rows[0]["open"]
    assert result[start]["high"] == max(row["high"] for row in rows)
    assert result[start]["low"] == min(row["low"] for row in rows)
    assert result[start]["close"] == rows[-1]["close"]
    assert result[start]["volume"] == sum(row["volume"] for row in rows)
    assert result[start]["constituent_count"] == 3


def test_15m_bucket_is_not_built_when_a_5m_constituent_is_missing():
    start = 1_800_000_000 - (1_800_000_000 % 900)
    rows = _five_minute_rows(start)
    rows.pop(1)

    result = builder._aggregate_five_minute_rows(
        "NSE:TEST-EQ", {row["timestamp"]: row for row in rows}, start + 900
    )

    assert result == {}


def test_index_5m_bucket_does_not_claim_equity_volume_baseline():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)

    result = builder._aggregate_minute_rows(
        "NSE:NIFTY50-INDEX", 5, rows, start + 300,
        volume_states={},
    )

    assert result[start]["complete"] is True
    assert result[start]["volume_baseline_valid"] is False
    assert result[start]["volume_source"] == "NOT_APPLICABLE_INDEX_NO_VOLUME"
