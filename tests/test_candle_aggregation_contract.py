"""Contract tests for the current sequential Candle Store aggregation worker.

The socket adapter owns tick intake and completed 1m source candles. Derived
5m/15m construction is owned by services.candle_aggregation and is tested
here rather than through retired socket-cache internals.
"""
from services import candle_aggregation as aggregation


def _one_minute_rows(start, generation=7):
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
            "feed_generation": generation,
            "timestamp_source": "FYERS_EXCHANGE",
            "timestamp_sources": ["FYERS_EXCHANGE"],
            "volume_baseline_valid": True,
        })
    return rows


def _five_minute_rows(start, generation=7):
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
            "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
            "feed_generation": generation,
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


def test_5m_aggregation_accepts_exact_completed_socket_minute_sequence():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)
    state = {
        "start": start,
        "rows": rows,
        "volume_state": {
            "bucket_timestamp": start,
            "baseline_valid": True,
            "integrity_invalidated": False,
            "volume": 515,
            "reason": "VALIDATED",
        },
    }
    aggregation._LAST_5M_TIMESTAMP.pop("NSE:TEST-EQ", None)

    result = aggregation._aggregate_5m("NSE:TEST-EQ", state, 7)

    assert result is not None
    assert result["timestamp"] == start
    assert result["open"] == rows[0]["open"]
    assert result["high"] == max(row["high"] for row in rows)
    assert result["low"] == min(row["low"] for row in rows)
    assert result["close"] == rows[-1]["close"]
    assert result["volume"] == 515
    assert result["complete"] is True
    assert result["constituent_count"] == result["expected_constituent_count"] == 5
    assert result["volume_baseline_valid"] is True
    assert result["feed_generation"] == 7


def test_5m_aggregation_rejects_missing_minute_and_generation_mismatch():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)
    state = {"start": start, "rows": rows, "volume_state": {}}

    rows[2] = {**rows[2], "timestamp": rows[2]["timestamp"] + 60}
    assert aggregation._aggregate_5m("NSE:TEST-EQ", state, 7) is None

    rows = _one_minute_rows(start, generation=6)
    state["rows"] = rows
    assert aggregation._aggregate_5m("NSE:TEST-EQ", state, 7) is None


def test_15m_aggregation_accepts_three_committed_canonical_5m_rows():
    start = 1_800_000_000 - (1_800_000_000 % 900)
    rows = _five_minute_rows(start)
    aggregation._LAST_15M_TIMESTAMP.pop("NSE:TEST-EQ", None)

    result = aggregation._aggregate_15m(
        "NSE:TEST-EQ", {"start": start, "rows": rows}, 7
    )

    assert result is not None
    assert result["timestamp"] == start
    assert result["open"] == rows[0]["open"]
    assert result["high"] == max(row["high"] for row in rows)
    assert result["low"] == min(row["low"] for row in rows)
    assert result["close"] == rows[-1]["close"]
    assert result["volume"] == sum(row["volume"] for row in rows)
    assert result["complete"] is True
    assert result["constituent_count"] == result["expected_constituent_count"] == 3
    assert result["volume_baseline_valid"] is True
    assert result["feed_generation"] == 7


def test_15m_aggregation_rejects_noncanonical_or_unobserved_5m_constituents():
    start = 1_800_000_000 - (1_800_000_000 % 900)
    rows = _five_minute_rows(start)
    rows[1] = {**rows[1], "store_ingest_source": "HISTORY"}
    assert aggregation._aggregate_15m(
        "NSE:TEST-EQ", {"start": start, "rows": rows}, 7
    ) is None

    rows = _five_minute_rows(start)
    rows[2] = {**rows[2], "all_constituents_socket_observed": False}
    assert aggregation._aggregate_15m(
        "NSE:TEST-EQ", {"start": start, "rows": rows}, 7
    ) is None


def test_index_aggregation_does_not_claim_equity_volume_baseline():
    start = 1_800_000_000 - (1_800_000_000 % 300)
    rows = _one_minute_rows(start)
    state = {"start": start, "rows": rows, "volume_state": {}}

    result = aggregation._aggregate_5m("NSE:NIFTY50-INDEX", state, 7)

    assert result is not None
    assert result["volume_baseline_valid"] is False
    assert result["volume_source"] == "NOT_APPLICABLE_INDEX_NO_VOLUME"
