"""Deterministic scanner performance guardrails.

These tests exercise the CPU-bound stages on a fixed 26-symbol workload.
They intentionally do not contact FYERS or relax any freshness/integrity gate.
Wall-clock limits are generous CI regression ceilings, not trading-latency claims.
"""
from datetime import datetime, timezone
from time import perf_counter

from services.scan_validation import validate_candles
from services.scanner import rank_candidates


UNIVERSE_SIZE = 26
CANDLES_PER_SYMBOL = 1_500


def _history(symbol_index: int) -> list[dict]:
    # Aligned 5-minute epoch timestamps and valid, deterministic OHLCV.
    first = 1_760_000_100 - (1_760_000_100 % 300)
    rows = []
    for index in range(CANDLES_PER_SYMBOL):
        price = 100 + symbol_index + (index % 37) / 100
        rows.append({
            "timestamp": first + index * 300,
            "open": str(price),
            "high": str(price + 0.20),
            "low": str(price - 0.20),
            "close": str(price + 0.05),
            "volume": "1250",
        })
    return rows


def test_26_symbol_ohlcv_validation_throughput():
    histories = [_history(symbol) for symbol in range(UNIVERSE_SIZE)]
    started = perf_counter()
    results = [validate_candles(rows, interval_seconds=300) for rows in histories]
    elapsed = perf_counter() - started

    assert len(results) == UNIVERSE_SIZE
    assert all(result["valid"] for result in results)
    assert sum(result["candles_checked"] for result in results) == (
        UNIVERSE_SIZE * CANDLES_PER_SYMBOL
    )
    # 39,000 candle validations should comfortably complete below this ceiling
    # on GitHub's hosted runner; this catches order-of-magnitude regressions.
    assert elapsed < 8.0, f"26-symbol OHLCV validation took {elapsed:.3f}s"


def test_candidate_ranking_throughput_for_full_universe():
    rows = []
    for index in range(UNIVERSE_SIZE * 100):
        rows.append({
            "symbol": f"STOCK{index:04d}",
            "sector": f"SECTOR{index % 12:02d}",
            "liquidity_score": str(45 + index % 50),
            "adr_score": str(40 + (index * 3) % 55),
            "tod_rvol": str(1 + (index % 20) / 10),
            "spread_pct": str(0.01 + (index % 8) / 100),
        })

    started = perf_counter()
    ranked = rank_candidates(rows, sector_cap=5, limit=25)
    elapsed = perf_counter() - started

    assert len(ranked) == 25
    assert all("composite_score" in row for row in ranked)
    assert elapsed < 2.0, f"2,600 candidate ranking took {elapsed:.3f}s"


def test_history_wait_budget_helper_never_exceeds_configured_slot_cap():
    from routers.strategy import (
        SCANNER_HISTORY_SLOT_WAIT_SECONDS,
        _scanner_history_wait_seconds,
    )

    # The helper is monotonic-deadline based; it must not create an unbounded
    # wait when the REST queue is congested.
    assert _scanner_history_wait_seconds(perf_counter() + 10_000) <= (
        SCANNER_HISTORY_SLOT_WAIT_SECONDS
    )
    assert _scanner_history_wait_seconds(perf_counter() - 1) == 0
