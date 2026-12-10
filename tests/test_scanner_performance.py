"""Deterministic scanner performance guardrails.

These tests exercise the CPU-bound stages on a configured 50-symbol workload.
They intentionally do not contact FYERS or relax any freshness/integrity gate.
Wall-clock limits are generous CI regression ceilings, not trading-latency claims.
"""
from datetime import datetime, timezone
from time import perf_counter

from services.scan_validation import validate_candles
from services.scanner import rank_candidates


from services.market_data import WATCHLIST

UNIVERSE_SIZE = len(WATCHLIST)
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


def test_50_symbol_ohlcv_validation_throughput():
    histories = [_history(symbol) for symbol in range(UNIVERSE_SIZE)]
    started = perf_counter()
    results = [validate_candles(rows, interval_seconds=300) for rows in histories]
    elapsed = perf_counter() - started

    assert len(results) == UNIVERSE_SIZE
    assert all(result["valid"] for result in results)
    assert sum(result["candles_checked"] for result in results) == (
        UNIVERSE_SIZE * CANDLES_PER_SYMBOL
    )
    # 75,000 candle validations should comfortably complete below this ceiling
    # on GitHub's hosted runner; this catches order-of-magnitude regressions.
    assert elapsed < 12.0, f"50-symbol OHLCV validation took {elapsed:.3f}s"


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
    ranked = rank_candidates(rows, sector_cap=5, limit=UNIVERSE_SIZE)
    elapsed = perf_counter() - started

    assert len(ranked) == UNIVERSE_SIZE
    assert all("composite_score" in row for row in ranked)
    assert elapsed < 2.0, f"{UNIVERSE_SIZE * 100:,} candidate ranking took {elapsed:.3f}s"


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


def test_scanner_symbol_parallelism_tracks_configured_universe():
    from core.concurrency import worker_count
    from routers.strategy import SCANNER_SYMBOL_WORKERS
    from services.market_data import WATCHLIST

    assert SCANNER_SYMBOL_WORKERS == worker_count("symbol_processing_workers", len(WATCHLIST))
    import os
    assert 1 <= SCANNER_SYMBOL_WORKERS <= min(os.cpu_count() or 1, len(WATCHLIST))


def test_parallel_candidate_decision_replays_the_same_setup(monkeypatch):
    import routers.strategy as strategy

    calls = []
    decision = {"status": "NO_SIGNAL", "reason": "NO_MATCHING_TRIGGER"}

    def evaluate(*args, **kwargs):
        calls.append((args[0], kwargs["minimum_score"]))
        return dict(decision)

    monkeypatch.setattr(strategy, "evaluate_setup", evaluate)
    monkeypatch.setattr(strategy, "verify_decision_replay",
        lambda original, replay: {"valid": original == replay, "status": "PASS"})
    monkeypatch.setattr(strategy, "validate_setup_decision",
        lambda result, candles, **kwargs: {"valid": True, "status": "NOT_APPLICABLE"})

    prepared = {
        "today": [{"open": "100"}], "day_high": 102, "day_low": 98,
        "day_range": 4,
    }
    context = {
        "obstacles": [105], "adr_abs": 4, "relative_strength": 55,
        "liquidity": 80, "tod_rvol": 1.4,
        "research_quote": {"spread_pct": 0.03},
    }
    result = strategy._evaluate_ranked_candidate_decision(
        "RELIANCE", [], [], prepared, context, "0.05", {"regime": "WEAK_BULLISH"}
    )

    assert len(calls) == 2
    assert result["replay_validation"]["valid"] is True
    assert result["decision_validation"]["valid"] is True
    assert result["setup_args"]["minimum_score"] == 82
