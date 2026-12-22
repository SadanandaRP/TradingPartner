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


def test_scanner_history_path_is_cache_only_and_has_no_rest_wait_budget():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    strategy_source = (root / "routers" / "strategy.py").read_text(encoding="utf-8")
    history_source = (root / "services" / "fyers_history.py").read_text(encoding="utf-8")

    assert "require_cached=True" in strategy_source
    assert "SCANNER_HISTORY_SLOT_WAIT_SECONDS" not in strategy_source
    assert "_scanner_history_wait_seconds" not in strategy_source
    assert "PRELOADED_HISTORY_UNAVAILABLE" in history_source
def test_scanner_symbol_parallelism_is_bounded_and_explicit():
    from routers.strategy import SCANNER_SYMBOL_WORKERS

    # Six isolated symbol workers increase CPU-stage throughput while keeping a fixed upper bound.
    # FYERS history retrieval and portfolio execution retain their own limits.
    assert SCANNER_SYMBOL_WORKERS == 6


def test_candidate_decision_runs_strategy_once_and_keeps_independent_validation(monkeypatch):
    import routers.strategy as strategy

    calls = []
    decision = {"status": "NO_SIGNAL", "reason": "NO_MATCHING_TRIGGER"}

    def evaluate(*args, **kwargs):
        calls.append((args[0], kwargs["minimum_score"]))
        return dict(decision)

    monkeypatch.setattr(strategy, "evaluate_setup", evaluate)
    monkeypatch.setattr(strategy, "validate_setup_decision",
        lambda result, candles, **kwargs: {"valid": True, "status": "NOT_APPLICABLE"})

    from services import rolling_indicators
    monkeypatch.setattr(rolling_indicators, "get_indicator_snapshot", lambda symbol: {})

    prepared = {
        "today": [{"open": "100"}], "day_high": 102, "day_low": 98,
        "day_range": 4, "feed_generation": "gen-1",
    }
    context = {
        "obstacles": [105], "adr_abs": 4, "relative_strength": 55,
        "liquidity": 80, "tod_rvol": 1.4,
        "research_quote": {"spread_pct": 0.03},
    }
    result = strategy._evaluate_ranked_candidate_decision(
        "RELIANCE", [], [], prepared, context, "0.05", {"regime": "WEAK_BULLISH"}
    )

    assert len(calls) == 1
    assert result["decision_validation"]["valid"] is True
    assert "replay_validation" not in result
    assert result["setup_args"]["minimum_score"] == 82
