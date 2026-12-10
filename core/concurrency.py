"""Universe-aware bounded concurrency policies for TradingPartner workers.

Worker pools scale with STOCK_UNIVERSE_SIZE while preserving independent
provider, CPU and socket back-pressure limits. They never change trading gates.
"""
from __future__ import annotations

from math import ceil
import os


def concurrency_profile(equity_count: int, *, cpu_count: int | None = None) -> dict[str, int]:
    """Return worker and queue sizing derived from the configured equity universe."""
    if isinstance(equity_count, bool) or not isinstance(equity_count, int) or equity_count < 1:
        raise ValueError("equity_count must be a positive integer")

    total_symbols = equity_count + 2  # NIFTY 50 and India VIX context subscriptions.
    available_cpus = max(1, int(cpu_count if cpu_count is not None else (os.cpu_count() or 2)))

    return {
        # REST calls remain quota-paced by the shared FYERS limiter. These bounds
        # increase gradually with universe size instead of fanning out 1:1.
        "daily_history_workers": min(equity_count, 4, max(1, ceil(equity_count / 12))),
        "intraday_history_workers": min(equity_count, 3, max(1, ceil(equity_count / 20))),
        # CPU stages scale with universe size and stop at the machine's CPU budget.
        "symbol_processing_workers": min(
            equity_count, 16, available_cpus, max(1, ceil(equity_count / 8))
        ),
        # Socket queue shards scale with equities plus both index subscriptions.
        "socket_message_workers": min(total_symbols, max(2, ceil(total_symbols / 6))),
        "candle_aggregation_workers": min(
            total_symbols * 2, max(2, ceil(total_symbols / 3))
        ),
        # Keep the prior 20k safety floor; grow total buffering with subscriptions.
        "message_queue_capacity": max(20_000, total_symbols * 400),
    }


def worker_count(
    stage: str,
    equity_count: int,
    task_count: int | None = None,
    *,
    cpu_count: int | None = None,
) -> int:
    """Return the stage's universe-derived workers, capped by available tasks."""
    profile = concurrency_profile(equity_count, cpu_count=cpu_count)
    if stage not in profile or stage == "message_queue_capacity":
        raise ValueError(f"Unknown worker stage: {stage}")
    workers = profile[stage]
    if task_count is not None:
        if isinstance(task_count, bool) or not isinstance(task_count, int) or task_count < 0:
            raise ValueError("task_count must be a non-negative integer")
        workers = min(workers, task_count)
    return workers
