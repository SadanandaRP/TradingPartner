"""Small resource cap for post-market CPU-bound replay work.

Live market-data ingestion and candle construction do not use this policy.
"""
from __future__ import annotations

import os


def worker_count(
    stage: str,
    equity_count: int,
    task_count: int | None = None,
    *,
    cpu_count: int | None = None,
) -> int:
    """Return a bounded worker count for the deferred replay stage only."""
    if stage != "replay_workers":
        raise ValueError(f"Unsupported worker stage: {stage}")
    if isinstance(equity_count, bool) or not isinstance(equity_count, int) or equity_count < 1:
        raise ValueError("equity_count must be a positive integer")
    if task_count is not None and (
        isinstance(task_count, bool) or not isinstance(task_count, int) or task_count < 0
    ):
        raise ValueError("task_count must be a non-negative integer")
    available_cpus = max(1, int(cpu_count if cpu_count is not None else (os.cpu_count() or 1)))
    workers = min(equity_count, max(1, available_cpus - 1))
    return min(workers, task_count) if task_count is not None else workers
