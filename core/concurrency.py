"""Resource-aware concurrency policy shared by TradingPartner worker pools.

Worker counts follow the configured equity universe, available CPU capacity,
and the same FYERS REST request budget used by the market-data adapter.
This policy changes throughput only; it never changes trading authorization.
"""
from __future__ import annotations

import os

from core.config import settings


def concurrency_profile(equity_count: int, *, cpu_count: int | None = None) -> dict[str, int]:
    """Return worker and queue sizing from universe, CPU and provider budgets."""
    if isinstance(equity_count, bool) or not isinstance(equity_count, int) or equity_count < 1:
        raise ValueError("equity_count must be a positive integer")

    total_symbols = equity_count + 2
    available_cpus = max(1, int(cpu_count if cpu_count is not None else (os.cpu_count() or 1)))
    rest_slots = max(1, int(settings.fyers_rest_max_requests_per_minute))
    queue_events_per_symbol_cpu = max(1, int(settings.socket_queue_events_per_symbol_cpu))
    queue_min_capacity = max(1, int(settings.socket_queue_min_capacity))

    return {
        "daily_history_workers": min(equity_count, rest_slots),
        "intraday_history_workers": min(equity_count, rest_slots),
        "symbol_processing_workers": min(equity_count, available_cpus),
        "socket_message_workers": min(total_symbols, available_cpus),
        "candle_aggregation_workers": min(total_symbols * 2, available_cpus * 2),
        "replay_workers": min(equity_count, max(1, available_cpus - 1)),
        "message_queue_capacity": max(
            queue_min_capacity,
            total_symbols * available_cpus * queue_events_per_symbol_cpu,
        ),
    }


def worker_count(
    stage: str,
    equity_count: int,
    task_count: int | None = None,
    *,
    cpu_count: int | None = None,
) -> int:
    """Return the stage's resource-aware worker count, capped by pending tasks."""
    profile = concurrency_profile(equity_count, cpu_count=cpu_count)
    if stage not in profile or stage == "message_queue_capacity":
        raise ValueError(f"Unknown worker stage: {stage}")
    workers = profile[stage]
    if task_count is not None:
        if isinstance(task_count, bool) or not isinstance(task_count, int) or task_count < 0:
            raise ValueError("task_count must be a non-negative integer")
        workers = min(workers, task_count)
    return workers
