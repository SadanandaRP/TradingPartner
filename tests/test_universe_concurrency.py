from __future__ import annotations

import pytest

from core.concurrency import worker_count


def test_post_market_replay_workers_respect_cpu_and_task_limits():
    assert worker_count("replay_workers", 50, 3, cpu_count=8) == 3
    assert worker_count("replay_workers", 50, 20, cpu_count=2) == 1
    assert worker_count("replay_workers", 50, 0, cpu_count=8) == 0


def test_replay_worker_count_rejects_invalid_inputs():
    with pytest.raises(ValueError):
        worker_count("candle_aggregation_workers", 50)
    with pytest.raises(ValueError):
        worker_count("replay_workers", 0)
    with pytest.raises(ValueError):
        worker_count("replay_workers", 50, -1)
