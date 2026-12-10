from __future__ import annotations

import pytest

from core.concurrency import concurrency_profile, worker_count


def test_parallelism_profile_scales_with_universe_and_available_resources():
    profile_26 = concurrency_profile(26, cpu_count=8)
    profile_50 = concurrency_profile(50, cpu_count=8)

    assert profile_50["daily_history_workers"] == profile_26["daily_history_workers"]
    assert profile_50["intraday_history_workers"] == profile_26["intraday_history_workers"]
    for key in ("symbol_processing_workers", "socket_message_workers",
                "candle_aggregation_workers", "replay_workers", "message_queue_capacity"):
        assert profile_50[key] >= profile_26[key]

    for profile in (profile_26, profile_50):
        assert profile["daily_history_workers"] == 12
        assert profile["intraday_history_workers"] == 12
        assert profile["symbol_processing_workers"] == 8
        assert profile["socket_message_workers"] == 8
        assert profile["candle_aggregation_workers"] == 16
        assert profile["replay_workers"] == 7

    assert profile_26["message_queue_capacity"] == 20_000
    assert profile_50["message_queue_capacity"] == 20_800


def test_worker_count_is_limited_by_real_task_count():
    assert worker_count("daily_history_workers", 50, 2) == 2
    assert worker_count("symbol_processing_workers", 50, 0) == 0
    assert worker_count("replay_workers", 50, 3) == 3


def test_cpu_bound_workers_follow_available_machine_capacity():
    assert worker_count("symbol_processing_workers", 50, cpu_count=2) == 2
    assert worker_count("socket_message_workers", 50, cpu_count=2) == 2
    assert worker_count("candle_aggregation_workers", 50, cpu_count=2) == 4
    assert worker_count("replay_workers", 50, cpu_count=2) == 1


def test_invalid_universe_and_stage_are_rejected():
    with pytest.raises(ValueError):
        concurrency_profile(0)
    with pytest.raises(ValueError):
        worker_count("unknown", 50)
