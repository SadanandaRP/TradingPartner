from __future__ import annotations

import pytest

from core.concurrency import concurrency_profile, worker_count


def test_parallelism_profile_scales_from_26_to_50_equities():
    profile_26 = concurrency_profile(26, cpu_count=8)
    profile_50 = concurrency_profile(50, cpu_count=8)

    for key in (
        "daily_history_workers",
        "intraday_history_workers",
        "symbol_processing_workers",
        "socket_message_workers",
        "candle_aggregation_workers",
        "message_queue_capacity",
    ):
        assert profile_50[key] >= profile_26[key]
    assert profile_26 == {
        "daily_history_workers": 3,
        "intraday_history_workers": 2,
        "symbol_processing_workers": 4,
        "socket_message_workers": 5,
        "candle_aggregation_workers": 10,
        "message_queue_capacity": 20_000,
    }
    assert profile_50 == {
        "daily_history_workers": 4,
        "intraday_history_workers": 3,
        "symbol_processing_workers": 7,
        "socket_message_workers": 9,
        "candle_aggregation_workers": 18,
        "message_queue_capacity": 20_800,
    }


def test_worker_count_is_limited_by_real_task_count():
    assert worker_count("daily_history_workers", 50, 2) == 2
    assert worker_count("symbol_processing_workers", 50, 0) == 0


def test_cpu_bound_workers_respect_machine_capacity():
    assert worker_count("symbol_processing_workers", 50, cpu_count=2) == 2


def test_invalid_universe_and_stage_are_rejected():
    with pytest.raises(ValueError):
        concurrency_profile(0)
    with pytest.raises(ValueError):
        worker_count("unknown", 50)
