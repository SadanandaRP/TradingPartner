from pathlib import Path

import pytest

from core.process_lock import acquire_process_lock


def test_process_lock_rejects_second_runtime_owner(tmp_path):
    database = tmp_path / "tradingpartner.db"
    first = acquire_process_lock(database)
    try:
        with pytest.raises(RuntimeError, match="TRADINGPARTNER_ALREADY_RUNNING"):
            acquire_process_lock(database)
    finally:
        first.release()


def test_process_lock_can_be_reacquired_after_release(tmp_path):
    database = tmp_path / "tradingpartner.db"
    first = acquire_process_lock(database)
    lock_path = first.path
    first.release()
    second = acquire_process_lock(database)
    try:
        assert second.path == lock_path
    finally:
        second.release()
