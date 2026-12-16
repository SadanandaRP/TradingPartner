"""Cross-platform single-instance process lock for TradingPartner runtime state."""
from __future__ import annotations

import os
from pathlib import Path
import threading


class ProcessLock:
    """Hold an OS advisory lock for the full application lifespan."""

    def __init__(self, handle, path: Path):
        self._handle = handle
        self.path = path
        self._released = False
        self._guard = threading.Lock()

    def release(self) -> None:
        with self._guard:
            if self._released:
                return
            try:
                if os.name == "nt":
                    import msvcrt
                    self._handle.seek(0)
                    msvcrt.locking(self._handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
            finally:
                self._handle.close()
                self._released = True


def acquire_process_lock(database_path: str | os.PathLike) -> ProcessLock:
    """Acquire an exclusive non-blocking lock beside the configured runtime DB.

    The lock file is intentionally retained: deleting a lock file while another
    process has it open can create two independently locked inodes on POSIX.
    The OS releases the advisory lock automatically after a crash.
    """
    database = Path(database_path).expanduser().resolve()
    database.parent.mkdir(parents=True, exist_ok=True)
    lock_path = database.with_name(database.name + ".instance.lock")
    handle = lock_path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise RuntimeError(
                    "TRADINGPARTNER_ALREADY_RUNNING: another process owns "
                    f"the runtime lock ({lock_path})."
                ) from exc
        else:
            import fcntl
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(
                    "TRADINGPARTNER_ALREADY_RUNNING: another process owns "
                    f"the runtime lock ({lock_path})."
                ) from exc
        return ProcessLock(handle, lock_path)
    except Exception:
        handle.close()
        raise
