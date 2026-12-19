"""
Advisory process locking using fcntl.flock to prevent overlapping collector/reconcile runs.
"""

import fcntl
import os
from contextlib import contextmanager
from pathlib import Path

from config import LOCK_DIR


class LockBusyError(RuntimeError):
    """Raised when another instance holds the advisory lock."""


@contextmanager
def job_lock(job_name: str):
    """Acquire non-blocking exclusive flock on data/.locks/<job_name>.lock."""
    LOCK_DIR.mkdir(parents=True, exist_ok=True)
    lock_path = Path(LOCK_DIR) / f"{job_name}.lock"
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LockBusyError(f"Another instance already holds lock: {lock_path}") from exc
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        yield lock_path
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
