"""Nonblocking per-mart exclusion for cooperative local synthetic refreshes."""
from collections.abc import Callable
import fcntl
import os
from pathlib import Path
import re
import stat
from typing import Literal


def run_synthetic_refresh_once(
    scratch: Path, mart_id: str, refresh: Callable[[], None],
) -> Literal["ran_offline", "skipped_overlap"]:
    """Call the offline body once, or skip if that mart already owns the lock.

    All callers must share one private fixture directory on the local filesystem.
    Keep the lock file in place: unlinking it can split contenders across inodes.
    No scheduler, publication adapter or retry is used.
    """
    if type(mart_id) is not str or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", mart_id):
        raise ValueError("invalid_synthetic_mart_id")
    dir_fd = os.open(scratch, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        directory = os.fstat(dir_fd)
        if directory.st_uid != os.geteuid() or directory.st_mode & 0o077:
            raise ValueError("synthetic_lock_root_not_private")
        lock_fd = os.open(f"{mart_id}.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW |
                          os.O_NONBLOCK | os.O_CLOEXEC, 0o600, dir_fd=dir_fd)
        try:
            lock = os.fstat(lock_fd)
            if not stat.S_ISREG(lock.st_mode) or lock.st_uid != os.geteuid() or lock.st_nlink != 1:
                raise ValueError("invalid_synthetic_lock_file")
            # Only a genuine contention is a skipped cycle; other errors stop execution.
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "skipped_overlap"
            refresh()
            return "ran_offline"
        finally:
            # Closing the owning descriptor releases the lock even when refresh raises.
            os.close(lock_fd)
    finally:
        os.close(dir_fd)
