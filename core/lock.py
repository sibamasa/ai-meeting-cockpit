"""Cross-platform non-blocking single-instance lock bound to a store path."""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path


class SingleInstanceLockError(RuntimeError):
    """Raised when another runtime instance already holds the lock for the same store."""


class SingleInstanceLock:
    """Prevents dual server launches against the same local JSON state file."""

    _process_guard = threading.Lock()
    _held_paths: set[Path] = set()

    def __init__(self, lock_path: str | Path) -> None:
        self.lock_path = Path(lock_path).resolve()
        self._fd: int | None = None
        self._acquired = False

    @property
    def acquired(self) -> bool:
        return self._acquired

    def acquire(self) -> "SingleInstanceLock":
        with self._process_guard:
            if self._acquired:
                return self
            if self.lock_path in self._held_paths:
                raise SingleInstanceLockError(
                    f"Cockpit runtime lock is already held in this process: {self.lock_path}"
                )

            self.lock_path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                # Ensure at least 1 byte exists at offset 0 before locking on Windows.
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b" ")
                os.lseek(fd, 0, os.SEEK_SET)
                self._lock_os(fd)
                meta = json.dumps(
                    {
                        "pid": os.getpid(),
                        "acquired_at": datetime.now(timezone.utc).isoformat(),
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                os.lseek(fd, 1, os.SEEK_SET)
                os.write(fd, meta)
                os.ftruncate(fd, 1 + len(meta))
                os.fsync(fd)
            except OSError as exc:
                os.close(fd)
                raise SingleInstanceLockError(
                    f"Another cockpit server instance is already running for: {self.lock_path}"
                ) from exc

            self._fd = fd
            self._acquired = True
            self._held_paths.add(self.lock_path)
            return self

    def release(self) -> None:
        with self._process_guard:
            if not self._acquired:
                return
            fd = self._fd
            self._fd = None
            self._acquired = False
            self._held_paths.discard(self.lock_path)
            if fd is not None:
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    self._unlock_os(fd)
                except OSError:
                    pass
                finally:
                    try:
                        os.close(fd)
                    except OSError:
                        pass

    @staticmethod
    def _lock_os(fd: int) -> None:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _unlock_os(fd: int) -> None:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_UN)

    def __enter__(self) -> "SingleInstanceLock":
        return self.acquire()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
