"""Atomic transactions on a local JSON file shared by threads in one process."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from copy import deepcopy
import json
import os
from pathlib import Path
from threading import RLock
from uuid import uuid4


class JsonStore:
    # Also serializes controllers opened separately on the same file.
    _lock = RLock()

    def __init__(self, path: str | Path, initialize: Callable[[], dict]) -> None:
        self.path = Path(path).resolve()
        with self._lock:
            if not self.path.exists():
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._write(initialize())

    def read(self) -> dict:
        with self._lock, self.path.open(encoding="utf-8") as stream:
            return json.load(stream)

    @contextmanager
    def transaction(self) -> Iterator[dict]:
        with self._lock:
            state = self.read()
            original = deepcopy(state)
            yield state
            if state != original:
                self._write(state)

    def _write(self, state: dict) -> None:
        temporary_path = self.path.with_name(f"{self.path.name}.{uuid4().hex}.tmp")
        # Exclusive create fails immediately on denied access and never truncates an existing file.
        descriptor = os.open(temporary_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump(state, stream, ensure_ascii=False, allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary_path, self.path)
        finally:
            temporary_path.unlink(missing_ok=True)
