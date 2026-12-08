from __future__ import annotations

import fcntl
import json
import os
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from typing import Any, Iterator


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class DurableQueue:
    """A JSONL queue designed for process death, not just clean shutdowns.

    Invariants:
    - one JSON object per line;
    - every mutation is serialized with an exclusive file lock;
    - appends are flushed and fsynced before they are acknowledged;
    - rewrites go to a temporary file, are fsynced, then atomically replace
      the queue file;
    - completed updates remain as bounded tombstones so a redelivery after
      a crash can still be deduplicated.
    """

    def __init__(
        self,
        queue_path: Path,
        *,
        lock_timeout_seconds: float = 10.0,
        max_tombstones: int = 5000,
    ) -> None:
        self.queue_path = Path(queue_path)
        self.lock_path = self.queue_path.with_suffix(".lock")
        self.lock_timeout_seconds = lock_timeout_seconds
        self.max_tombstones = max_tombstones
        self.queue_path.parent.mkdir(parents=True, exist_ok=True)
        self.queue_path.touch(exist_ok=True)

    @contextmanager
    def _locked(self) -> Iterator[None]:
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            deadline = time.monotonic() + self.lock_timeout_seconds
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("queue lock timeout") from None
                    time.sleep(0.02)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _read_entries_unlocked(self) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        try:
            lines = self.queue_path.read_text(encoding="utf-8").splitlines()
        except FileNotFoundError:
            return entries
        for line in lines:
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                # A torn final line can only mean the writer died before
                # fsync returned; that update was never acknowledged.
                continue
            if isinstance(value, dict) and isinstance(value.get("update_id"), int):
                entries.append(value)
        return entries

    def _write_entries_unlocked(self, entries: list[dict[str, Any]]) -> None:
        tmp_path = self.queue_path.with_name(
            f".{self.queue_path.name}.{os.getpid()}.tmp"
        )
        with tmp_path.open("w", encoding="utf-8") as handle:
            for entry in entries:
                handle.write(json.dumps(entry, ensure_ascii=False, separators=(",", ":")))
                handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, self.queue_path)
        _fsync_dir(self.queue_path.parent)

    def _prune_tombstones(self, entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
        done = [entry for entry in entries if entry.get("status") == "done"]
        excess = len(done) - self.max_tombstones
        if excess <= 0:
            return entries
        remove_ids = {entry["update_id"] for entry in done[:excess]}
        return [entry for entry in entries if entry["update_id"] not in remove_ids]

    def append(self, update: dict[str, Any]) -> bool:
        """Durably append an update. Returns False for a duplicate."""
        update_id = update.get("update_id")
        if not isinstance(update_id, int):
            raise ValueError("update_id must be an integer")

        with self._locked():
            entries = self._read_entries_unlocked()
            if any(entry["update_id"] == update_id for entry in entries):
                return False
            entry = {
                "update_id": update_id,
                "status": "pending",
                "queued_at": time.time(),
                "claimed_by": None,
                "claimed_at": None,
                "attempts": 0,
                "update": deepcopy(update),
            }
            with self.queue_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry, ensure_ascii=False, separators=(",", ":")))
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            _fsync_dir(self.queue_path.parent)
            return True

    def claim_next(
        self,
        owner: str,
        *,
        stale_seconds: float = 300,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        """Atomically claim the oldest available entry."""
        current = time.time() if now is None else now
        with self._locked():
            entries = self._read_entries_unlocked()
            for entry in entries:
                status = entry.get("status", "pending")
                claimable = status == "pending"
                if status == "processing":
                    claimed_at = entry.get("claimed_at")
                    claimable = (
                        not isinstance(claimed_at, (int, float))
                        or current - float(claimed_at) >= stale_seconds
                    )
                if not claimable:
                    continue
                entry["status"] = "processing"
                entry["claimed_by"] = owner
                entry["claimed_at"] = current
                entry["attempts"] = int(entry.get("attempts") or 0) + 1
                self._write_entries_unlocked(entries)
                return deepcopy(entry)
            return None

    def complete(self, update_id: int, *, owner: str | None = None) -> bool:
        with self._locked():
            entries = self._read_entries_unlocked()
            for entry in entries:
                if entry["update_id"] != update_id:
                    continue
                if owner is not None and entry.get("claimed_by") != owner:
                    return False
                entry["status"] = "done"
                entry["claimed_by"] = None
                entry["claimed_at"] = None
                entry["completed_at"] = time.time()
                self._write_entries_unlocked(self._prune_tombstones(entries))
                return True
            return False

    def release(
        self,
        update_id: int,
        *,
        owner: str | None = None,
        error_type: str | None = None,
    ) -> bool:
        with self._locked():
            entries = self._read_entries_unlocked()
            for entry in entries:
                if entry["update_id"] != update_id:
                    continue
                if owner is not None and entry.get("claimed_by") != owner:
                    return False
                entry["status"] = "pending"
                entry["claimed_by"] = None
                entry["claimed_at"] = None
                if error_type:
                    # Store only the exception class, never message text.
                    entry["last_error_type"] = error_type[:80]
                self._write_entries_unlocked(entries)
                return True
            return False

    def entries(self, *, include_done: bool = False) -> list[dict[str, Any]]:
        with self._locked():
            entries = self._read_entries_unlocked()
        if include_done:
            return deepcopy(entries)
        return deepcopy([e for e in entries if e.get("status") != "done"])
