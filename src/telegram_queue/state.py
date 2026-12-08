from __future__ import annotations

import json
import os
from pathlib import Path


class OffsetStore:
    """Persist the Telegram offset atomically.

    The watcher advances this offset only after an update has been
    durably queued (or an instant command has been answered). If the
    process dies in between, Telegram redelivers the update and the
    queue deduplicates it.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> int:
        try:
            value = json.loads(self.path.read_text(encoding="utf-8"))
            offset = int(value.get("offset", 0))
            return max(0, offset)
        except (FileNotFoundError, ValueError, TypeError, json.JSONDecodeError):
            return 0

    def save(self, offset: int) -> None:
        tmp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        with tmp_path.open("w", encoding="utf-8") as handle:
            json.dump({"offset": int(offset)}, handle)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, self.path)
        fd = os.open(self.path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
