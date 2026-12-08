from __future__ import annotations

import fcntl
import os
from pathlib import Path


class SingleInstanceLock:
    """Hold an flock for the process lifetime and publish a pidfile."""

    def __init__(self, pidfile: Path) -> None:
        self.pidfile = Path(pidfile)
        self.lockfile = self.pidfile.with_suffix(".lock")
        self._fd: int | None = None

    def acquire(self) -> bool:
        self.pidfile.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.lockfile, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return False
        self._fd = fd
        self.pidfile.write_text(f"{os.getpid()}\n", encoding="utf-8")
        return True

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            if self.pidfile.read_text(encoding="utf-8").strip() == str(os.getpid()):
                self.pidfile.unlink(missing_ok=True)
        except OSError:
            pass
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        finally:
            os.close(self._fd)
            self._fd = None

    def __enter__(self) -> "SingleInstanceLock":
        if not self.acquire():
            raise RuntimeError(f"another instance holds {self.lockfile}")
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()
