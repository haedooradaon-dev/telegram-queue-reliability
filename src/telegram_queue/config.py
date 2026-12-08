from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _positive_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


@dataclass(frozen=True)
class Config:
    token: str
    queue_dir: Path
    poll_timeout_seconds: int = 25
    processor_poll_seconds: int = 1
    claim_stale_seconds: int = 300
    watchdog_interval_seconds: int = 15

    @classmethod
    def from_env(cls, *, require_token: bool = True) -> "Config":
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        if require_token and not token:
            raise RuntimeError("TELEGRAM_BOT_TOKEN is required")
        queue_dir = Path(os.environ.get("QUEUE_DIR", ".runtime")).expanduser().resolve()
        return cls(
            token=token,
            queue_dir=queue_dir,
            poll_timeout_seconds=_positive_int("POLL_TIMEOUT_SECONDS", 25),
            processor_poll_seconds=_positive_int("PROCESSOR_POLL_SECONDS", 1),
            claim_stale_seconds=_positive_int("CLAIM_STALE_SECONDS", 300),
            watchdog_interval_seconds=_positive_int("WATCHDOG_INTERVAL_SECONDS", 15),
        )

    @property
    def queue_path(self) -> Path:
        return self.queue_dir / "pending.jsonl"

    @property
    def offset_path(self) -> Path:
        return self.queue_dir / "offset.json"

    def ensure_runtime_dir(self) -> None:
        self.queue_dir.mkdir(parents=True, exist_ok=True)
        try:
            self.queue_dir.chmod(0o700)
        except OSError:
            pass
