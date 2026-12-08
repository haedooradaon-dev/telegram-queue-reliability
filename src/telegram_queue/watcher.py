from __future__ import annotations

import logging
import signal
import time
from typing import Any, Protocol

from .config import Config
from .queue import DurableQueue
from .single_instance import SingleInstanceLock
from .state import OffsetStore
from .telegram_api import TelegramAPIError, TelegramClient

LOG = logging.getLogger("telegram_queue.watcher")

INSTANT_REPLIES = {
    "/start": "Hello. Send /ping and the queued processor will answer.",
    "/help": "Available demo commands: /start, /help, /ping.",
}


class UpdateClient(Protocol):
    def get_updates(self, *, offset: int, timeout: int) -> list[dict[str, Any]]: ...
    def send_message(self, chat_id: int, text: str) -> Any: ...


def _message(update: dict[str, Any]) -> dict[str, Any]:
    message = update.get("message")
    return message if isinstance(message, dict) else {}


def _chat_id(update: dict[str, Any]) -> int | None:
    chat = _message(update).get("chat")
    if not isinstance(chat, dict):
        return None
    value = chat.get("id")
    return value if isinstance(value, int) else None


def _command(update: dict[str, Any]) -> str:
    text = _message(update).get("text")
    if not isinstance(text, str):
        return ""
    return text.strip().split(maxsplit=1)[0].split("@", 1)[0].lower()


class Watcher:
    """The only getUpdates consumer.

    Keeping exactly one consumer is the 409 prevention rule: no other
    component in this pattern calls getUpdates. The offset advances
    only after durable enqueue or a successful instant reply.
    """

    def __init__(
        self,
        client: UpdateClient,
        queue: DurableQueue,
        offsets: OffsetStore,
        *,
        poll_timeout_seconds: int = 25,
    ) -> None:
        self.client = client
        self.queue = queue
        self.offsets = offsets
        self.poll_timeout_seconds = poll_timeout_seconds
        self.offset = offsets.load()
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True

    def run_once(self) -> int:
        updates = self.client.get_updates(
            offset=self.offset + 1,
            timeout=self.poll_timeout_seconds,
        )
        handled = 0
        for update in sorted(updates, key=lambda item: int(item.get("update_id") or 0)):
            update_id = update.get("update_id")
            if not isinstance(update_id, int):
                continue
            if update_id <= self.offset:
                continue

            command = _command(update)
            chat_id = _chat_id(update)
            if command in INSTANT_REPLIES and chat_id is not None:
                self.client.send_message(chat_id, INSTANT_REPLIES[command])
            else:
                inserted = self.queue.append(update)
                LOG.info(
                    "update %s %s",
                    update_id,
                    "queued" if inserted else "already queued; deduplicated",
                )

            # This is deliberately after the durable append / successful
            # instant reply. A crash before this line causes redelivery,
            # which the queue deduplicates.
            self.offset = update_id
            self.offsets.save(self.offset)
            handled += 1
        return handled

    def run_forever(self) -> int:
        backoff = 1.0
        while not self.stopped:
            try:
                self.run_once()
                backoff = 1.0
            except TelegramAPIError as exc:
                # A 409 here means another getUpdates consumer exists.
                # Log the operational fact; never start a second consumer
                # to compete with it.
                LOG.warning("getUpdates failed (status=%s): %s", exc.status, exc.description)
                time.sleep(backoff)
                backoff = min(30.0, backoff * 2)
            except Exception:
                LOG.exception("watcher cycle failed; offset was not advanced")
                time.sleep(backoff)
                backoff = min(30.0, backoff * 2)
        return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = Config.from_env()
    config.ensure_runtime_dir()
    lock = SingleInstanceLock(config.queue_dir / "watcher.pid")
    if not lock.acquire():
        LOG.error("watcher already running; refusing to create a second getUpdates consumer")
        return 1

    watcher = Watcher(
        TelegramClient(
            config.token,
            timeout_seconds=max(35.0, config.poll_timeout_seconds + 10.0),
        ),
        DurableQueue(config.queue_path),
        OffsetStore(config.offset_path),
        poll_timeout_seconds=config.poll_timeout_seconds,
    )

    def stop(_signum: int, _frame: object) -> None:
        watcher.stop()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        LOG.info("watcher started")
        return watcher.run_forever()
    finally:
        lock.release()
        LOG.info("watcher stopped")


if __name__ == "__main__":
    raise SystemExit(main())
