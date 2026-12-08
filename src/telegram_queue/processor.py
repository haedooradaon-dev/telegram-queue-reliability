from __future__ import annotations

import logging
import signal
import time
from typing import Any, Callable, Protocol

from .config import Config
from .queue import DurableQueue
from .single_instance import SingleInstanceLock
from .telegram_api import TelegramClient

LOG = logging.getLogger("telegram_queue.processor")
OWNER = "processor"


class MessageClient(Protocol):
    def send_message(self, chat_id: int, text: str) -> Any: ...
    def send_chat_action(self, chat_id: int, action: str = "typing") -> Any: ...


Handler = Callable[[dict[str, Any], MessageClient], bool]


def _message(update: dict[str, Any]) -> dict[str, Any]:
    message = update.get("message")
    return message if isinstance(message, dict) else {}


def demo_handler(update: dict[str, Any], client: MessageClient) -> bool:
    """Replace this small handler with application logic.

    Return True only after the work is complete. Returning False (or
    raising) releases the claim so the update can be retried. External
    side effects should be idempotent: this pattern provides
    at-least-once processing, not magical exactly-once delivery.
    """
    message = _message(update)
    chat = message.get("chat")
    if not isinstance(chat, dict) or not isinstance(chat.get("id"), int):
        return True  # Unsupported update shape: acknowledge and move on.

    chat_id = int(chat["id"])
    text = message.get("text")
    command = ""
    if isinstance(text, str):
        command = text.strip().split(maxsplit=1)[0].split("@", 1)[0].lower()

    client.send_chat_action(chat_id, "typing")
    if command == "/ping":
        client.send_message(chat_id, "pong")
    else:
        client.send_message(chat_id, "Received. The durable queue processor handled this update.")
    return True


class Processor:
    def __init__(
        self,
        queue: DurableQueue,
        client: MessageClient,
        *,
        handler: Handler = demo_handler,
        stale_seconds: int = 300,
        poll_seconds: int = 1,
    ) -> None:
        self.queue = queue
        self.client = client
        self.handler = handler
        self.stale_seconds = stale_seconds
        self.poll_seconds = poll_seconds
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True

    def run_once(self) -> bool:
        entry = self.queue.claim_next(OWNER, stale_seconds=self.stale_seconds)
        if entry is None:
            return False
        update_id = int(entry["update_id"])
        update = entry.get("update")
        if not isinstance(update, dict):
            self.queue.complete(update_id, owner=OWNER)
            return True
        try:
            handled = self.handler(update, self.client)
        except Exception as exc:
            LOG.exception("handler failed for update %s", update_id)
            self.queue.release(update_id, owner=OWNER, error_type=type(exc).__name__)
            return True
        if handled:
            self.queue.complete(update_id, owner=OWNER)
            LOG.info("completed update %s", update_id)
        else:
            self.queue.release(update_id, owner=OWNER, error_type="HandlerReturnedFalse")
            LOG.info("released update %s for retry", update_id)
        return True

    def run_forever(self) -> int:
        while not self.stopped:
            worked = self.run_once()
            if not worked:
                time.sleep(self.poll_seconds)
        return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = Config.from_env()
    config.ensure_runtime_dir()
    lock = SingleInstanceLock(config.queue_dir / "processor.pid")
    if not lock.acquire():
        LOG.error("processor already running")
        return 1

    processor = Processor(
        DurableQueue(config.queue_path),
        TelegramClient(config.token),
        stale_seconds=config.claim_stale_seconds,
        poll_seconds=config.processor_poll_seconds,
    )

    def stop(_signum: int, _frame: object) -> None:
        processor.stop()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        LOG.info("processor started")
        return processor.run_forever()
    finally:
        lock.release()
        LOG.info("processor stopped")


if __name__ == "__main__":
    raise SystemExit(main())
