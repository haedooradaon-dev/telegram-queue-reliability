from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from telegram_queue.queue import DurableQueue
from telegram_queue.state import OffsetStore
from telegram_queue.watcher import Watcher


def fake_update(update_id: int, text: str = "/ping") -> dict:
    return {
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": 1767225600,
            "chat": {"id": 424242, "type": "private"},
            "from": {"id": 424242, "is_bot": False, "first_name": "Example"},
            "text": text,
        },
    }


class QueueTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.queue = DurableQueue(self.root / "pending.jsonl")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_append_deduplicates_and_complete_leaves_tombstone(self) -> None:
        self.assertTrue(self.queue.append(fake_update(1)))
        self.assertFalse(self.queue.append(fake_update(1)))

        claimed = self.queue.claim_next("worker-a")
        self.assertIsNotNone(claimed)
        assert claimed is not None
        self.assertEqual(claimed["update_id"], 1)
        self.assertTrue(self.queue.complete(1, owner="worker-a"))

        # A crash-redelivery after completion is still deduplicated.
        self.assertFalse(self.queue.append(fake_update(1)))
        self.assertEqual(self.queue.entries(), [])
        self.assertEqual(self.queue.entries(include_done=True)[0]["status"], "done")

    def test_claim_is_atomic_between_queue_instances(self) -> None:
        other = DurableQueue(self.root / "pending.jsonl")
        self.queue.append(fake_update(2))
        first = self.queue.claim_next("worker-a")
        second = other.claim_next("worker-b")
        self.assertIsNotNone(first)
        self.assertIsNone(second)

    def test_release_and_stale_claim_recovery(self) -> None:
        self.queue.append(fake_update(3))
        claimed = self.queue.claim_next("worker-a", now=100.0)
        self.assertIsNotNone(claimed)
        self.assertIsNone(self.queue.claim_next("worker-b", stale_seconds=30, now=120.0))

        recovered = self.queue.claim_next("worker-b", stale_seconds=30, now=131.0)
        self.assertIsNotNone(recovered)
        assert recovered is not None
        self.assertEqual(recovered["claimed_by"], "worker-b")
        self.assertEqual(recovered["attempts"], 2)

        self.assertTrue(self.queue.release(3, owner="worker-b", error_type="ExampleError"))
        entries = self.queue.entries()
        self.assertEqual(entries[0]["status"], "pending")
        self.assertEqual(entries[0]["last_error_type"], "ExampleError")

    def test_claim_survives_worker_process_death(self) -> None:
        self.queue.append(fake_update(4))
        ready = self.root / "worker-ready"
        src = Path(__file__).resolve().parents[1] / "src"
        code = """
import sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from telegram_queue.queue import DurableQueue
queue = DurableQueue(Path(sys.argv[2]))
entry = queue.claim_next('doomed-worker')
assert entry is not None
Path(sys.argv[3]).write_text('ready')
time.sleep(60)
"""
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                code,
                str(src),
                str(self.root / "pending.jsonl"),
                str(ready),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists(), "worker did not claim the entry")
            process.kill()
            process.wait(timeout=5)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

        recovered = self.queue.claim_next("recovery-worker", stale_seconds=0)
        self.assertIsNotNone(recovered)
        assert recovered is not None
        self.assertEqual(recovered["update_id"], 4)
        self.assertEqual(recovered["claimed_by"], "recovery-worker")


class FakeClient:
    def __init__(self, updates: list[dict]) -> None:
        self.updates = updates
        self.sent: list[tuple[int, str]] = []

    def get_updates(self, *, offset: int, timeout: int) -> list[dict]:
        return [u for u in self.updates if int(u["update_id"]) >= offset]

    def send_message(self, chat_id: int, text: str) -> dict:
        self.sent.append((chat_id, text))
        return {"ok": True}


class FailingQueue:
    def append(self, _update: dict) -> bool:
        raise OSError("simulated disk failure")


class WatcherTests(unittest.TestCase):
    def test_offset_advances_only_after_durable_enqueue(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            offsets = OffsetStore(root / "offset.json")
            watcher = Watcher(FakeClient([fake_update(10)]), FailingQueue(), offsets)  # type: ignore[arg-type]
            with self.assertRaises(OSError):
                watcher.run_once()
            self.assertEqual(offsets.load(), 0)
            self.assertEqual(watcher.offset, 0)

    def test_redelivery_is_deduplicated_and_offset_is_saved(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            queue = DurableQueue(root / "pending.jsonl")
            offsets = OffsetStore(root / "offset.json")
            client = FakeClient([fake_update(11)])
            watcher = Watcher(client, queue, offsets)
            self.assertEqual(watcher.run_once(), 1)

            # Simulate a crash after enqueue but before the next poll:
            # reset only the in-memory offset and redeliver the update.
            watcher.offset = 0
            offsets.save(0)
            self.assertEqual(watcher.run_once(), 1)
            self.assertEqual(len(queue.entries()), 1)
            self.assertEqual(offsets.load(), 11)


if __name__ == "__main__":
    unittest.main()
