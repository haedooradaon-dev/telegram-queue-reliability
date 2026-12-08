# Telegram Queue Reliability — Haedara Daon, Salamiyah

A small, sanitized reliability pattern for Telegram bots that must keep working on hosts that restart, lose sessions, or kill background processes.

Full production case study: [haedara-dev.vercel.app/projects/telegram-assistant](https://haedara-dev.vercel.app/projects/telegram-assistant)

## The problem

The production bot behind this pattern ran on a host that could restart roughly every two hours. Three failure modes mattered:

1. **Message loss** — an update acknowledged before it was safely stored could disappear during a restart.
2. **HTTP 409 conflicts** — Telegram terminates competing `getUpdates` long polls when more than one consumer is active.
3. **Stuck work** — a processor could die after claiming an update, leaving it neither answered nor retryable.

The design goal was not “never crash.” It was: **crash anywhere, lose nothing, recover automatically.**

## Architecture

```text
Telegram
   │
   ▼
Watcher ── the only getUpdates consumer
   │        append + fsync before offset advances
   ▼
pending.jsonl ── durable JSONL queue
   │        flock + atomic claim + stale-claim recovery
   ▼
Processor ── separate worker; completes or releases each claim
   │
   ▼
Telegram replies

Watchdog ── keeps exactly one watcher and one processor alive
Daemonize ── optional double-fork launcher for session-based hosts
```

## Reliability rules

### 1. One `getUpdates` consumer

Only `telegram_queue.watcher` calls `getUpdates`. The processor and watchdog never poll Telegram. A lifetime file lock prevents a second watcher from starting, removing the usual source of 409 conflicts.

### 2. Durable before acknowledged

For ordinary updates, the watcher:

1. appends the full update to `pending.jsonl`;
2. flushes and `fsync`s the file and its directory;
3. only then saves the new Telegram offset.

If the process dies between steps 2 and 3, Telegram redelivers the update and the queue deduplicates it by `update_id`.

### 3. Atomic claims

The processor claims work under an exclusive `flock`. A claim is written through a temporary file, fsynced, and installed with atomic `os.replace`. Two workers cannot claim the same entry.

### 4. Recovery after process death

A claimed entry records its owner and claim time. If the worker dies, the entry remains visible as `processing`; after the stale-claim interval, another worker can claim it. Failed handlers release the claim immediately.

Completed updates remain as bounded tombstones. That makes crash-redelivery deduplication work even if completion happened before the offset write was observed by a restarted watcher.

### 5. Supervision

The watchdog checks pidfiles against live `/proc` command lines, heals stale pidfiles, removes duplicates, and restarts missing components. The optional daemonizer uses the standard double-fork + `setsid` pattern so a daemon is re-parented to PID 1 and survives the launching session tree.

## Production result

In production, this pattern survived **44 restarts with zero lost messages**, and a live end-to-end test produced a reply in **52 seconds**.

## Delivery semantics

This is an **at-least-once** pattern. If a handler performs an external side effect and the process dies before completion is recorded, the update may be retried. Handlers should therefore make side effects idempotent where possible.

The queue stores complete Telegram updates so a separate processor can work without calling `getUpdates`. Treat the runtime directory as private data: keep it outside the repository, restrict permissions, and never log message text or tokens.

## Run the demo

Python 3.10+ and Linux are required. There are no third-party runtime dependencies.

```bash
cp .env.example .env
# Edit .env and set TELEGRAM_BOT_TOKEN, then export it in your shell
# or process manager.

PYTHONPATH=src python -m telegram_queue.watcher
PYTHONPATH=src python -m telegram_queue.processor
```

Run the watchdog instead of starting both manually:

```bash
PYTHONPATH=src APP_ROOT="$PWD" python -m telegram_queue.watchdog
```

Optional daemonized launch:

```bash
PYTHONPATH=src python -m telegram_queue.daemonize \
  --cwd "$PWD" \
  --pidfile .runtime/watchdog-daemon.pid \
  --log-file .runtime/watchdog-daemon.log \
  -- env PYTHONPATH="$PWD/src" APP_ROOT="$PWD" \
     python -m telegram_queue.watchdog
```

Send `/ping` to the bot. The demo processor replies `pong`; replace `demo_handler` in `src/telegram_queue/processor.py` with application logic.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | required | Bot token; environment only |
| `QUEUE_DIR` | `.runtime` | Private queue, offset, pid, and log directory |
| `POLL_TIMEOUT_SECONDS` | `25` | Telegram long-poll timeout |
| `PROCESSOR_POLL_SECONDS` | `1` | Processor idle interval |
| `CLAIM_STALE_SECONDS` | `300` | Age at which a processing claim can be recovered |
| `WATCHDOG_INTERVAL_SECONDS` | `15` | Watchdog check interval |
| `APP_ROOT` | current directory | Project root used by the watchdog |

## Tests

The tests use only the standard library and also run under pytest:

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
# or
PYTHONPATH=src pytest -q
```

They cover deduplication, atomic claiming, release and stale-claim recovery, recovery after killing a worker process mid-claim, and the watcher's “offset only after durable enqueue” rule.

## Structure

```text
src/telegram_queue/
  watcher.py          Single getUpdates consumer
  queue.py            Durable JSONL queue and atomic claims
  processor.py        Separate retryable worker
  watchdog.py         Duplicate removal and restart supervision
  daemonize.py        Double-fork daemon launcher
  state.py            Atomic Telegram offset storage
  single_instance.py  Lifetime flock + pidfile guard
  telegram_api.py     Minimal standard-library Bot API client
  config.py           Environment configuration
tests/
  test_queue.py       Queue, recovery, and watcher tests
examples/
  fake_update.json    Clearly fictional example update
```

## License

MIT — see [LICENSE](LICENSE).
