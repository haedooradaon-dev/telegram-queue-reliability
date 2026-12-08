from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from .config import Config
from .single_instance import SingleInstanceLock

LOG = logging.getLogger("telegram_queue.watchdog")


@dataclass(frozen=True)
class Component:
    name: str
    module: str
    pidfile: Path
    logfile: Path


def read_cmdline(pid: int) -> list[str] | None:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return None
    return [part.decode(errors="ignore") for part in raw.split(b"\0") if part]


def process_start_ticks(pid: int) -> int:
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().split()
        return int(fields[21])
    except (OSError, ValueError, IndexError):
        return 0


def find_candidates(module: str) -> list[int]:
    candidates: list[int] = []
    proc = Path("/proc")
    if not proc.exists():
        return candidates
    for child in proc.iterdir():
        if not child.name.isdigit():
            continue
        pid = int(child.name)
        if pid == os.getpid():
            continue
        args = read_cmdline(pid)
        if not args:
            continue
        if "-m" in args and module in args:
            candidates.append(pid)
    return candidates


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def terminate(pid: int, name: str) -> bool:
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError as exc:
        LOG.warning("could not SIGTERM duplicate %s pid=%s: %s", name, pid, type(exc).__name__)
        return False
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return True
        time.sleep(0.1)
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        return False
    time.sleep(0.2)
    return not pid_alive(pid)


class Watchdog:
    """Keep exactly one watcher and one processor alive.

    This is a small Linux watchdog, not a replacement for systemd in a
    production deployment. It heals stale pidfiles, removes duplicates,
    and restarts missing components. It never calls Telegram.
    """

    def __init__(self, config: Config, project_root: Path) -> None:
        self.config = config
        self.project_root = project_root
        runtime = config.queue_dir
        self.components = [
            Component(
                "watcher",
                "telegram_queue.watcher",
                runtime / "watcher.pid",
                runtime / "watcher.log",
            ),
            Component(
                "processor",
                "telegram_queue.processor",
                runtime / "processor.pid",
                runtime / "processor.log",
            ),
        ]
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True

    def _read_pidfile(self, path: Path) -> int | None:
        try:
            return int(path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None

    def _start(self, component: Component) -> int | None:
        env = os.environ.copy()
        src = str(self.project_root / "src")
        env["PYTHONPATH"] = src + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        component.logfile.parent.mkdir(parents=True, exist_ok=True)
        log_handle = component.logfile.open("ab")
        try:
            process = subprocess.Popen(
                [sys.executable, "-m", component.module],
                cwd=self.project_root,
                env=env,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError as exc:
            LOG.warning("failed to start %s: %s", component.name, type(exc).__name__)
            return None
        finally:
            log_handle.close()
        LOG.info("restarted %s pid=%s", component.name, process.pid)
        return process.pid

    def ensure(self, component: Component) -> None:
        candidates = find_candidates(component.module)
        pidfile_pid = self._read_pidfile(component.pidfile)
        keep: int | None = None

        if pidfile_pid is not None and pidfile_pid in candidates:
            keep = pidfile_pid
        elif candidates:
            keep = max(candidates, key=lambda pid: (process_start_ticks(pid), pid))
            component.pidfile.write_text(f"{keep}\n", encoding="utf-8")
            LOG.info("%s pidfile healed; kept pid=%s", component.name, keep)

        for pid in sorted(candidates):
            if pid == keep:
                continue
            if terminate(pid, component.name):
                LOG.info("removed duplicate %s pid=%s", component.name, pid)
            else:
                LOG.warning("failed to remove duplicate %s pid=%s", component.name, pid)

        if keep is None:
            self._start(component)

    def run_forever(self) -> int:
        while not self.stopped:
            for component in self.components:
                try:
                    self.ensure(component)
                except Exception:
                    LOG.exception("watchdog check failed for %s", component.name)
            time.sleep(self.config.watchdog_interval_seconds)
        return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = Config.from_env(require_token=False)
    config.ensure_runtime_dir()
    project_root = Path(os.environ.get("APP_ROOT", Path.cwd())).expanduser().resolve()
    lock = SingleInstanceLock(config.queue_dir / "watchdog.pid")
    if not lock.acquire():
        LOG.error("watchdog already running")
        return 1
    watchdog = Watchdog(config, project_root)

    def stop(_signum: int, _frame: object) -> None:
        watchdog.stop()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        LOG.info("watchdog started")
        return watchdog.run_forever()
    finally:
        lock.release()
        LOG.info("watchdog stopped")


if __name__ == "__main__":
    raise SystemExit(main())
