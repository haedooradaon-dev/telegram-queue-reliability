#!/usr/bin/env python3
"""Daemonize a command with the classic double-fork pattern.

The first child creates a new session and forks again. The grandchild is
re-parented to PID 1, so killing the launching shell/session tree does
not kill the daemon. This is useful on small hosts without a user-level
service manager; prefer systemd or another supervisor where available.

Usage:
  python -m telegram_queue.daemonize [--cwd DIR] [--pidfile FILE]
      [--log-file FILE] -- command [args...]
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path


def daemonize(argv: list[str], *, cwd: Path, pidfile: Path | None, log_file: Path | None) -> int:
    if not argv:
        raise ValueError("a command is required")

    first_pid = os.fork()
    if first_pid > 0:
        _, status = os.waitpid(first_pid, 0)
        return 0 if os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0 else 1

    try:
        os.setsid()
    except OSError:
        pass

    second_pid = os.fork()
    if second_pid > 0:
        os._exit(0)

    os.umask(0o027)
    os.chdir(cwd)

    devnull_fd = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull_fd, 0)
    if devnull_fd > 2:
        os.close(devnull_fd)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_fd = os.open(log_file, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
        os.dup2(log_fd, 1)
        os.dup2(log_fd, 2)
        if log_fd > 2:
            os.close(log_fd)

    if pidfile is not None:
        pidfile.parent.mkdir(parents=True, exist_ok=True)
        pidfile.write_text(f"{os.getpid()}\n", encoding="utf-8")

    sys.stdout.flush()
    sys.stderr.flush()
    os.execvp(argv[0], argv)
    os._exit(127)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cwd", type=Path, default=Path.cwd())
    parser.add_argument("--pidfile", type=Path)
    parser.add_argument("--log-file", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("a command is required after --")
    return daemonize(
        command,
        cwd=args.cwd.expanduser().resolve(),
        pidfile=args.pidfile.expanduser() if args.pidfile else None,
        log_file=args.log_file.expanduser() if args.log_file else None,
    )


if __name__ == "__main__":
    raise SystemExit(main())
