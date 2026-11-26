#!/usr/bin/env python3
"""Sample "build" script used by the cancellation service.

Stdlib only.  The scenarios are flags and can be combined:

  --main-exits-early   main process starts a long-lived child in the same
                       process group, then exits immediately (the supervisor
                       must keep tracking the remaining group members)
  --ignore-term        SIGTERM is logged and ignored, so the grace period
                       expires and the supervisor has to SIGKILL
  --noisy-teardown     on SIGTERM, emit far more than 32 KiB on BOTH stdout
                       and stderr while shutting down (exercises continued
                       log reading during the wait and tail truncation)
  --child-exit-code N  with --main-exits-early: the spawned long-lived child
                       exits with code N (default 0) when its work finishes
  --duration N         natural lifetime in seconds (default 60)
  --child              internal: run as the long-lived child role

Every teardown also writes an error line on stderr ("收尾时报的错").
"""
from __future__ import annotations

import argparse
import signal
import subprocess
import sys
import time

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="sample build script")
    p.add_argument("--main-exits-early", action="store_true")
    p.add_argument("--ignore-term", action="store_true")
    p.add_argument("--noisy-teardown", action="store_true")
    p.add_argument("--child-exit-code", type=int, default=0)
    p.add_argument("--duration", type=float, default=60.0)
    p.add_argument("--child", action="store_true")
    p.add_argument("--teardown-lines", type=int, default=4000)
    return p.parse_args()


def log(msg: str, err: bool = False) -> None:
    stream = sys.stderr if err else sys.stdout
    print(f"[{time.strftime('%H:%M:%S')}] pid={_pid()} role={'child' if ARGS.child else 'main'}: {msg}",
          file=stream, flush=True)


def _pid() -> int:
    import os

    return os.getpid()


def make_handler(args: argparse.Namespace, state: dict):
    def handle_term(signum, frame) -> None:  # noqa: ANN001
        log(f"received signal {signum}, beginning teardown")
        if args.ignore_term:
            log("refusing to terminate (SIGTERM ignored); awaiting SIGKILL", err=True)
            return
        if args.noisy_teardown:
            # Far more than the 32 KiB tail limit, on both streams separately.
            log(f"emitting {args.teardown_lines} teardown lines on stdout and stderr")
            for i in range(args.teardown_lines):
                print(f"teardown-stdout line {i:06d}: " + "x" * 40, flush=True)
                print(f"teardown-stderr line {i:06d}: " + "y" * 40, file=sys.stderr, flush=True)
        # The error reported while wrapping up: a cancelled build's members
        # exit non-zero on SIGTERM by design.
        log("teardown error: cleanup step reported failure code 7", err=True)
        state["terminated"] = True
        raise SystemExit(1)
    return handle_term


def run_long_lived(args: argparse.Namespace, state: dict) -> int:
    """Run the work loop; return the exit code this role should use."""
    deadline = time.monotonic() + args.duration
    heartbeat = 0
    # Emit a line immediately so callers can confirm this role is alive and
    # its output is being drained without waiting for the first tick.
    log("role active; entering work loop")
    while time.monotonic() < deadline and not state["terminated"]:
        if heartbeat % 4 == 0:
            log(f"working... heartbeat={heartbeat}")
        heartbeat += 1
        time.sleep(0.25)
    if not state["terminated"]:
        log("work finished naturally")
        # A child may be asked to report failure *after* doing its work.  This
        # is the case the service must not hide behind an early, clean leader
        # exit: the group is only successful if every member ends with 0.
        if args.child and args.child_exit_code:
            log(f"child work finished; exiting with code {args.child_exit_code}",
                err=True)
            return args.child_exit_code
    return 0


def main() -> int:
    state = {"terminated": False}
    signal.signal(signal.SIGTERM, make_handler(ARGS, state))
    # Signal handlers are installed before announcing readiness, so a cancel
    # that races process startup can never hit the default SIGTERM action.
    log("build started")
    print("READY", flush=True)

    if not ARGS.child and ARGS.main_exits_early:
        child_cmd = [
            sys.executable,
            __file__,
            "--child",
            "--duration",
            str(ARGS.duration),
            "--child-exit-code",
            str(ARGS.child_exit_code),
        ]
        for flag in ("--ignore-term", "--noisy-teardown"):
            if getattr(ARGS, flag.lstrip("-").replace("-", "_")):
                child_cmd.append(flag)
        child = subprocess.Popen(child_cmd)
        log(f"spawned long-lived child pid={child.pid}; main process exiting now")
        return 0

    code = run_long_lived(ARGS, state)
    log(f"build exiting with code {code}")
    return code


if __name__ == "__main__":
    ARGS = parse_args()
    sys.exit(main())
