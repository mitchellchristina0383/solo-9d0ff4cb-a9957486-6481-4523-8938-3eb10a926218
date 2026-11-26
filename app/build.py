"""Per-build supervisor.

A *build* is a process group created with ``start_new_session=True``.  One
supervisor thread per build owns the whole lifecycle:

* records every group member it observes (the leader may exit while children
  live on, so membership is tracked by process group, not by PID);
* pumps stdout/stderr through separate 32 KiB tail buffers (reading continues
  for as long as any group member holds the pipe open);
* waits for either natural group exit or a cancellation request;
* on cancellation: notifies the whole group (SIGTERM), waits out a grace
  period, then force-kills survivors (SIGKILL);
* finishes only after the whole group has exited *and* both pipes reached EOF.

Settlement is per group, never per leader: an uncancelled build succeeds only
when **every** member reaped with exit code 0.  Any member that exited with a
non-zero code or was killed by a signal makes the build fail, and the member's
PID and exit reason are reported.  A cancelled build keeps the cancellation
rules (its terminal state is ``cancelled`` regardless of member exit codes).

Cancellation is idempotent: the API may be called any number of times but the
shutdown sequence runs exactly once, and every caller observes the same
shared progress record.
"""
from __future__ import annotations

import fcntl
import logging
import os
import select
import signal
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .buffers import TailBuffer
from .procfs import group_pids
from .reaper import Reaper, describe_status, exit_reason

logger = logging.getLogger("buildsvc.build")

TAIL_MAX = 32 * 1024
POLL_INTERVAL = 0.05
READER_JOIN_TIMEOUT = 10.0
KILL_WAIT_TIMEOUT = 10.0
READY_TIMEOUT = 15.0
READY_MARKER = b"READY"

# Build lifecycle states.
RUNNING = "running"
CANCELLING = "cancelling"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"
TERMINAL_STATES = {SUCCEEDED, FAILED, CANCELLED}


def _set_nonblocking(fd: int) -> None:
    flags = fcntl.fcntl(fd, fcntl.F_GETFL)
    fcntl.fcntl(fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)


@dataclass
class CancellationInfo:
    grace_seconds: float
    requested_at: float
    notified_at: Optional[float] = None
    force_killed_at: Optional[float] = None
    forced: Optional[bool] = None  # None = sequence not finished yet
    note: Optional[str] = None
    log_streams_closed: Optional[bool] = None


@dataclass
class Build:
    build_id: str
    scenario: str
    command: list[str]
    reaper: Reaper
    grace_default: float = 5.0
    stdout: TailBuffer = field(default_factory=lambda: TailBuffer(TAIL_MAX))
    stderr: TailBuffer = field(default_factory=lambda: TailBuffer(TAIL_MAX))
    state: str = RUNNING
    pid: Optional[int] = None
    pgid: Optional[int] = None
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    leader_exit: Optional[dict] = None
    error: Optional[str] = None
    cancel: Optional[CancellationInfo] = None
    failed_members: list[dict] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._proc: Optional[subprocess.Popen] = None
        self._out_raw = None
        self._err_raw = None
        self._out_fd: Optional[int] = None
        self._err_fd: Optional[int] = None
        self._cancel_event = threading.Event()
        self._ready_event = threading.Event()
        self._ready_lock = threading.Lock()
        self._ready_count = 0
        self._done_event = threading.Event()
        self._supervisor: Optional[threading.Thread] = None
        self._stdout_thread: Optional[threading.Thread] = None
        self._stderr_thread: Optional[threading.Thread] = None
        # PID -> exit description (None until a status is known).
        self._members: dict[int, Optional[dict]] = {}
        self._members_lock = threading.Lock()
        self._snapshot_lock = threading.Lock()

    # ------------------------------------------------------------------ start
    def start(self) -> None:
        self.started_at = time.time()
        self._proc = subprocess.Popen(
            self.command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,  # new process group, group id == leader pid
            close_fds=True,
        )
        self.pid = self._proc.pid
        self.pgid = self._proc.pid
        # The leader itself is a member from the very first moment.
        self._record_members([self.pid])
        # Detach the Python buffered wrappers and read at the OS level instead:
        # BufferedReader.read() on a pipe performs an internal readahead that
        # asks for more bytes than are currently available and blocks inside
        # pipe_read until EOF, so a reader thread would observe nothing while
        # the process is alive even though data is sitting in the pipe.
        # select + non-blocking os.read returns data as soon as it arrives.
        self._out_raw = self._proc.stdout.detach()
        self._err_raw = self._proc.stderr.detach()
        self._out_fd = self._out_raw.fileno()
        self._err_fd = self._err_raw.fileno()
        _set_nonblocking(self._out_fd)
        _set_nonblocking(self._err_fd)
        self._stdout_thread = threading.Thread(
            target=self._pump,
            args=(self._out_fd, self._out_raw, self.stdout, "stdout", True),
            name=f"{self.build_id}-stdout",
            daemon=True,
        )
        self._stderr_thread = threading.Thread(
            target=self._pump,
            args=(self._err_fd, self._err_raw, self.stderr, "stderr", False),
            name=f"{self.build_id}-stderr",
            daemon=True,
        )
        self._stdout_thread.start()
        self._stderr_thread.start()
        self._supervisor = threading.Thread(
            target=self._supervise, name=f"{self.build_id}-supervisor", daemon=True
        )
        self._supervisor.start()

    def _pump(self, fd: int, raw, buffer: TailBuffer, label: str, watch_ready: bool) -> None:
        """Drain one pipe into its tail buffer until EOF.

        Uses select + non-blocking os.read so data is delivered immediately
        instead of being held by buffered-reader readahead for the pipe's
        lifetime.  Returns only when every writer closed the pipe (EOF),
        which is why the supervisor joins these threads before reporting the
        build as finished.
        """
        try:
            while True:
                ready, _, _ = select.select([fd], [], [], 1.0)
                if not ready:
                    continue
                try:
                    data = os.read(fd, 65536)
                except BlockingIOError:
                    continue
                except OSError as exc:
                    logger.warning(
                        "read error on %s of %s: %s", label, self.build_id, exc
                    )
                    return
                if not data:
                    return  # EOF: all group members closed this stream
                buffer.append(data)
                if watch_ready and not self._ready_event.is_set():
                    # Count READY markers seen across the whole stream so that
                    # every group member (leader plus any same-group children)
                    # must announce readiness.  A member only prints READY after
                    # installing its own SIGTERM handler, so signalling cannot
                    # hit a process still running with default disposition.
                    new_markers = data.count(READY_MARKER)
                    if new_markers:
                        with self._ready_lock:
                            self._ready_count += new_markers
                        if self._is_group_ready():
                            self._ready_event.set()
        except Exception:  # pragma: no cover - defensive
            logger.exception("log pump failed on %s of %s", label, self.build_id)
        finally:
            try:
                raw.close()  # closes the fd exactly once
            except OSError:  # pragma: no cover
                pass
            # If the process dies before printing READY unblock any waiter.
            self._ready_event.set()

    # ------------------------------------------------------------- supervision
    def _is_group_ready(self) -> bool:
        """Every currently-live group member has announced readiness.

        The READY count is cumulative over the group's stdout, and the leader
        prints READY before spawning any child, so:

        * simple build: one member, one READY -> 1 >= 1;
        * main-exits-early: once the child prints READY there are two markers
          for (briefly) two members; after the leader exits, two markers still
          cover the single survivor.  A cancel can therefore never reach a
          member whose SIGTERM handler is not yet installed.
        """
        if self.pgid is None:
            return False
        return self._ready_count >= len(group_pids(self.pgid))

    def _record_members(self, pids: list[int]) -> None:
        """Remember every PID ever observed inside the build's group."""
        with self._members_lock:
            for pid in pids:
                self._members.setdefault(pid, None)

    def _supervise(self) -> None:
        try:
            assert self.pgid is not None
            while True:
                pids = group_pids(self.pgid)
                self._record_members(pids)
                if not pids:
                    break  # whole group is gone
                if self._cancel_event.is_set():
                    self._shutdown_group()
                    break
                self._cancel_event.wait(POLL_INTERVAL)

            # Whole group is gone: wait for the pipes to reach EOF so that all
            # output, including teardown errors, is captured before reporting.
            bounded = self._cancel_event.is_set()
            self._await_streams(bounded=bounded)
        except Exception:
            logger.exception("supervisor crashed for %s", self.build_id)
            self.error = "supervisor error: " + traceback_text()
        finally:
            self._finalize()

    def _shutdown_group(self) -> None:
        """Run exactly once per build: graceful notify, grace, then SIGKILL."""
        assert self.cancel is not None
        pgid = self.pgid
        # Remember every member before signalling them; a member that exits
        # quickly must still be attributable during settlement.
        self._record_members(group_pids(pgid))
        now = time.time()
        self.cancel.notified_at = now
        logger.info("build %s: notifying group %s (SIGTERM)", self.build_id, pgid)
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            # Every member exited between the liveness check and the signal.
            self.cancel.forced = False
            self.cancel.note = "group already gone at notify"
            return

        deadline = time.monotonic() + self.cancel.grace_seconds
        while time.monotonic() < deadline:
            if not group_pids(pgid):
                self.cancel.forced = False
                logger.info("build %s: group exited within grace", self.build_id)
                return
            time.sleep(POLL_INTERVAL)

        if not group_pids(pgid):
            self.cancel.forced = False
            return

        # Grace expired with live members: force-kill the whole group.
        self.cancel.forced = True
        self.cancel.force_killed_at = time.time()
        logger.warning(
            "build %s: grace expired, force-killing group %s", self.build_id, pgid
        )
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            self.cancel.forced = False
            return

        kill_deadline = time.monotonic() + KILL_WAIT_TIMEOUT
        while time.monotonic() < kill_deadline:
            if not group_pids(pgid):
                return
            time.sleep(POLL_INTERVAL)
        self.cancel.note = "group still visible in /proc after SIGKILL wait"

    def _await_streams(self, bounded: bool) -> None:
        """Wait until both log pumps saw EOF.

        For an uncancelled build this is unbounded: the group is gone, so its
        inherited write ends must close; terminal state is not published
        before the last byte is read.  For a cancelled build the wait is
        bounded so a pathological group that survived SIGKILL cannot wedge
        the supervisor; the outcome is recorded on the cancellation record.
        """
        deadline = time.monotonic() + READER_JOIN_TIMEOUT if bounded else None
        closed = True
        for thread in (self._stdout_thread, self._stderr_thread):
            if thread is None:
                continue
            while thread.is_alive():
                if deadline is None:
                    thread.join(timeout=1.0)
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    closed = False
                    break
                thread.join(timeout=remaining)
        if self.cancel is not None:
            self.cancel.log_streams_closed = closed
        if not closed:
            self.cancel.note = (  # type: ignore[union-attr]
                "log streams not closed within reader timeout"
            )

    def _finalize(self) -> None:
        assert self.pgid is not None
        pgid = self.pgid

        # Make sure every member that has already exited is recorded.  The
        # reaper attributes statuses by the process group read from the
        # zombie's /proc entry *before* reaping it, so members that exited
        # before the supervisor ever polled them are still counted here.
        self.reaper.flush()
        group_statuses = self.reaper.group_statuses(pgid)
        with self._members_lock:
            for pid, raw in group_statuses.items():
                self._members[pid] = describe_status(raw)
            members = dict(self._members)

        raw_leader = self.reaper.exit_status(self.pid) if self.pid is not None else None
        if raw_leader is not None:
            self.leader_exit = describe_status(raw_leader)
            # Stop Popen from complaining about an un-waited child; the global
            # reaper is the designated waiter for every PID.
            if self._proc is not None:
                if os.WIFEXITED(raw_leader):
                    self._proc.returncode = os.WEXITSTATUS(raw_leader)
                elif os.WIFSIGNALED(raw_leader):
                    self._proc.returncode = -os.WTERMSIG(raw_leader)

        # Settle against every process of the group this service reaped, not
        # just the leader.  Members whose status the service never obtained
        # (only possible if their own parent reaped them) are reported but
        # cannot be judged.
        failed: list[dict] = []
        reaped = 0
        for pid, info in sorted(members.items()):
            if info is None:
                continue
            reaped += 1
            ok = info.get("kind") == "exit" and info.get("code") == 0
            if not ok:
                failed.append(
                    {"pid": pid, "reason": exit_reason(info), "exit": info}
                )

        with self._snapshot_lock:
            self.finished_at = time.time()
            if self._cancel_event.is_set():
                # Cancellation keeps its original rules: the terminal state is
                # ``cancelled`` regardless of member exit codes (members exit
                # non-zero on SIGTERM by design).  Per-member exit details
                # remain visible under ``members``; nothing is blamed on a
                # failed build because this build was cancelled, not failed.
                self.failed_members = []
                self.state = CANCELLED
            elif reaped == 0:
                self.failed_members = []
                self.error = (
                    "build failed: no group member exit status was recorded"
                )
                self.state = FAILED
            elif failed:
                self.failed_members = failed
                self.error = "build failed: " + "; ".join(
                    f"pid {m['pid']} {m['reason']}" for m in failed
                )
                self.state = FAILED
            elif self.error is not None:
                # The supervisor itself crashed earlier; never call that a
                # success even if the group happened to exit 0.
                self.state = FAILED
            else:
                self.failed_members = []
                self.state = SUCCEEDED
        self.reaper.discard_group(pgid)
        self._done_event.set()
        logger.info("build %s finished: %s", self.build_id, self.state)

    # ------------------------------------------------------------------- API
    def request_cancel(self, grace_seconds: Optional[float] = None) -> CancellationInfo:
        """First call arms cancellation; later calls share its record.

        Blocks briefly until the build announced readiness (signal handlers
        installed); a cancel racing process startup must not hit the default
        SIGTERM disposition.
        """
        if self._cancel_event.is_set():
            return self.cancel  # type: ignore[return-value]
        ready = self._ready_event.wait(timeout=READY_TIMEOUT)
        note = None
        if not ready:
            if self.state in TERMINAL_STATES:
                # Build exited (e.g. crashed) before READY: nothing to shut
                # down; keep the record for observability without signalling.
                return CancellationInfo(
                    grace_seconds=float(
                        self.grace_default if grace_seconds is None else grace_seconds
                    ),
                    requested_at=time.time(),
                    note="build finished before readiness",
                )
            note = "ready marker not seen within timeout; proceeding anyway"
            logger.warning("build %s: %s", self.build_id, note)
        grace = self.grace_default if grace_seconds is None else grace_seconds
        self.cancel = CancellationInfo(
            grace_seconds=float(grace), requested_at=time.time(), note=note
        )
        if self.state not in TERMINAL_STATES:
            self.state = CANCELLING
        self._cancel_event.set()
        return self.cancel

    @property
    def cancellation_requested(self) -> bool:
        return self._cancel_event.is_set()

    def force_cancel(self, grace_seconds: Optional[float] = None) -> CancellationInfo:
        """Arm cancellation without the readiness handshake (shutdown path)."""
        if self._cancel_event.is_set():
            return self.cancel  # type: ignore[return-value]
        grace = self.grace_default if grace_seconds is None else grace_seconds
        self.cancel = CancellationInfo(
            grace_seconds=float(grace), requested_at=time.time(),
            note="service shutdown",
        )
        if self.state not in TERMINAL_STATES:
            self.state = CANCELLING
        self._cancel_event.set()
        return self.cancel

    def wait_done(self, timeout: Optional[float] = None) -> bool:
        return self._done_event.wait(timeout)

    def member_snapshot(self) -> list[dict]:
        with self._members_lock:
            members = dict(self._members)
        return [
            {"pid": pid, "exit": info}
            for pid, info in sorted(members.items())
        ]

    def snapshot(self) -> dict:
        with self._snapshot_lock:
            return {
                "build_id": self.build_id,
                "scenario": self.scenario,
                "command": self.command,
                "state": self.state,
                "pid": self.pid,
                "pgid": self.pgid,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "duration_seconds": (
                    round(
                        (self.finished_at or time.time())
                        - (self.started_at or 0.0),
                        3,
                    )
                ),
                "leader_exit": self.leader_exit,
                "members": self.member_snapshot(),
                "failed_members": list(self.failed_members),
                "error": self.error,
                "cancellation": _cancel_snapshot(self.cancel),
            }


def _cancel_snapshot(info: Optional[CancellationInfo]) -> Optional[dict]:
    if info is None:
        return None
    return {
        "requested_at": info.requested_at,
        "notified_at": info.notified_at,
        "grace_seconds": info.grace_seconds,
        "force_killed_at": info.force_killed_at,
        "forced": info.forced,
        "note": info.note,
        "log_streams_closed": info.log_streams_closed,
    }


def traceback_text() -> str:
    import traceback

    return traceback.format_exc(limit=3)


# --------------------------------------------------------------------- manager
class BuildManager:
    def __init__(self, reaper: Reaper, worker_path: Path) -> None:
        self._reaper = reaper
        self._worker_path = worker_path
        self._builds: dict[str, Build] = {}
        self._lock = threading.Lock()

    def create(
        self, scenario: list[str], grace_default: float, name: Optional[str]
    ) -> Build:
        build_id = name or f"build-{uuid.uuid4().hex[:12]}"
        command = [sys.executable, str(self._worker_path), *scenario]
        build = Build(
            build_id=build_id,
            scenario="+".join(scenario),
            command=command,
            reaper=self._reaper,
            grace_default=grace_default,
        )
        with self._lock:
            if build_id in self._builds:
                raise KeyError(build_id)
            self._builds[build_id] = build
        build.start()
        return build

    def get(self, build_id: str) -> Optional[Build]:
        return self._builds.get(build_id)

    def list_builds(self) -> list[Build]:
        return list(self._builds.values())

    def shutdown_all(self) -> None:
        """Best-effort cleanup on service shutdown.

        Does not wait on the readiness handshake: the process is going away
        anyway and a stuck READY must not delay process teardown.
        """
        for build in self._builds.values():
            if build.state in TERMINAL_STATES:
                continue
            build.force_cancel(grace_seconds=1.0)
        for build in self._builds.values():
            build.wait_done(timeout=KILL_WAIT_TIMEOUT + 5)
