"""Global child-process reaper.

The service runs as a single process and may supervise several builds at
once.  Every build starts its processes in a dedicated process group, but
all of them are direct (or, after the leader dies, reparented) children of
*this* process.

Python's ``subprocess``/``Popen.wait()`` only works for the specific PID it
created, and a plain ``os.waitpid(-1, ...)`` from one build would steal the
exit status of another build's children.  Instead one global reaper:

* installs itself as a child subreaper (Linux ``PR_SET_CHILD_SUBREAPER``) so
  grandchildren whose parent exits get reparented to us instead of PID 1;
* peeks at exited children with ``waitid(P_ALL, WNOWAIT)`` *before* reaping
  them, so the zombie's ``/proc/<pid>/stat`` can still tell us its process
  group (a child can exit and be reaped before any supervisor ever listed
  it, so membership cannot rely on polling alone);
* records every reaped PID's raw wait status both by PID and by process
  group;
* wakes polls at a short cadence, and offers ``flush()`` so a supervisor can
  force a sweep and know that every currently-waitable exit status has been
  recorded.

Build supervisors look exit statuses up there instead of calling waitpid
themselves, and settle each build against its own process group.
"""
from __future__ import annotations

import os
import signal
import threading
from typing import Optional

from .procfs import pgid_of

PR_SET_CHILD_SUBREAPER = 36


class Reaper:
    def __init__(self) -> None:
        self._statuses: dict[int, int] = {}
        self._groups: dict[int, dict[int, int]] = {}
        self._lock = threading.Lock()
        self._reap_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def install(self) -> None:
        """Become a subreaper and start the reaper thread.

        Reaping is poll-driven (WNOHANG) so it also works when signal
        handlers cannot be installed, e.g. when the app's lifespan runs in a
        non-main thread under TestClient.  When we are on the main thread a
        SIGCHLD handler additionally wakes the poller immediately.
        """
        try:
            import ctypes

            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            rc = libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
            if rc != 0:  # pragma: no cover - environment dependent
                errno = ctypes.get_errno()
                raise OSError(errno, os.strerror(errno))
        except (OSError, AttributeError):  # pragma: no cover - non-Linux
            # Without subreaper semantics orphaned grandchildren are reparented
            # to PID 1; the group-based liveness check still handles them.
            pass

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGCHLD, lambda *_: self._wake.set())
        self._thread = threading.Thread(
            target=self._run, name="child-reaper", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        # Poll at this cadence; SIGCHLD (when available) only shortens it.
        poll = 0.1
        while not self._stop.is_set():
            self._sweep()
            self._wake.wait(timeout=poll)
            self._wake.clear()

    def _sweep(self) -> None:
        with self._reap_lock:
            self._reap_all()

    def _reap_all(self) -> None:
        """Reap every exited child, attributing it to its process group.

        ``waitid(..., WNOWAIT)`` only peeks: the child stays a zombie, so its
        ``/proc`` entry (and therefore its pgid) is still readable.  Only
        then do we consume the status.  This also captures members that exit
        before a supervisor ever sees them in ``/proc``.
        """
        while True:
            try:
                info = os.waitid(
                    os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT
                )
            except ChildProcessError:
                return  # no children at all
            except InterruptedError:
                continue
            if info is None or info.si_pid == 0:
                return  # no exited child ready
            pid = info.si_pid
            # Read the pgid while the process is still parked as a zombie.
            pgid = pgid_of(pid)
            try:
                _, status = os.waitpid(pid, 0)
            except ChildProcessError:
                # Someone else consumed it (should not happen: all waiters
                # are serialized by _reap_lock and Popen.wait() is never
                # used); drop this peek and keep going.
                continue
            with self._lock:
                self._statuses[pid] = status
                if pgid is not None:
                    self._groups.setdefault(pgid, {})[pid] = status

    def exit_status(self, pid: int) -> Optional[int]:
        """Return raw wait status for *pid* once reaped, else None."""
        with self._lock:
            return self._statuses.get(pid)

    def group_statuses(self, pgid: int) -> dict[int, int]:
        """Raw exit statuses of every reaped member of *pgid*, by PID."""
        with self._lock:
            return dict(self._groups.get(pgid, {}))

    def discard_group(self, pgid: int) -> None:
        """Forget a finished group's bookkeeping (its result is snapshotted)."""
        with self._lock:
            statuses = self._groups.pop(pgid, None)
            if statuses:
                for pid in statuses:
                    self._statuses.pop(pid, None)

    def flush(self, timeout: float = 5.0) -> bool:
        """Force a reap sweep and wait for it to finish.

        Supervisors call this once a group looks empty: any member that
        already exited must have its status recorded before the build is
        settled.  Returns False if another sweep held the lock too long.
        """
        if not self._reap_lock.acquire(timeout=timeout):
            return False
        try:
            self._reap_all()
        finally:
            self._reap_lock.release()
        return True

    def shutdown(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        # Final best-effort sweep.
        try:
            self._sweep()
        except Exception:  # pragma: no cover - defensive
            pass


# Process a raw wait status into a small JSON-friendly description.
def describe_status(raw: int) -> dict:
    if os.WIFEXITED(raw):
        return {"kind": "exit", "code": os.WEXITSTATUS(raw)}
    if os.WIFSIGNALED(raw):
        sig = os.WTERMSIG(raw)
        return {"kind": "signal", "signal": sig, "name": signal.Signals(sig).name}
    return {"kind": "unknown", "raw": raw}  # pragma: no cover


def exit_reason(info: dict) -> str:
    """Human-readable reason for a non-zero member exit."""
    if info.get("kind") == "exit":
        return f"exit code {info.get('code')}"
    if info.get("kind") == "signal":
        return f"terminated by signal {info.get('signal')} ({info.get('name')})"
    return f"unknown wait status {info.get('raw')!r}"  # pragma: no cover
