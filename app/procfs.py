"""Helpers for inspecting process groups via /proc."""
from __future__ import annotations

import os


def stat_fields(pid: int) -> tuple[str, int, int] | None:
    """Return ``(state, ppid, pgrp)`` for *pid*, or None if unavailable.

    /proc/<pid>/stat layout is ``pid (comm) state ppid pgrp ...`` and the
    comm field may contain spaces/parens, so split around the last ``)``.
    """
    try:
        with open(f"/proc/{pid}/stat", "r") as fh:
            stat = fh.read()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None
    right = stat.rfind(")")
    if right == -1:
        return None
    fields = stat[right + 2:].split()
    # fields[0] = state, fields[1] = ppid, fields[2] = pgrp
    if len(fields) < 3:
        return None
    try:
        return fields[0], int(fields[1]), int(fields[2])
    except ValueError:
        return None


def pgid_of(pid: int) -> int | None:
    """Process-group id of *pid* (also works while it is a zombie)."""
    fields = stat_fields(pid)
    return None if fields is None else fields[2]


def group_pids(pgid: int) -> list[int]:
    """Return PIDs currently in process group *pgid*.

    Zombies are included: they still occupy a PID until their parent reaps
    them, so they count as "not fully gone" for shutdown accounting.
    """
    pids: list[int] = []
    try:
        entries = os.listdir("/proc")
    except FileNotFoundError:  # pragma: no cover - non-Linux fallback
        return pids
    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        fields = stat_fields(pid)
        if fields is None:
            continue
        if fields[2] == pgid:
            pids.append(pid)
    return pids


def group_alive(pgid: int) -> bool:
    return bool(group_pids(pgid))
