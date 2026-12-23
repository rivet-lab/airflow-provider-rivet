"""The result of one check and what every check shares: the folder probe, the connect step with its retries, the optional import."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from time import sleep
from typing import Any

PASS, WARN, FAIL, SKIP = "PASS", "WARN", "FAIL", "SKIP"
CONNECT_TRIES = 3


@dataclass(frozen=True)
class Check:
    """One check's outcome: what was checked, PASS / WARN / FAIL / SKIP, what was found, and what to change."""

    name: str
    status: str
    detail: str
    fix: str = ""

    def line(self) -> str:
        """`PASS state database: ...`, with `-> fix: ...` when there is something to change."""
        fix = f" -> fix: {self.fix}" if self.fix and self.status != PASS else ""
        return f"{self.status:<4} {self.name}: {self.detail}{fix}"


def write_probe(folder: Path) -> None:
    """Create and remove a file in `folder`; OSError when this process cannot."""
    handle, probe = tempfile.mkstemp(dir=folder, prefix=".rivet-airflow-probe-")
    os.close(handle)
    os.unlink(probe)


def not_writable(folder: Path, exc: OSError) -> tuple[str, str]:
    """What a failed `write_probe` found (who this process is, who owns the nearest existing folder) and the remedy."""
    owner = next((p for p in (folder, *folder.parents) if p.exists()), folder)
    st = owner.stat()
    uid, gid = os.getuid(), os.getgid()
    found = (
        f"{folder} is not writable by this worker (uid {uid}, gid {gid}: {exc.strerror or exc}); {owner} is owned by uid "
        f"{st.st_uid}, gid {st.st_gid}, mode {st.st_mode & 0o7777:o}"
    )
    fix = (
        f"on the host, `sudo chown -R {uid}:0 <folder> && sudo chmod -R g+w <folder>` (the official Airflow image runs as "
        "AIRFLOW_UID, 50000 by default, in group 0), not a world-writable folder"
    )
    return found, fix


def folder(name: str, path: Path, must_exist: bool = False) -> Check:
    """Whether this worker can create a file in `path` or its nearest existing parent; a `must_exist` one is never made."""
    if must_exist and not path.is_dir():
        return Check(
            name, FAIL, f"{path} does not exist on this worker", "mount the volume at this path in every Airflow service"
        )
    probe_dir = next((p for p in (path, *path.parents) if p.exists()), path)
    try:
        write_probe(probe_dir)
    except OSError as exc:
        return Check(name, FAIL, *not_writable(probe_dir, exc))
    return Check(name, PASS, f"{path} is writable" if probe_dir == path else f"{probe_dir} is writable; {path} is created there")


def connect_to(connect: Callable[[Any], Any], target: Any) -> Any:
    """`connect(target)`, tried `CONNECT_TRIES` times 1s, 2s, ... apart; the last failure is raised."""
    for attempt in range(1, CONNECT_TRIES):
        try:
            return connect(target)
        except Exception:
            sleep(attempt)
    return connect(target)


def reached_or_failed(name: str, connect: Callable[[Any], Any], target: Any, where: str, fix: str) -> tuple[Any, list[Check]]:
    """The connection `connect_to` makes, or a FAIL check named `name` that says where it could not connect and what to do."""
    try:
        return connect_to(connect, target), []
    except Exception as exc:
        return None, [Check(name, FAIL, f"cannot connect to {where} after {CONNECT_TRIES} tries ({type(exc).__name__})", fix)]


def optional_modules(*modules: str) -> Any:
    """The first of `modules` this worker can import, or None."""
    for module in modules:
        try:
            return __import__(module, fromlist=["_"])  # pragma: no mutate - any non-empty fromlist returns the module itself
        except ImportError:
            continue
    return None


def first_value(cur: Any, sql: str) -> Any:
    """The first value of a query, or None when the server refuses it (an unknown variable on an older MySQL)."""
    try:
        cur.execute(sql)
        row = cur.fetchone()
    except Exception:
        return None
    return row[0] if row else None


def fetch_rows(cur: Any, sql: str) -> list[Any]:
    """Every row of a query, or none when the server refuses it."""
    try:
        cur.execute(sql)
        return list(cur.fetchall() or [])
    except Exception:
        return []


def failed(checks: Sequence[Check]) -> list[Check]:
    """The checks that failed."""
    return [c for c in checks if c.status == FAIL]


def summary(checks: Sequence[Check]) -> Mapping[str, int]:
    """How many checks ended each way."""
    return {s: sum(1 for c in checks if c.status == s) for s in (PASS, WARN, FAIL, SKIP)}


def value_of(args: Sequence[str], flag: str) -> str | None:
    """The value a command line gives `flag` (`--flag value` or `--flag=value`); the last one wins."""
    value = None
    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            value = args[i + 1]
        elif arg.startswith(f"{flag}="):
            value = arg.partition("=")[2]
    return value
