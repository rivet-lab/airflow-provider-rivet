"""The export, table and query-file locks of a task, and the two exceptions a wait for them ends in."""

from __future__ import annotations

import contextlib
import fcntl
import itertools
import os
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Protocol

from .codes import Code
from .events import Event
from .exports import named_exports
from .fsutil import LOCKS, WORK, private_dir
from .names import hashed_name, keyed_name, path_name, warehouse_table
from .result import SUBCOMMAND
from .source_key import source_identity


class LockRequest(Protocol):
    """What a lock reads of the task's request."""

    command: str
    export: str | None
    table: str | None
    config: str
    env: Any
    lock_wait: int


class LockPreflight(Protocol):
    """What a lock reads of the task's preflight."""

    state_dir: Path | None
    config: Any


class LockOwner(Protocol):
    """The task a lock is taken for: its request, preflight, event sink, stop probe and the descriptors it holds."""

    stopped: Callable[[], bool] | None

    @property
    def lock_fds(self) -> tuple[int, ...]:
        """The descriptors of the locks held."""
        ...

    @lock_fds.setter
    def lock_fds(self, fds: tuple[int, ...]) -> None: ...

    @property
    def req(self) -> LockRequest:
        """The task's request."""
        ...

    @property
    def pf(self) -> LockPreflight:
        """The task's preflight."""
        ...

    def emit(self, event: dict[str, Any], /) -> None:
        """Record one structured event."""
        ...


LOCK_POLL = 0.2
BUSY_CODE = Code.EXPORT_BUSY
LOCK_SCOPE = {"run": "run", "cdc_run": "run", "apply": "run", "load": "load", "compact": "load", "plan": None}


class Stopped(Exception):
    """Airflow asked the task to stop while no rivet process was running: the next step is not started (D40)."""

    def __init__(self, step: str) -> None:
        super().__init__(f"the task was stopped before rivet {step} started; rivet {step} was not run")
        self.step = step


class Busy(Exception):
    """The export's lock stayed held for `lock_wait` seconds: a try of this task, or a rivet process one left behind,
    still works on the export. No rivet process was started; the task is retried (G2)."""

    code = BUSY_CODE

    def __init__(self, lock: Path, unit: str, waited: int) -> None:
        super().__init__(
            f"[{BUSY_CODE}] the lock {lock} of {unit} stayed held for {waited} s: another try of this task, or a rivet "
            "process an earlier try left running, still works on it. rivet was not started; the task is retried"
        )


@contextlib.contextmanager
def query_files_lock(s: LockOwner, folder: Path) -> Iterator[None]:
    """Hold the lock of `folder`'s owners record and the query files copied beside it while a task claims and copies them:
    the claim is a read, a check and a write, and a second task between the read and the write passes the same check.
    Waited for like an export lock (`lock_wait`, then `Busy`), released by an explicit unlock before rivet starts."""
    path = private_dir(folder, WORK, LOCKS, "state") / "query-files.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        _wait_for_lock(s, fd, path, f"the query files of {folder}")
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _lock_paths(s: LockOwner) -> list[tuple[Path, str]]:
    """The locks a command's scope takes, with what each covers, sorted by path; none for `plan` or without a state directory."""
    scope = LOCK_SCOPE[s.req.command]
    if s.pf.state_dir is None or scope is None:
        return []
    locks = private_dir(s.pf.state_dir, WORK, LOCKS)
    if scope == "load" and s.req.table:
        found = _table_locks(s, locks, s.req.table)
    else:
        found = _export_locks(s, locks, scope)
    return sorted({path: unit for path, unit in found}.items(), key=lambda entry: str(entry[0]))


def _table_locks(s: LockOwner, locks: Path, table: str) -> list[tuple[Path, str]]:
    """The lock of one table: of the asked export, or of every export whose tables fold to it, so the whole config and an
    export (which lock each of their tables) exclude a table load that names no export; `` for a table no export holds."""
    held = (
        [s.req.export]
        if s.req.export
        else [name for name, tables in named_exports(s.pf.config) if table in map(warehouse_table, tables)] or [""]
    )
    return [
        (
            private_dir(locks, "table") / f"{hashed_name(name, table)}.lock",
            f"table `{table}` of `{name}`" if name else f"table `{table}`",
        )
        for name in held
    ]


def _export_locks(s: LockOwner, locks: Path, scope: str) -> list[tuple[Path, str]]:
    """The export locks of a command without a table, each with the table locks inside it; the whole config takes all."""
    export = s.req.export
    exports = named_exports(s.pf.config)
    if export:
        exports = [(export, next((tables for name, tables in exports if name == export), []))]
    if not exports:
        whole = hashed_name("config", os.path.abspath(s.req.config))
        return [((private_dir(locks, "run") if scope == "run" else locks) / f"{whole}.lock", "the config")]
    source = source_identity(s.pf.config.get("source"), s.req.env)
    found: list[tuple[Path, str]] = []
    for name, tables in exports:
        unit = f"export `{name}`" if export else f"export `{name}` of the config"
        if scope == "run":
            found.append((private_dir(locks, "run") / f"{keyed_name(name, source)}.lock", unit))
            continue
        found.append((locks / f"{path_name(name)}.lock", unit))
        found += [
            (
                private_dir(locks, "table") / f"{hashed_name(name, warehouse_table(t))}.lock",
                f"table `{warehouse_table(t)}` of `{name}`",
            )
            for t in tables
        ]
    return found


@contextlib.contextmanager
def export_lock(s: LockOwner) -> Iterator[None]:
    """Hold this task's exclusive locks while it runs rivet: each waited for up to `lock_wait` seconds, in the order
    `_lock_paths` gives (one order for every task, so two tasks never wait for each other), then `Busy`.

    Every rivet step inherits the descriptors (`step`), so while the task process lives, or if it is killed, a rivet
    keeps the locks and a retry cannot start a second one beside it. A task that ends normally releases them by an
    explicit unlock once the steps have ended, even if a process rivet left behind holds a copy: a copy of a
    descriptor in any other process would keep a lock released by close alone held."""
    with contextlib.ExitStack() as held:
        fds = []
        for path, unit in _lock_paths(s):
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
            held.callback(os.close, fd)
            _wait_for_lock(s, fd, path, unit)
            held.callback(_release_lock, s, fd)
            fds.append(fd)
        s.lock_fds = tuple(fds)
        yield


def _wait_for_lock(s: LockOwner, fd: int, path: Path, unit: str) -> None:
    """Take the exclusive lock on `fd`, polling every `LOCK_POLL` seconds for up to `lock_wait`; raise `Busy` after
    it and `Stopped` when the task is stopped while waiting. Outside `export_lock` so mutation testing reaches it."""
    started = time.monotonic()
    deadline = started + max(0, s.req.lock_wait)
    for attempt in itertools.count():
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if attempt:
                s.emit({"event": Event.LOCK_ACQUIRED, "lock": str(path), "unit": unit, "waited": time.monotonic() - started})
            return
        except BlockingIOError:
            if s.stopped is not None and s.stopped():
                raise Stopped(SUBCOMMAND.get(s.req.command, s.req.command)) from None
            if attempt == 0:
                s.emit({"event": Event.LOCK_WAIT, "lock": str(path), "unit": unit, "lock_wait": s.req.lock_wait})
            if time.monotonic() >= deadline:
                raise Busy(path, unit, s.req.lock_wait) from None
            time.sleep(LOCK_POLL)


def _release_lock(s: LockOwner, fd: int) -> None:
    """Release by an explicit unlock, never by close alone: a copy of the descriptor elsewhere keeps a closed lock."""
    s.lock_fds = tuple(f for f in s.lock_fds if f != fd)
    fcntl.flock(fd, fcntl.LOCK_UN)
