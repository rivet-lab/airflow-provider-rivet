"""The private folders and files of a task: created 0700/0600, written by rename, and pruned when stale."""

from __future__ import annotations

import contextlib
import glob
import os
import re
import stat
import tempfile
import time
from pathlib import Path
from typing import Any

from .codes import Code
from .preflight import PreflightRefusal

STALE_AFTER = 24 * 3600
_LOG_FILE = re.compile(r"^(?P<attempt>.+)\.[a-z]+\.(?:stderr|stdout)\.log$")
WORK, PLANS, CRASHED, LOCKS, LOGS = "airflow", "plans", "crashed", "locks", "logs"


def _write_atomic(path: Path, data: bytes) -> str:
    """Write a 0600 file by temp file and rename, so parallel tasks never read a partial copy.

    A copy that already holds these bytes is left alone: a rename over a file another task is opening reads as
    "not found" on a docker VM file share or NFS (measured: `rivet plan` refused its config on Airflow 3).
    """
    try:
        if path.read_bytes() == data:
            return str(path)
    except OSError:
        pass
    remove_stale(path.parent, f".{glob.escape(path.name)}.*")
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)
    return str(path)


def _open_private(path: Path) -> Any:
    """Open a file for writing with mode 0600, whatever mode an earlier file of that name had."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)  # pragma: no mutate
    os.fchmod(fd, 0o600)
    return os.fdopen(fd, "wb")


def _private_dir(base: Path, *parts: str) -> Path:
    """Create the directories below `base` with mode 0700 and tighten the ones that exist."""
    path = base
    for part in parts:
        path = path / part
        try:
            os.mkdir(path, 0o700)  # pragma: no mutate
        except FileExistsError:
            pass
        except OSError as exc:
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot create {path}: {type(exc).__name__}") from exc
        try:
            if stat.S_IMODE(os.stat(path).st_mode) != 0o700:
                os.chmod(path, 0o700)
        except OSError as exc:
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot make {path} private: {type(exc).__name__}") from exc
    return path


def _temp_base() -> Path:
    """This user's private directory under the temp directory; a fresh random one when that name is not safely ours."""
    path = Path(tempfile.gettempdir()) / f"rivet-airflow-{os.getuid()}"
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        info = os.lstat(path)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            return Path(tempfile.mkdtemp(prefix="rivet-airflow-"))
    return path


def _tighten(path: Path) -> None:
    """Mode 0600 on a file rivet wrote through its umask (D38); a missing file is left to the step that reads it."""
    with contextlib.suppress(FileNotFoundError):
        os.chmod(path, 0o600)


def remove_stale(folder: Path, pattern: str, now: float | None = None) -> None:
    """Remove the files of `folder` matching `pattern` untouched for STALE_AFTER: what a step killed before its cleanup left."""
    cutoff = (time.time() if now is None else now) - STALE_AFTER
    with contextlib.suppress(OSError):
        for path in folder.glob(pattern):
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it


def _idle_folders(base: Path, cutoff: float) -> list[Path]:
    """The folders directly below `base` that nothing has been added to or removed from since `cutoff`."""
    try:
        return [p for p in base.iterdir() if p.is_dir() and p.stat().st_mtime < cutoff]
    except OSError:
        return []


def _prune_logs(folder: Path, keep: int) -> None:
    """Keep the stdout and stderr files of a task's newest `keep` tries; remove the older tries' files."""
    attempts: dict[str, list[Path]] = {}
    try:
        for entry in folder.iterdir():
            match = _LOG_FILE.match(entry.name)
            if match:
                attempts.setdefault(match["attempt"], []).append(entry)
        newest_last = sorted(attempts, key=lambda a: max(f.stat().st_mtime_ns for f in attempts[a]))
        for attempt in newest_last[:-keep]:
            for entry in attempts[attempt]:
                entry.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it
    except OSError:
        return
