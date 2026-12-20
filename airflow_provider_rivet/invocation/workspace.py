"""The folders one task works in: its work folder, its stderr logs and the files its steps create."""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ..codes import Code
from ..events import Event
from ..fsutil import LOGS, WORK, _private_dir, _prune_logs, _temp_base
from ..preflight import PreflightRefusal
from .plans import _prune_stale


class Workspace:
    """The work folder (the state directory's, or a fresh temp one), the stderr log folder and the files to remove on close."""

    def __init__(self, state_dir: Path | None, stderr_dir: str | None, dag: str, task: str) -> None:
        self.tmp: Path | None = None
        self.owned: list[Path] = []
        self.stderr_temp = False
        try:
            self._make_dirs(state_dir, stderr_dir, dag, task)
        except OSError as exc:
            self._drop_tmp()
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot create a task folder: {exc}") from exc
        except BaseException:
            self._drop_tmp()
            raise

    def _make_dirs(self, state_dir: Path | None, stderr_dir: str | None, dag: str, task: str) -> None:
        """The work folder (the state directory's, or a fresh temp one) and the stderr log folder."""
        if state_dir is not None:
            self.work = _private_dir(state_dir, WORK, dag)
        else:
            self.tmp = Path(tempfile.mkdtemp(prefix="rivet-airflow-"))
            self.work = self.tmp
        if stderr_dir:
            Path(stderr_dir).mkdir(parents=True, exist_ok=True)
            self.logs = _private_dir(Path(stderr_dir), dag, task)
        elif state_dir is not None:
            self.logs = _private_dir(state_dir, LOGS, dag, task)
        else:
            self.logs = _private_dir(_temp_base(), LOGS, dag, task)
            self.stderr_temp = True

    def own(self, path: Path) -> Path:
        """Register a file this task's step creates, so `close` removes it on every exit."""
        self.owned.append(path)
        return path

    def _drop_tmp(self) -> None:
        """Remove the temp work folder of a diskless worker, if one was made."""
        if self.tmp is not None:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def close(self, emit: Callable[[dict[str, Any]], None], log_keep: int | None) -> None:
        """Remove the files the steps created, the scratch directory of a diskless worker and the log files past the retention."""
        for path in self.owned:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                emit({"event": Event.WARNING, "warning": "cleanup", "text": f"could not remove {path}; remove it by hand"})
        if self.tmp is not None:
            self._drop_tmp()
        else:
            _prune_stale(self.work)
        if log_keep is not None:
            _prune_logs(self.logs, max(1, log_keep))
