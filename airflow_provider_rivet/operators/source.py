"""The base of the tasks about one source (`init`, `preflight`): its mode, data source entry and init arguments."""

from __future__ import annotations

import subprocess
from collections.abc import Mapping, Sequence
from itertools import pairwise
from pathlib import Path
from typing import Any

from .._compat import (
    AirflowFailException,
)
from ..checks import not_writable, write_probe
from ..fsutil import open_private
from ..invocation import (
    spawn,
)
from ..locks import Stopped
from ..result import ErrorObject, error_from_exit
from ..sources import flag_of
from .base import RivetTask
from .config_files import make_shared_folder

MODES = ("cdc", "batch")


def _asks_for_cdc(args: Sequence[str]) -> bool:
    """Whether `args` set `--mode` to `cdc` (`--mode cdc` or `--mode=cdc`); a value that reads `cdc` is only a value."""
    return "--mode=cdc" in args or any(a == "--mode" and b == "cdc" for a, b in pairwise(args))


def check_mode(mode: str) -> None:
    """Refuse a source mode other than 'cdc' or 'batch'."""
    if mode not in MODES:
        raise ValueError("`mode` is 'cdc' or 'batch'")


def check_writable(folder: Path) -> None:
    """Raise `InitFailed` naming the remedy when this process cannot create a file in `folder` (made if missing)."""
    try:
        make_shared_folder(folder)
        write_probe(folder)
    except OSError as exc:
        found, fix = not_writable(folder, exc)
        raise InitFailed(
            f"{found}, so `rivet init` could not write the config there; {fix}; nothing was written", source_refusal()
        ) from None


def source_refusal() -> ErrorObject:
    """The error object of a refusal the init makes itself: rivet's `refusal` class, never retried."""
    return ErrorObject(code=None, kind=None, class_="refusal", exit_code=None, retryable=False, action=None)


class InitFailed(AirflowFailException):
    """A failure of the init itself: the exception's text, and the error object its XCom payload carries."""

    def __init__(self, text: str, error: ErrorObject) -> None:
        super().__init__(text)
        self.error = error


class SourceTask(RivetTask):
    """A task about one source beside its rivet tasks: its mode, data source entry, init arguments and rivet commands."""

    def __init__(self, *, mode: str, source_env: str | None = None, init_args: Sequence[str] = (), **kwargs: Any) -> None:
        super().__init__(**kwargs)
        check_mode(mode)
        if source_env is not None and not (self.env_from_connections or {}).get(source_env):
            raise ValueError(f"env_from_connections names no `{source_env}`, the source `rivet init` reads")
        owned = {"--source", "--source-env", "--source-file", "-o", "--output"} | ({"--mode"} if mode == "cdc" else set())
        taken = [a for a in init_args if flag_of(a) in owned]
        if taken:
            raise ValueError(f"init_args may not set {taken}: the operator sets the source, the output and the CDC mode")
        if _asks_for_cdc(init_args):
            raise ValueError("init_args may not ask for `--mode cdc` in a batch DAG: use mode='cdc'")
        self.mode = mode
        self.source_env = source_env
        self.init_args = list(init_args)

    def _rivet(
        self, binary: str, argv: list[str], env: Mapping[str, str], cwd: Path, outcome: str = ", and no config was written"
    ) -> None:
        """Run one rivet command into the task log, stoppable by `on_kill`; a nonzero exit fails the task without a retry."""
        if self._stop_requested:
            raise Stopped(argv[0])
        output = cwd / f"{argv[0]}.log"
        try:
            with open_private(output) as out:
                code = spawn([binary, *argv], out, subprocess.STDOUT, env, str(cwd), self._hold)
        except BaseException:
            output.unlink(missing_ok=True)
            raise
        for line in output.read_text(errors="replace").splitlines():
            self.log.info(
                "%s", line
            )  # pragma: no mutate - info(line) is the same line: a logger formats no message given no args
        if code < 0:
            raise InitFailed(
                f"`rivet {argv[0]}` was killed by signal {-code}; its output is above{outcome}",
                error_from_exit(None, -code),
            )
        if code != 0:
            raise InitFailed(f"`rivet {argv[0]}` exited {code}; its output is above{outcome}", error_from_exit(code, None))
