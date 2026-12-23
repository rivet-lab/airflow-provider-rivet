"""Starting one rivet process, stopping it and reaping it."""

from __future__ import annotations

import ctypes
import functools
import os
import signal as _signal
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from typing import Any

STOP_GRACE = 30.0
PR_SET_PDEATHSIG = 1


@functools.cache
def _prctl() -> Any:
    """libc's `prctl` on Linux, else `None`."""
    if not sys.platform.startswith("linux"):
        return None
    try:
        return ctypes.CDLL(None, use_errno=True).prctl
    except (OSError, AttributeError):
        return None


def _parent_death_signal() -> Callable[[], None] | None:
    """A `preexec_fn` that has the kernel send rivet SIGTERM when the thread that started it dies (Linux
    `PR_SET_PDEATHSIG`): a task process killed outright (OOM, SIGKILL of the runner alone) no longer leaves an orphaned
    rivet beside its retry. `None` where there is no such call; the export lock still covers that case (G2).

    `arm` kills the child with SIGKILL, not SIGTERM, when the task process died before the call took effect: the forked
    child still runs the task process's SIGTERM handler, and Airflow 3's returns, so it would exec rivet as an orphan."""
    prctl = _prctl()
    if prctl is None:
        return None
    parent = os.getpid()

    def arm() -> None:
        prctl(PR_SET_PDEATHSIG, int(_signal.SIGTERM), 0, 0, 0)
        if os.getppid() != parent:
            os.kill(os.getpid(), _signal.SIGKILL)

    return arm


def spawn(  # noqa: PLR0913
    argv: list[str], out: Any, err: Any, env: Mapping[str, str], cwd: str, on_process: Callable | None, pass_fds: tuple = ()
) -> int:
    """Run one process to its end and return its exit code (negative: the signal). `on_process` gets it as `Running`, so
    a stop can reach it; an exception while waiting stops and reaps it first. stdin is /dev/null, and on Linux the
    process gets SIGTERM when the task process dies (G2)."""
    proc = subprocess.Popen(
        argv,
        stdout=out,
        stderr=err,
        stdin=subprocess.DEVNULL,
        env=dict(env),
        cwd=cwd,
        pass_fds=pass_fds,
        preexec_fn=_parent_death_signal(),
    )
    running = Running(proc)
    if on_process:
        on_process(running)
    try:
        return running.wait()
    except BaseException:
        running.request_stop()
        running.wait()
        raise


class Running:
    """A started rivet process: the step reaps it, `on_kill` may ask it to stop.

    `request_stop` runs inside Airflow's SIGTERM handler, on the thread that is inside `wait`, holding
    `Popen._waitpid_lock`; so it only sends a signal and never waits or polls (D02). The reaping, and the SIGKILL
    after STOP_GRACE seconds, happen in `wait` on the step's own loop.
    """

    def __init__(self, proc: subprocess.Popen) -> None:
        self.proc = proc
        self.stop_at: float | None = None

    def request_stop(self) -> None:
        """Send SIGTERM once and note when; nothing that takes the process's wait lock."""
        if self.stop_at is not None or self.proc.returncode is not None:
            return
        self.stop_at = time.monotonic()
        try:
            os.kill(self.proc.pid, _signal.SIGTERM)
        except ProcessLookupError:
            pass

    def wait(self) -> int:
        """Reap the process; once a stop was requested, kill it when it outlives the grace."""
        while True:
            try:
                return self.proc.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                if self.stop_at is not None and time.monotonic() - self.stop_at >= STOP_GRACE:
                    self.proc.kill()
