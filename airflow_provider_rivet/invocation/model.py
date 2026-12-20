"""The request a task makes and the outcome it reports."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from ..names import warehouse_table
from ..result import ErrorObject, UnitResult

Emit = Callable[[dict[str, Any]], None]


@dataclass
class Request:
    """Everything one rivet task needs; secrets are only ever inside `env`.

    `spreads_hosts` is the scheduler's executor when it may run one DAG's tasks on several hosts and the DAG did not
    declare one host. `table` has one spelling for the argv, the table lock and the summary read."""

    command: str
    config: str
    env: Mapping[str, str]
    export: str | None = None
    table: str | None = None
    rivet_bin: str = "rivet"
    state_dir: str | None = None
    deployment: str = "auto"
    spreads_hosts: str | None = None
    extra_args: Sequence[str] = ()
    lock_wait: int = 600
    rivet_notifications: bool = False
    plan_file: str | None = None
    cwd: str | None = None
    stderr_dir: str | None = None
    stream_stderr: bool = False
    progress_every: float | None = 60
    log_keep: int | None = 10
    label: Sequence[Any] = ("dag", "run", "task", 1)
    series: int | None = None
    upstream_markers: Sequence[str] = ()

    def __post_init__(self) -> None:
        if self.table:
            self.table = warehouse_table(self.table)


def decision_of(error: ErrorObject | None) -> str:
    """The retry table: `success`, `retry` (transient budget), `retry_crashed` (its own budget) or `fail`.

    A plain function, not the property body, so mutation testing reaches it (mutmut skips decorated functions)."""
    if error is None:
        return "success"
    if error.class_ == "crashed":
        return "retry_crashed"
    return "retry" if error.retryable else "fail"


@dataclass
class Outcome:
    """What a task reports: its units, the representative error and what the binary could not do.

    `state_kind` is `sqlite` or `postgres`, where rivet's state lives, so the operator knows whether this worker's disk
    is the only one its tries run on (not in XCom)."""

    command: str
    units: list[UnitResult] = field(default_factory=list)
    error: ErrorObject | None = None
    exit_status: int | None = 0
    signal: int | None = None
    degraded: list[str] = field(default_factory=list)
    stderr_path: str | None = None
    marker: str | None = None
    state_kind: str | None = field(default=None, compare=False)
    rivet_version: str | None = None
    skip_reason: str | None = None

    @property
    def decision(self) -> str:
        """`success`, `retry` (transient budget), `retry_crashed` (its own budget) or `fail`."""
        return decision_of(self.error)

    def to_xcom(self) -> dict[str, Any]:
        """The XCom payload: units without `message`, never an environment value."""
        return {
            "command": self.command,
            "decision": self.decision,
            "units": [u.to_xcom() for u in self.units],
            "error": self.error.to_xcom() if self.error else None,
            "degraded": list(self.degraded),
            "exit_status": self.exit_status,
            "signal": self.signal,
            "stderr_path": self.stderr_path,
            "skip_reason": self.skip_reason,
            "state_marker": self.marker,
            "rivet_version": self.rivet_version,
        }
