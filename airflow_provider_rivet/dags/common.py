"""What every DAG builder shares: task names, the settings of one DAG, the DAG itself, the load and compact groups and the watcher."""

from __future__ import annotations

import hashlib
import inspect
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from .._compat import DAG, TaskGroup
from ..operators import (
    RivetBaseOperator,
    RivetCompactOperator,
    RivetInitOperator,
    RivetLoadOperator,
    RivetRunWatcher,
    RivetTask,
)
from ..versions import warn_mismatch

ORDER_ONLY = "all_done"
WATCHER_ID = "watcher"
GATE = "all_success"
DEFAULT_ARGS = {"retries": 2, "retry_delay": timedelta(minutes=5)}
RUN_ONLY = (
    frozenset(inspect.signature(RivetBaseOperator.__init__).parameters)
    - frozenset(inspect.signature(RivetInitOperator.__init__).parameters)
    - frozenset(inspect.signature(RivetTask.__init__).parameters)
)
NOT_IN_TASK_ID = re.compile(r"[^A-Za-z0-9_.-]")

OWNED_BY_BUILDERS = {
    "trigger_rule": (
        "every rivet task runs only after its upstream succeeded "
        "(load after its extract, compact after its load); the watcher fails the run on any failure"
    ),
    "config": "every rivet task reads the config its builder was given",
    "state_dir": "every rivet task keeps its state in the folder its builder was given",
    "max_active_tis_per_dag": (
        "it is 1 on every rivet task, so a task never runs beside another try of itself (docs/limits.md, Overlap)"
    ),
}


def task_name(name: str) -> str:
    """The task id part for an export or table name: itself when it is ASCII `[A-Za-z0-9_.-]`, else sanitised plus a hash (D29).

    The hash is of the real name, so `daily orders` and `daily_orders` never share an id; the real name stays in `export=`.
    Airflow 3 cannot run a non-ASCII task id.
    """
    safe = NOT_IN_TASK_ID.sub("_", name)
    if safe == name and name:
        return name
    return f"{safe}_{hashlib.sha256(name.encode()).hexdigest()[:8]}"


def names_of(field: str, value: Any) -> list[str]:
    """A list of export or table names; a bare string would be split into one task per character (D28)."""
    if isinstance(value, str | bytes):
        raise ValueError(f"`{field}` is a list of names, not a string: write {field}=[{value!r}]")
    return list(value)


def refuse_owned_kwargs(operator_kwargs: Mapping[str, Any] | None) -> None:
    """Every builder's tasks run only after their upstream succeeded and one try at a time: `operator_kwargs` may not
    say otherwise (D24)."""
    for key, why in OWNED_BY_BUILDERS.items():
        if operator_kwargs and key in operator_kwargs:
            raise ValueError(f"operator_kwargs may not set `{key}`: {why}")


def _common(config: str, state_dir: str | None, operator_kwargs: Mapping[str, Any] | None) -> dict[str, Any]:
    """The arguments every rivet task gets; its trigger rule is the builder's gate, whatever default_args says (D24)."""
    refuse_owned_kwargs(operator_kwargs)
    return {
        "config": config,
        "state_dir": state_dir,
        "max_active_tis_per_dag": 1,
        **(operator_kwargs or {}),
        "trigger_rule": GATE,
    }


@dataclass(frozen=True)
class Unit:
    """The settings of one DAG: the config and state folder its tasks run on, their shared operator kwargs, the DAG's own."""

    config: str
    state_dir: str | None = None
    operator_kwargs: Mapping[str, Any] = field(default_factory=dict)
    dag_kwargs: Mapping[str, Any] = field(default_factory=dict)

    def task_kwargs(self) -> dict[str, Any]:
        """The arguments every task of the DAG gets."""
        return _common(self.config, self.state_dir, self.operator_kwargs)

    def init_kwargs(self) -> dict[str, Any]:
        """The operator kwargs a task that only prepares the run takes: `init` has no use for locks, extra_args or crash retries."""
        return {k: v for k, v in self.operator_kwargs.items() if k not in RUN_ONLY}


def unit_of(config: str, state_dir: str | None, operator_kwargs: Mapping[str, Any], settings: Mapping[str, Any]) -> Unit:
    """A unit whose `config` and `state_dir` a same-named key of `settings` overrides, as it always did; the DAG gets the rest."""
    own = {k: v for k, v in settings.items() if k not in ("config", "state_dir")}
    return Unit(settings.get("config", config), settings.get("state_dir", state_dir), operator_kwargs, own)


def load_compact(units: Mapping[str, tuple[Any, dict[str, Any]]], compacted: Collection[str], common: Mapping[str, Any]) -> None:
    """A `load` group with a load per unit after its upstream task, then a `compact` group with a compaction after the
    load of each unit in `compacted`."""
    loads = {}
    with TaskGroup(group_id="load"):
        for key, (upstream, task_kwargs) in units.items():
            loads[key] = RivetLoadOperator(**task_kwargs, **common)
            upstream >> loads[key]
    if compacted:
        with TaskGroup(group_id="compact"):
            for key, (_, task_kwargs) in units.items():
                if key in compacted:
                    loads[key] >> RivetCompactOperator(**task_kwargs, **common)


def watch_dag(dag: DAG) -> None:
    """Add the task that fails the run when any other task failed; it carries no failure callback of its own."""
    tasks = list(dag.tasks)
    watcher = RivetRunWatcher(task_id=WATCHER_ID, trigger_rule="one_failed", on_failure_callback=None)
    watcher.retries = 0  # pragma: no mutate -- Airflow 3 stores None as 0; Airflow 2.10 keeps None, and its CI job asserts 0
    tasks >> watcher


def make_dag(dag_id: str, tags: Sequence[str], dag_kwargs: Mapping[str, Any]) -> DAG:
    """A DAG with the overlap limits ADR-0039's lease will later make redundant; a rivet-cli older than this provider
    needs is logged once by the parse (`versions.warn_mismatch`)."""
    warn_mismatch()
    settings: dict[str, Any] = {
        "schedule": None,
        "start_date": datetime(2026, 1, 1),
        "catchup": False,
        "max_active_runs": 1,
        "tags": list(tags),
    }
    settings.update(dag_kwargs)
    settings["default_args"] = {**DEFAULT_ARGS, **(dag_kwargs.get("default_args") or {})}
    return DAG(dag_id=dag_id, **settings)
