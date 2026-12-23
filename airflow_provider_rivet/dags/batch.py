"""The batch DAG: plan, then the apply group wave by wave, then load and compact per export."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .._compat import DAG, TaskGroup
from ..invocation import PLAN_ERRORS, plan_layout
from ..jsonio import load_json
from ..operators import RivetApplyOperator, RivetPlanOperator, RivetRunOperator, RivetWaveBarrier
from .common import ORDER_ONLY, Unit, load_compact, make_dag, names_of, task_name, watch_dag
from .refused import built_with_load


@dataclass(frozen=True)
class _Batch:
    """A validated batch DAG: its waves and what each export gets."""

    waves: list[dict[str, Any]]
    names: list[str]
    plan_file: str | None
    refresh_plan: bool
    extract: str
    load: bool
    compact_exports: list[str]


def read_plan_layout(plan_file: str) -> list[dict[str, Any]]:
    """Waves from a `rivet plan --format json` file: `[{"wave", "exports", "heavy"}]`, lowest wave first."""
    try:
        return plan_layout(load_json(Path(plan_file)))
    except (OSError, *PLAN_ERRORS) as exc:
        raise RuntimeError(
            f"{plan_file} is missing or is not `rivet plan --format json` output ({type(exc).__name__}); "
            f"write it with: rivet plan --config <config> --format json > {plan_file}"
        ) from exc


def _barrier_id(wanted: str, taken: set[str]) -> str:
    """An ordering point's id in the `apply` group, which an export of that clean name already has: `after_sales` for an
    export named so would be a duplicate task id and the DAG file would not import. The first free `<id>_barrier` instead."""
    if wanted in taken:
        return _barrier_id(f"{wanted}_barrier", taken)
    taken.add(wanted)
    return wanted


def _validated_batch(
    plan_file: str | None,
    exports: Sequence[str] | None,
    refresh_plan: bool,
    extract: str,
    load: bool,
    compact_exports: Sequence[str],
) -> _Batch:
    """The batch of the arguments `build_batch_dag` was given, or the ValueError of the first that does not fit."""
    exports = None if exports is None else names_of("exports", exports)
    compact_exports = names_of("compact_exports", compact_exports)
    if (plan_file is None) == (exports is None):
        raise ValueError("give exactly one of `plan_file` (waves from rivet plan) or `exports` (one wave)")
    if exports is not None and not exports:
        raise ValueError("`exports` is empty: name at least one export, or give `plan_file`")
    if extract not in ("apply", "run"):
        raise ValueError("`extract` is 'apply' or 'run'")
    waves = read_plan_layout(plan_file) if plan_file else [{"exports": list(exports or ()), "heavy": []}]
    names = [n for w in waves for n in w["exports"]]
    unknown = sorted(set(compact_exports) - set(names))
    if unknown:
        raise ValueError(f"compact_exports names exports the plan does not have: {unknown}")
    if compact_exports and not load:
        raise ValueError("compact_exports needs load=True: a compaction merges what the load buffered")
    return _Batch(waves, names, plan_file, refresh_plan, extract, load, compact_exports)


def build_batch_dag(  # noqa: PLR0913
    dag_id: str,
    *,
    config: str,
    state_dir: str | None = None,
    plan_file: str | None = None,
    exports: Sequence[str] | None = None,
    refresh_plan: bool = True,
    extract: str = "apply",
    load: bool = True,
    compact_exports: Sequence[str] = (),
    operator_kwargs: Mapping[str, Any] | None = None,
    **dag_kwargs: Any,
) -> DAG:
    """plan -> apply / load / compact groups, chained per export: apply.X >> load.X >> compact.X."""
    batch = _validated_batch(plan_file, exports, refresh_plan, extract, load, compact_exports)
    return _batch_or_refused(dag_id, batch, Unit(config, state_dir, operator_kwargs or {}, dag_kwargs))


def _batch_or_refused(dag_id: str, batch: _Batch, unit: Unit) -> DAG:
    """The batch DAG of validated settings, or the refusal of a load over a config with no `load:` block."""
    return built_with_load(dag_id, "batch", unit, batch.load, lambda: _batch_dag(dag_id, batch, unit))


def _wave_tasks(
    waves: Sequence[Mapping[str, Any]],
    plan: list[Any],
    extract_cls: type,
    common: Mapping[str, Any],
    taken: set[str],
) -> dict[str, Any]:
    """The `apply` group's tasks wave by wave; each heavy export alone, one after another (D26, rivet's
    `cost_gate_batches` order), then the cheap batch, a barrier between waves. Call inside the group."""
    apply_tasks: dict[str, Any] = {}
    wave_done: list[Any] = []
    for index, wave in enumerate(waves):
        heavy = [n for n in wave["exports"] if n in wave["heavy"]]
        cheap = [n for n in wave["exports"] if n not in wave["heavy"]]
        order_done: list[Any] = []
        for position, name in enumerate(heavy + cheap):
            task = extract_cls(task_id=task_name(name), export=name, **common)
            apply_tasks[name] = task
            [*plan, *wave_done, *order_done] >> task
            if name in heavy and position < len(heavy + cheap) - 1:
                order_done = [RivetWaveBarrier(task_id=_barrier_id(f"after_{task_name(name)}", taken), trigger_rule=ORDER_ONLY)]
                task >> order_done
        if index < len(waves) - 1:
            wave_done = [RivetWaveBarrier(task_id=_barrier_id(f"wave_{wave['wave']}_done", taken), trigger_rule=ORDER_ONLY)]
            [apply_tasks[name] for name in wave["exports"]] >> wave_done[0]
    return apply_tasks


def _batch_dag(dag_id: str, batch: _Batch, unit: Unit) -> DAG:
    """The batch DAG of validated settings: plan, then the apply group wave by wave, then load and compact."""
    common = unit.task_kwargs()
    extract_cls = RivetApplyOperator if batch.extract == "apply" else RivetRunOperator
    taken = {task_name(n) for n in batch.names}

    with make_dag(dag_id, ("rivet", "batch"), unit.dag_kwargs) as dag:
        plan_file = batch.plan_file
        plan = [RivetPlanOperator(task_id="plan", plan_file=plan_file, **common)] if plan_file and batch.refresh_plan else []
        with TaskGroup(group_id="apply"):
            apply_tasks = _wave_tasks(batch.waves, plan, extract_cls, common, taken)
        if batch.load:
            units = {name: (apply_tasks[name], {"task_id": task_name(name), "export": name}) for name in batch.names}
            load_compact(units, batch.compact_exports, common)
        watch_dag(dag)
    return dag
