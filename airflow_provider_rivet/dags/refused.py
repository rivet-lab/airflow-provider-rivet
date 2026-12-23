"""The DAG of a config that could not be built: one task that fails naming why, so no config ends the DAG file."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from .._compat import DAG
from ..codes import Code
from ..operators.markers import RivetConfigRefused
from ..preflight import PreflightRefusal, read_config
from .common import Unit, make_dag


def built_or_refused(dag_id: str, mode: str, unit: Unit, build: Callable[[], DAG]) -> DAG:
    """The DAG `build` returns, or the refused DAG of what it raised: one config must not end the DAG file."""
    try:
        return build()
    except Exception as exc:
        return refused_dag(dag_id, mode, unit, exc)


def refused_dag(dag_id: str, mode: str, unit: Unit, exc: Exception) -> DAG:
    """The DAG of a source whose config could not be built: its one task fails naming the refusal. A refusal is shown as
    coded; any other exception (a config shape nobody foresaw) as what it is, so no config can end the DAG file."""
    refusal = (
        exc
        if isinstance(exc, PreflightRefusal)
        else PreflightRefusal(
            Code.CONFIG_UNBUILDABLE, f"cannot build a DAG from {Path(unit.config)}: {type(exc).__name__}: {exc}"
        )
    )
    with make_dag(dag_id, ("rivet", mode, "refused"), unit.dag_kwargs) as dag:
        RivetConfigRefused(task_id="config", refusal=str(refusal), code=refusal.code, retries=0)  # pragma: no mutate
    return dag


def built_with_load(dag_id: str, mode: str, unit: Unit, load: bool, build: Callable[[], DAG]) -> DAG:
    """The DAG `build` returns; for `load=True` over a config that is readable now and has no `load:` block (its load
    tasks would fail after the extraction) the refused DAG, coded. A config that cannot be read yet is as it was."""
    if load:
        try:
            has_load = bool(read_config(unit.config).get("load"))
        except PreflightRefusal:
            has_load = True
        if not has_load:
            refusal = PreflightRefusal(
                Code.CONFIG_NO_LOAD,
                f"{unit.config} has no `load:` block, so the load tasks of `load=True` would fail after the extraction: "
                "add a `load:` block to the config, or pass `load=False`",
            )
            return refused_dag(dag_id, mode, unit, refusal)
    return build()
