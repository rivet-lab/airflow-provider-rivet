"""The CDC DAG: one `run` task per stream, then load and compact per captured table."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from .._compat import DAG, TaskGroup
from ..invocation import warehouse_table
from ..operators import RivetCdcRunOperator
from .common import _dag, _load_compact, _names, _Unit, _watch, task_name


def build_cdc_dag(  # noqa: PLR0913
    dag_id: str,
    *,
    config: str,
    export: str,
    tables: Sequence[str],
    state_dir: str | None = None,
    load: bool = True,
    compact: bool = True,
    operator_kwargs: Mapping[str, Any] | None = None,
    **dag_kwargs: Any,
) -> DAG:
    """One `run` task for the stream, then load.T >> compact.T per captured table."""
    tables = _names("tables", tables)
    return _cdc_dag(
        dag_id, [(export, tables, tables if compact else [])], load, _Unit(config, state_dir, operator_kwargs or {}, dag_kwargs)
    )


def _cdc_dag(dag_id: str, streams: Sequence[tuple[str, Sequence[str], Sequence[str]]], load: bool, unit: _Unit) -> DAG:
    """The CDC DAG of one or more streams: one stream's tasks at the top (`run`, `load.T`, `compact.T`), several streams'
    each in a group named after its export (rivet init writes one stream per table on SQL Server, Oracle, MongoDB and
    PostgreSQL outside `public`); the streams run side by side, each under its own export's lock."""
    common = unit.task_kwargs()
    if load and any(not tables for _, tables, _ in streams):
        raise ValueError("`tables` lists the captured tables the load and compact tasks are built for")
    with _dag(dag_id, ("rivet", "cdc"), unit.dag_kwargs) as dag:
        for export, tables, compacted in streams:
            if len(streams) == 1:
                _cdc_stream(export, tables, load, compacted, common)
            else:
                with TaskGroup(group_id=task_name(export)):
                    _cdc_stream(export, tables, load, compacted, common)
        _watch(dag)
    return dag


def _cdc_stream(export: str, tables: Sequence[str], load: bool, compacted: Sequence[str], common: Mapping[str, Any]) -> None:
    """One stream's tasks in the DAG or group being built: run, then load.T >> compact.T per captured table."""
    run = RivetCdcRunOperator(task_id="run", export=export, **common)
    if load:
        units = {t: (run, {"task_id": task_name(warehouse_table(t)), "export": export, "table": t}) for t in tables}
        _load_compact(units, compacted, common)
