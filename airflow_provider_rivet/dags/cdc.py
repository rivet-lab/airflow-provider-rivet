"""The CDC DAG: one `run` task per stream, then load and compact per captured table."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from .._compat import DAG, TaskGroup
from ..invocation import warehouse_table
from ..operators import RivetCdcRunOperator
from .common import Unit, load_compact, make_dag, names_of, task_name, watch_dag
from .refused import built_with_load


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
    unit = Unit(config, state_dir, operator_kwargs or {}, dag_kwargs)
    return built_with_load(dag_id, "cdc", unit, load, lambda: _stream_dag(dag_id, export, tables, load, compact, unit))


def _stream_dag(dag_id: str, export: str, tables: Sequence[str], load: bool, compact: bool, unit: Unit) -> DAG:
    """The DAG of one stream over the tables named."""
    tables = names_of("tables", tables)
    return cdc_dag(dag_id, [(export, tables, tables if compact else [])], load, unit)


def cdc_dag(dag_id: str, streams: Sequence[tuple[str, Sequence[str], Sequence[str]]], load: bool, unit: Unit) -> DAG:
    """The CDC DAG of one or more streams: one stream's tasks at the top (`run`, `load.T`, `compact.T`), several streams'
    each in a group named after its export (rivet init writes one stream per table on SQL Server, Oracle, MongoDB and
    PostgreSQL outside `public`); the streams run side by side, each under its own export's lock."""
    common = unit.task_kwargs()
    if load and any(not tables for _, tables, _ in streams):
        raise ValueError("`tables` lists the captured tables the load and compact tasks are built for")
    with make_dag(dag_id, ("rivet", "cdc"), unit.dag_kwargs) as dag:
        for export, tables, compacted in streams:
            if len(streams) == 1:
                _cdc_stream(export, tables, load, compacted, common)
            else:
                with TaskGroup(group_id=task_name(export)):
                    _cdc_stream(export, tables, load, compacted, common)
        watch_dag(dag)
    return dag


def _cdc_stream(export: str, tables: Sequence[str], load: bool, compacted: Sequence[str], common: Mapping[str, Any]) -> None:
    """One stream's tasks in the DAG or group being built: run, then load.T >> compact.T per captured table."""
    run = RivetCdcRunOperator(task_id="run", export=export, **common)
    if load:
        units = {t: (run, {"task_id": task_name(warehouse_table(t)), "export": export, "table": t}) for t in tables}
        load_compact(units, compacted, common)
