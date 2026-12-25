"""Airflow assets for the tables a DAG loads: one task per table that updates its asset when new data reached it."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

from .._compat import DAG, Asset, TaskGroup
from .._yaml import text_of
from ..exports import entry_named, mapping_of, tables_or_name
from ..invocation import warehouse_table
from ..operators import RivetAssetOperator, RivetCompactOperator, RivetLoadOperator
from ..preflight import read_config
from ..reading import TARGET_CONTAINER
from .common import WATCHER_ID, task_name

GROUP_ID = "assets"
ESCAPE_ALL = ""


def asset_uri(load: Mapping[str, Any], table: str, prefix: str | None = None) -> str:
    """The URI of the asset of a warehouse table: `<prefix>/<container>/<table>`, where the prefix is `rivet://<target>`
    unless one is given, and the container is what the `load:` block names (BigQuery: project and dataset; Snowflake:
    database and schema; ClickHouse: database)."""
    target = str(text_of(load.get("target")))
    parts = [str(text_of(load[k])) for k in TARGET_CONTAINER.get(target, ()) if load.get(k) not in (None, "")]
    base = (prefix or f"rivet://{quote(target, safe=ESCAPE_ALL)}").rstrip("/")
    return "/".join([base, *(quote(p, safe=ESCAPE_ALL) for p in [*parts, table])])


def _tables(doc: Mapping[str, Any], load: RivetLoadOperator) -> list[str]:
    """The warehouse tables a load task puts data in: its `table`, else the tables of its export."""
    if load.table:
        return [warehouse_table(load.table)]
    entry = entry_named(doc, load.export)
    return [warehouse_table(t) for t in tables_or_name(entry)] if entry else []


def add_assets(dag: DAG, *, prefix: str | None = None) -> list[str]:
    """Add to a DAG built from a rivet config an `assets.<table>` task after the load (and compaction) of each table: it
    succeeds, and so updates the asset `<prefix>/<container>/<table>` (see `asset_uri`), only when that load or compaction
    put new data in the table; otherwise it is skipped, and so is a failed or refused upstream's. Returns the URIs.

    Schedule a DAG on them: `schedule=[Asset("rivet://clickhouse/analytics/orders")]` (`Dataset` on Airflow 2.10).
    A DAG with no load task is left as it is."""
    loads = [t for t in dag.tasks if isinstance(t, RivetLoadOperator)]
    if not loads:
        return []
    doc = read_config(loads[0].config)
    load_block = mapping_of(doc.get("load"))
    compacts = {(t.export, t.table): t for t in dag.tasks if isinstance(t, RivetCompactOperator)}
    wanted = [(load, table) for load in loads for table in _tables(doc, load)]
    shared = {table for _, table in wanted if sum(t == table for _, t in wanted) > 1}
    made: list[RivetAssetOperator] = []
    uris: list[str] = []
    with dag, TaskGroup(group_id=GROUP_ID):
        for load, table in wanted:
            uri = asset_uri(load_block, table, prefix)
            name = task_name(f"{load.export}.{table}" if table in shared else table)
            after = [load, *([compacts[load.export, load.table]] if (load.export, load.table) in compacts else [])]
            task = RivetAssetOperator(
                task_id=name, export=load.export, table=table, outlets=[Asset(uri)], trigger_rule="none_failed"
            )
            task.set_upstream(after)
            made.append(task)
            uris.append(uri)
    if WATCHER_ID in dag.task_ids:
        dag.get_task(WATCHER_ID).set_upstream(made)
    return uris
