"""The DAG of a rivet config: the CDC or batch DAG its exports call for, or a coded refusal of a config no DAG can follow."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .._compat import DAG
from ..codes import Code
from ..exports import (
    compacts,
    entries_of,
    may_be_cdc,
    mode_of,
    name_of,
    placeholder_decides_compaction,
    shape_placeholders,
    tables_of,
)
from ..invocation import warehouse_table
from ..operators import MODES
from ..preflight import ConfigRefusal, read_config
from .batch import build_batch_dag
from .cdc import _cdc_dag
from .common import WATCHER_ID, _refuse_owned_kwargs, _Unit, task_name
from .refused import _built_or_refused

_Stream = tuple[str, list[str], list[str]]


def build_config_dag(
    dag_id: str,
    *,
    config: str,
    mode: str | None = None,
    state_dir: str | None = None,
    operator_kwargs: Mapping[str, Any] | None = None,
    **dag_kwargs: Any,
) -> DAG:
    """The DAG of a rivet config, built as build_source_dags builds it: every `mode: cdc` stream (a group per stream
    when there are several) with a load and, where the target merges, a compaction per table, or every batch export
    with its load. `mode` is inferred from the config when not given: 'cdc' if it has a `mode: cdc` export. Reads only
    the config at parse time; a config it cannot build is a DAG whose one task fails naming why, as in build_source_dags."""
    if mode is not None and mode not in MODES:
        raise ValueError("`mode` is 'cdc', 'batch' or None (read from the config)")
    _refuse_owned_kwargs(operator_kwargs)
    unit = _Unit(config, state_dir, dict(operator_kwargs or {}), dag_kwargs)

    def build() -> DAG:
        """The DAG of the config read now, its mode the one given or the config's."""
        doc = read_config(config)
        as_cdc = any(mode_of(e) == "cdc" for e in entries_of(doc)) if mode is None else mode == "cdc"
        return _dag_of_config(dag_id, as_cdc, doc, unit)

    return _built_or_refused(dag_id, mode or "config", unit, build)


def _unresolved_compaction(config: Path, names: list[str]) -> tuple[Code, str]:
    """The code and text of a config whose `${...}` may decide whether its exports compact: no DAG can say which tasks."""
    return (
        Code.CONFIG_UNRESOLVED,
        f"{config} has a `${{...}}` in `load.target` or `load.layout` that may decide whether {', '.join(names)} compact "
        "(a base and a buffer on BigQuery, `layout: base_buffer`): write `load.target` and `load.layout` as literals",
    )


def _refuse_held(config: Path, doc: Mapping[str, Any]) -> None:
    """Refuse a config with a `${...}` in a field that decides which tasks the DAG has."""
    held = shape_placeholders(doc)
    if held:
        raise ConfigRefusal(
            Code.CONFIG_UNRESOLVED,
            f"{config} has a `${{...}}` in {', '.join(f'`{field}`' for field in held)}, which decides which tasks the DAG has "
            f"and cannot be resolved when the DAG is parsed: write {'it' if len(held) == 1 else 'them'} as a literal",
        )


def _cdc_streams(config: Path, doc: Mapping[str, Any], exports: Sequence[Any]) -> list[_Stream]:
    """The streams of a config's `mode: cdc` exports (`init` writes one `tables:` stream on MySQL and `public`
    PostgreSQL, one per table elsewhere), or the refusal of a config a CDC DAG would misread."""
    cdc = [e for e in exports if mode_of(e) == "cdc"]
    uncertain = [f"{name_of(e)}: `{mode_of(e)}`" for e in exports if mode_of(e) != "cdc" and may_be_cdc(mode_of(e))]
    if uncertain:
        raise ConfigRefusal(
            Code.CONFIG_HAS_CDC_EXPORT,
            f"{config} has exports whose `mode` a `${{...}}` may hold as batch or cdc ({', '.join(uncertain)}): a CDC DAG "
            "over it would leave out the ones that resolve to batch; write their `mode` literally, or build them from a "
            "config of their own",
        )
    if not cdc:
        raise ConfigRefusal(
            Code.CONFIG_NO_CDC_EXPORT,
            f"{config} has no export with `mode: cdc`, so there is no stream for a CDC DAG; build this source with "
            f"mode='batch', or delete the file to have `init` write it again with the CDC mode",
        )
    streams = [
        (
            name_of(e),
            [warehouse_table(t) for t in tables_of(e)],
            [warehouse_table(t) for t in tables_of(e) if compacts(doc, e, t)],
        )
        for e in cdc
    ]
    if len(streams) > 1 and any(task_name(name) == WATCHER_ID for name, _, _ in streams):
        raise ConfigRefusal(
            Code.CONFIG_RESERVED_EXPORT_NAME,
            f"{config} has an export named `{WATCHER_ID}` beside other CDC streams: its group would take the id of the "
            "DAG's watcher task; rename the export",
        )
    unresolved = [name_of(e) for e in cdc if any(placeholder_decides_compaction(doc, e, t) for t in tables_of(e))]
    if unresolved:
        raise ConfigRefusal(*_unresolved_compaction(config, unresolved))
    return streams


def _batch_exports(config: Path, doc: Mapping[str, Any], exports: Sequence[Any]) -> list[Any]:
    """The exports of a config a batch DAG runs, or the refusal of a config with a CDC export, an undecidable
    compaction or no export."""
    maybe = [
        name_of(e) if mode_of(e) == "cdc" else f"{name_of(e)}: `{mode_of(e)}` may be cdc"
        for e in exports
        if may_be_cdc(mode_of(e))
    ]
    if maybe:
        raise ConfigRefusal(
            Code.CONFIG_HAS_CDC_EXPORT,
            f"{config} has `mode: cdc` exports ({', '.join(maybe)}): a batch DAG over it would run on the config and the "
            "state database of the CDC DAG, and load the same tables beside it. A source in both a "
            "CDC and a batch DAG needs two names, or a `config_dir` and a `state_root` per mode: build the batch DAG "
            "from its own",
        )
    unresolved = [name_of(e) for e in exports if placeholder_decides_compaction(doc, e)]
    if unresolved:
        raise ConfigRefusal(*_unresolved_compaction(config, unresolved))
    if not exports:
        raise ConfigRefusal(
            Code.CONFIG_NO_EXPORT,
            f"{config} has no export; delete the file to have `init` write it again, or add the exports",
        )
    return list(exports)


def _dag_of_config(dag_id: str, as_cdc: bool, doc: Mapping[str, Any], unit: _Unit) -> DAG:
    """The CDC (`as_cdc`) or batch DAG of a config read as `doc`; a config with no export for the mode is refused, coded."""
    config = Path(unit.config)
    exports = entries_of(doc)
    _refuse_held(config, doc)
    if as_cdc:
        return _cdc_dag(dag_id, _cdc_streams(config, doc, exports), bool(doc.get("load")), unit)
    batch = _batch_exports(config, doc, exports)
    return build_batch_dag(
        dag_id,
        exports=[name_of(e) for e in batch],
        load=bool(doc.get("load")),
        compact_exports=[name_of(e) for e in batch if compacts(doc, e)],
        config=unit.config,
        state_dir=unit.state_dir,
        operator_kwargs=unit.operator_kwargs,
        **unit.dag_kwargs,
    )
