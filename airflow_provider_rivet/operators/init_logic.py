"""What `rivet init` writes and refuses, as functions of values: no Airflow, no task."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..connections import kind_of
from ..engine_names import CLICKHOUSE
from ..exports import entries_of, mode_of, name_of, tables_of
from ..preflight import PreflightRefusal, read_config
from ..sources_origin import SETTING_FLAGS
from .config_files import places


def clash_text(target: Path, other: Path, shared: Sequence[str]) -> str:
    """The refusal of a config that writes where `other` writes too."""
    return (
        f"the config `rivet init` wrote for {target.name} writes to {', '.join(shared)}, as {other} does; give each "
        f"source its own place in init_args (`--gcs-bucket`/`--s3-bucket`, `--bigquery-dataset {target.stem}`, "
        f"`--clickhouse-database {target.stem}`); no config was written"
    )


def shared_places(doc: Mapping[str, Any], target: Path) -> str | None:
    """The refusal text when `doc` writes where another config of the folder writes (one bucket prefix: their files mix;
    one warehouse dataset or database: two sources' tables of one name become one table), else None."""
    mine = places(doc)
    for other in sorted(target.parent.glob("*.yaml")):
        if other == target:
            continue
        try:
            shared = sorted(mine & places(read_config(str(other))))
        except PreflightRefusal:
            continue
        if shared:
            return clash_text(target, other, shared)
    return None


def settings_line(init_args: Sequence[str], origins: Mapping[str, str]) -> str | None:
    """The one log line of the bucket, project, dataset, TLS mode and schema `rivet init` is given, each with the layer
    that gave it (`init_args` for a flag written there); `None` when it is given none. Credentials are no such flag."""
    parts = []
    for key, flag in SETTING_FLAGS.items():
        for index, arg in enumerate(init_args):
            if arg == flag and index + 1 < len(init_args):
                parts.append(f"{key} `{init_args[index + 1]}` from {origins.get(key, '`init_args`')}")
            elif arg.startswith(f"{flag}="):
                parts.append(f"{key} `{arg.partition('=')[2]}` from {origins.get(key, '`init_args`')}")
    return "rivet init takes " + "; ".join(parts) if parts else None


def has_flag(args: Sequence[str], flag: str) -> bool:
    """Whether `args` carry `flag`, bare or as `flag=value`."""
    return any(a == flag or a.startswith(f"{flag}=") for a in args)


def clickhouse_login(
    init_args: Sequence[str], conn_ids: Sequence[str], lookup: Callable[[str], Any]
) -> tuple[list[str], str | None]:
    """`--clickhouse-user <login>` of the first ClickHouse Connection of `conn_ids`, and its id, when `init_args` name a
    ClickHouse endpoint and no user: `rivet init` would write `user: default`, and the load would be refused by a server
    that knows the Connection's login only (#169). `lookup` is called only when the login is wanted."""
    if not has_flag(init_args, "--clickhouse-url") or has_flag(init_args, "--clickhouse-user"):
        return [], None
    for conn_id in conn_ids:
        conn = lookup(conn_id)
        try:
            kind = kind_of(conn)
        except PreflightRefusal:
            continue
        if kind == CLICKHOUSE and getattr(conn, "login", None):
            return ["--clickhouse-user", str(conn.login)], conn_id
    return [], None


def init_argv(mode: str, source_env: str, draft: Path, init_args: Sequence[str]) -> list[str]:
    """The `rivet init` command line that writes the draft."""
    cdc = ["--mode", "cdc"] if mode == "cdc" else []
    return ["init", "--source-env", source_env, *cdc, "-o", str(draft), *init_args]


def exports_written(doc: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The exports of a written config, as the task's XCom lists them."""
    return [{"name": name_of(e), "mode": mode_of(e), "tables": tables_of(e)} for e in entries_of(doc)]


def export_line(export: Mapping[str, Any]) -> str:
    """The log line of one written export."""
    tables = export["tables"]
    return f"export {export['name']} ({export['mode']}){': ' + ', '.join(tables) if tables else ''}"
