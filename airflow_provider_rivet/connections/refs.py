"""The database a task names: an Airflow Connection, else an ODBC data source, and the refusals when neither exists."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from ..codes import Code
from ..preflight import PreflightRefusal
from .odbc import OdbcConnection, OdbcFileUnavailable, odbc_connection

REF_KEYS = {"conn_id", "scheme", "database", "odbc_ini", "dsn"}


def database_ref(ref: Any) -> dict[str, Any]:
    """An `env_from_connections` value as a dict: `conn_id`, `(conn_id, scheme)`, or a dict of `conn_id` and optional
    `scheme`, `database` (instead of the Connection's own) and `odbc_ini` (the file whose data source `dsn`, default
    `conn_id`, is used when no Airflow Connection has that id)."""
    if isinstance(ref, str):
        return {"conn_id": ref}
    if isinstance(ref, Mapping):
        unknown = sorted(set(ref) - REF_KEYS)
        if unknown or not ref.get("conn_id"):
            raise ValueError(
                f"an env_from_connections dict has `conn_id` and optionally {sorted(REF_KEYS - {'conn_id'})}; got {sorted(ref)}"
            )
        return dict(ref)
    conn_id, scheme = ref
    return {"conn_id": conn_id, "scheme": scheme}


def missing_connection(
    conn_id: str, odbc_ini: str | None = None, dsn: str | None = None, unreadable: str | None = None
) -> PreflightRefusal:
    """The refusal of a Connection no backend defines (and, with `odbc_ini`, no data source `dsn` of that file, or the
    file itself `unreadable` for the reason given): final, since a retry cannot create it."""
    return PreflightRefusal(
        Code.CONNECTION_MISSING,
        f"connection `{conn_id}` is not defined in the metadata database or any secrets backend this worker reads"
        + (f", and {odbc_ini} {unreadable or f'has no data source [{dsn}]'}" if odbc_ini else "")
        + ("; create it, put a readable odbc.ini there," if unreadable else "; create it,")
        + " or correct the id the task names",
    )


def missing_variable(key: str, env_name: str) -> PreflightRefusal:
    """The refusal of an Airflow Variable no backend defines: the one that names a source's secret. Final, since a retry
    cannot create it; the remedy names the Variable and what it fills."""
    return PreflightRefusal(
        Code.VARIABLE_MISSING,
        f"airflow variable `{key}` is not defined in the metadata database or any secrets backend this worker reads; it "
        f"fills `{env_name}`, which the config reads as `${{{env_name}}}`: set it with `airflow variables set {key} "
        f"projects/<project>/secrets/<secret>`, or AIRFLOW_VAR_{key} in the worker's environment; a retry cannot create it",
    )


def resolve_database(ref: Mapping[str, Any], lookup: Callable[[str], Any]) -> tuple[Any, str | None]:
    """The database an `env_from_connections` entry (`database_ref`) names, and the data source it was read from:
    `lookup(conn_id)` (the Connection, or None when no backend defines it), else with `odbc_ini` the data source `dsn`
    (default the id) of that file, `None` naming no data source; its `database` instead of the one stored."""
    conn_id, odbc_ini = ref["conn_id"], ref.get("odbc_ini")
    dsn = ref.get("dsn") or conn_id
    conn, source = lookup(conn_id), None
    if conn is None and odbc_ini:
        try:
            conn, source = odbc_connection(odbc_ini, dsn), dsn
        except OdbcFileUnavailable as exc:
            raise missing_connection(conn_id, odbc_ini, unreadable=exc.reason) from None
    if conn is None:
        raise missing_connection(conn_id, odbc_ini, dsn)
    return with_database(conn, ref.get("database")), source


def with_database(conn: Any, database: str | None) -> Any:
    """`conn` with its database (`schema`) replaced, the Connection itself untouched; `conn` when `database` is None."""
    if database is None:
        return conn
    fields = {name: getattr(conn, name, None) for name in ("conn_id", "conn_type", "host", "port", "login", "password")}
    return OdbcConnection(**fields, schema=database, extra_dejson=dict(getattr(conn, "extra_dejson", None) or {}))
