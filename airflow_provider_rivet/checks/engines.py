"""The one table of source engines: what each is called by a Connection and by `rivet init --discover`, how its CDC
settings are read, and how its first run reads a baseline. A new engine is one row."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .._yaml import text_of
from ..exports import mapping_of, server_id_of, slot_of
from .base import SKIP, Check, value_of
from .mysql import RIVET_DEFAULT_SERVER_ID, mysql_source
from .postgres import postgres_source

SourceCheck = Callable[[Any, Mapping[str, Any], Sequence[str]], list[Check]]


@dataclass(frozen=True)
class Engine:
    """One source engine: its names (`name` is rivet's, `label` the one the messages use), its CDC check and whether one stream reads a table set's baselines by recipe."""

    name: str
    label: str
    conn_types: tuple[str, ...]
    source_check: SourceCheck
    one_stream: Callable[[Sequence[Mapping[str, Any]]], bool]


def _mysql_check(conn: Any, doc: Mapping[str, Any], init_args: Sequence[str]) -> list[Check]:
    """The MySQL CDC check with the replica id and the TLS mode the config (else `init_args`) names."""
    tls = mapping_of(mapping_of(doc.get("source")).get("tls"))
    mode = str(text_of(tls.get("mode")) or "verify-full") if tls else value_of(init_args, "--tls")
    return mysql_source(conn, server_id_of(doc, RIVET_DEFAULT_SERVER_ID), tls=mode)


def _postgres_check(conn: Any, doc: Mapping[str, Any], init_args: Sequence[str]) -> list[Check]:
    """The PostgreSQL CDC check with the slot the config names."""
    return postgres_source(conn, slot_of(doc))


ENGINES = (
    Engine("mysql", "MySQL", ("mysql",), _mysql_check, lambda tables: True),
    Engine(
        "postgres",
        "PostgreSQL",
        ("postgres", "postgresql"),
        _postgres_check,
        lambda tables: all(t.get("schema") == "public" for t in tables),
    ),
)


def by_conn_type(conn_type: str) -> Engine | None:
    """The engine a Connection of `conn_type` is, or None."""
    return next((e for e in ENGINES if conn_type in e.conn_types), None)


def by_name(name: Any) -> Engine | None:
    """The engine `rivet init --discover` calls `name`, or None."""
    return next((e for e in ENGINES if e.name == name), None)


def source_checks(conn: Any, conn_id: str, doc: Mapping[str, Any], init_args: Sequence[str]) -> list[Check]:
    """The source's CDC settings, read with the Connection its tasks read it with."""
    kind = str(getattr(conn, "conn_type", "") or "")  # pragma: no mutate - "" and None both read as no type
    engine = by_conn_type(kind)
    if engine is None:
        names = " and ".join(e.label for e in ENGINES)
        return [Check("source", SKIP, f"Connection `{conn_id}` is of type `{kind}`; only {names} are checked")]
    return engine.source_check(conn, doc, init_args)
