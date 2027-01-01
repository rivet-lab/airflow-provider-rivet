"""What a PostgreSQL CDC stream needs: `wal_level`, a role with REPLICATION, a free replication slot."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from . import base
from .base import FAIL, PASS, SKIP, WARN, Check, first_value, reached_or_failed

PUBLICATIONS = "SELECT array_agg(pubname) FROM pg_publication"
MAY_CREATE = "SELECT rolsuper OR has_database_privilege(current_user, current_database(), 'CREATE') FROM pg_roles WHERE rolname = current_user"


def _not_owned(tables: Sequence[str]) -> str:
    """The query for the listed tables that exist and that the current role does not own (by membership)."""
    named = ", ".join("'" + t.replace("'", "''") + "'" for t in tables)
    return (
        f"SELECT array_agg(t) FROM unnest(ARRAY[{named}]::text[]) t WHERE to_regclass(t) IS NOT NULL "
        "AND NOT pg_has_role(current_user, (SELECT relowner FROM pg_class WHERE oid = to_regclass(t)), 'USAGE')"
    )


def _publication_check(cur: Any, source: Any, slot: str | None, slots: Sequence[str], tables: Sequence[str]) -> Check:
    """Whether a new slot can be read through a publication (rivet 0.35 and later): the slot exists, or a publication of its
    name does, or the role may create one (CREATE on the database and ownership of each captured table)."""
    name = "postgres publication"
    if slot in slots:
        return Check(name, PASS, f"the stream's slot `{slot}` exists and keeps its plugin")
    if slot and slot in (first_value(cur, PUBLICATIONS) or []):
        return Check(name, PASS, f"the publication `{slot}` exists")
    may = first_value(cur, MAY_CREATE)
    foreign = first_value(cur, _not_owned(tables)) if tables else None
    if may and not foreign:
        return Check(name, PASS, "the role may create the publication")
    what = f"the role does not own {', '.join(foreign or [])}" if may else "the role has no CREATE on the database"
    named = slot or "<slot>"
    return Check(
        name,
        FAIL if slot else WARN,
        f"no publication `{named}`, and {what}" + ("" if slot else " (the slot is named when the config exists)"),
        f"GRANT CREATE ON DATABASE <db> TO {source.login}; and own the tables, or as their owner: "
        f"CREATE PUBLICATION {named} FOR TABLE ONLY {', '.join(tables) or '<tables>'};",
    )


def postgres_source(
    source: Any,
    slot: str | None = None,
    connect: Callable[[Any], Any] | None = None,
    publication: bool = False,
    tables: Sequence[str] = (),
) -> list[Check]:
    """What a PostgreSQL CDC stream needs: `wal_level = logical`, a role with REPLICATION, a free replication slot, and for
    `publication` (rivet 0.35 and later) a publication a new slot reads through."""
    name = "postgres cdc"
    if connect is None:
        psycopg2 = base.optional_modules("psycopg2")
        if psycopg2 is None:
            return [Check(name, SKIP, "psycopg2 is not installed, so the source was not reached", "run by hand: SHOW wal_level;")]
        from ..connections import connection_url

        def _connect(c: Any) -> Any:
            return psycopg2.connect(connection_url(c, "postgresql"))

        connect = _connect

    db, refused = reached_or_failed(name, connect, source, str(source.host), "check the source Connection")
    if refused:
        return refused
    try:
        with db.cursor() as cur:
            wal = first_value(cur, "SHOW wal_level")
            replication = first_value(cur, "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user")
            free = first_value(
                cur,
                "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)",
            )
            slots = first_value(cur, "SELECT array_agg(slot_name) FROM pg_replication_slots") or []
            found = _publication_check(cur, source, slot, slots, tables) if publication else None
    finally:
        db.close()
    out = [
        Check(
            "postgres wal_level",
            PASS if wal == "logical" else FAIL,
            f"is {wal}",
            "ALTER SYSTEM SET wal_level = logical; then restart",
        ),
        Check(
            "postgres replication role",
            PASS if replication else FAIL,
            "the role may replicate" if replication else "the role has no REPLICATION",
            f"ALTER ROLE {source.login} REPLICATION;",
        ),
        Check("postgres replication slots", PASS, f"the stream's slot `{slot}` exists")
        if slot in slots
        else Check(
            "postgres replication slots",
            PASS if (free or 0) > 0 else FAIL,
            f"{free} free",
            "raise max_replication_slots, or drop an unused slot",
        ),
    ]
    return [*out, found] if found else out
