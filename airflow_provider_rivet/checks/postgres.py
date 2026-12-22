"""What a PostgreSQL CDC stream needs: `wal_level`, a role with REPLICATION, a free replication slot."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from . import base
from .base import FAIL, PASS, SKIP, Check, _first, _reached


def postgres_source(source: Any, slot: str | None = None, connect: Callable[[Any], Any] | None = None) -> list[Check]:
    """What a PostgreSQL CDC stream needs: `wal_level = logical`, a role with REPLICATION, a free replication slot."""
    name = "postgres cdc"
    if connect is None:
        psycopg2 = base._optional("psycopg2")
        if psycopg2 is None:
            return [Check(name, SKIP, "psycopg2 is not installed, so the source was not reached", "run by hand: SHOW wal_level;")]
        from ..connections import connection_url

        def _connect(c: Any) -> Any:
            return psycopg2.connect(connection_url(c, "postgresql"))

        connect = _connect

    db, refused = _reached(name, connect, source, str(source.host), "check the source Connection")
    if refused:
        return refused
    try:
        with db.cursor() as cur:
            wal = _first(cur, "SHOW wal_level")
            replication = _first(cur, "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user")
            free = _first(
                cur,
                "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)",
            )
            slots = _first(cur, "SELECT array_agg(slot_name) FROM pg_replication_slots") or []
    finally:
        db.close()
    return [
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
