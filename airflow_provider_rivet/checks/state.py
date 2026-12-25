"""The checks of the state database a task's init and run use, and of its TLS mode."""

from __future__ import annotations

import ipaddress
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qsl

from . import base
from .base import CONNECT_TRIES, FAIL, PASS, SKIP, Check

STATE_SSLMODES = ("disable", "require", "verify-ca", "verify-full")


def state(  # noqa: PLR0911
    server: Any,
    database: str | None,
    conn_id: str,
    connect: Callable[[Any], Any] | None = None,
    init_creates: bool = True,
) -> list[Check]:
    """The state database the tasks will use, by name and server, and whether it exists or can be created. `init_creates` is
    whether a task will create a missing database (`init`, or the first task in a new state directory); when none will,
    a missing database is a FAIL with the command."""
    target = database or server.schema or server.login
    where = f"`{target}` on {server.host}:{server.port or 5432} (Connection `{conn_id}`)"
    name = "state database"
    if connect is None:
        psycopg2 = base.optional_modules("psycopg2")
        if psycopg2 is None:
            return [
                Check(name, SKIP, f"{where}; psycopg2 is not installed, so it was not reached", "pip install psycopg2-binary")
            ]
        from ..connections import connection_url, with_database

        def _connect(c: Any) -> Any:
            return psycopg2.connect(connection_url(with_database(c, c.schema or "postgres")))

        connect = _connect

    try:
        db = base.connect_to(connect, server)
    except Exception as exc:
        return [
            Check(
                name,
                FAIL,
                f"{where}: cannot connect after {CONNECT_TRIES} tries ({type(exc).__name__}: {exc})",
                f"check Connection `{conn_id}`",
            )
        ]
    try:
        with db.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (target,))
            exists = cur.fetchone() is not None
            cur.execute("SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user")
            row = cur.fetchone()
            can_create = bool(row and row[0])
    finally:
        db.close()
    if exists:
        return [Check(name, PASS, f"{where} exists; every task of this source reads and writes its state there")]
    if database and can_create and init_creates:
        return [Check(name, PASS, f"{where} does not exist yet; the first task creates it (the role may CREATEDB)")]
    if database and can_create:
        return [
            Check(
                name,
                FAIL,
                f"{where} does not exist, and the config exists, so this DAG has no `init` task to create it",
                f'create it once: CREATE DATABASE "{target}"; (on the server of Connection `{conn_id}`)',
            )
        ]
    if can_create:
        return [
            Check(
                name,
                FAIL,
                f"{where} does not exist; `init` creates only a state database it names",
                f'CREATE DATABASE "{target}";',
            )
        ]
    return [
        Check(
            name,
            FAIL,
            f"{where} does not exist and the Connection's role may not create it",
            f'CREATE DATABASE "{target}"; or ALTER ROLE {server.login} CREATEDB;',
        )
    ]


def state_tls(server: Any, conn_id: str) -> Check:
    """Whether rivet will dial the state server: a remote host needs an `sslmode` rivet negotiates, or `disable`."""
    extra = getattr(server, "extra_dejson", None) or {}
    params = dict(parse_qsl(extra.get("rivet_params")))
    mode = str(params.get("sslmode") or extra.get("sslmode") or "")
    host = str(server.host or "")
    if mode in STATE_SSLMODES:
        return Check("state database tls", PASS, f"Connection `{conn_id}` says sslmode={mode}")
    if host and all(_loopback(h) for h in host.split(",")):
        return Check("state database tls", PASS, f"{host} is this machine, so no sslmode is needed")
    asked = f"says sslmode={mode}, which rivet cannot negotiate" if mode else "names no sslmode"
    return Check(
        "state database tls",
        FAIL,
        f"Connection `{conn_id}` points at {host}, a remote host, and {asked}; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)",
        "set the Connection's extra sslmode: `require` (or `verify-ca`, `verify-full`) with TLS on the state server, "
        "or `disable` for plaintext on a private network",
    )


def _loopback(host: str) -> bool:
    """Whether a host stays on this machine as rivet reads it: localhost, a loopback address, or a socket path."""
    host = host.strip().removeprefix("[").removesuffix("]")
    if host.lower() == "localhost" or host.startswith("/"):
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback and getattr(address, "ipv4_mapped", None) is None
