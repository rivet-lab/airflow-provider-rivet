"""A rivet URL from an Airflow Connection: the host as a URL authority, and the URL with its credentials encoded."""

from __future__ import annotations

import ipaddress
import re
from typing import Any
from urllib.parse import unquote

from ..codes import Code
from ..preflight import PreflightRefusal
from .engines import (
    BRACKETED_HOST_PORTS,
    DATABASE_EXTRAS,
    RAW_PATH,
    RIVET_SCHEMES,
    SCHEMES,
    SRV_SCHEMES,
    URL_EXTRAS,
    URL_UNSUPPORTED,
)
from .fields import INCOMPLETE, UNSUPPORTED, quote, yes

_HOST_CHARS = re.compile(r"[@/?#\\\s]")


def url_host(conn: Any) -> str:
    """The Connection's host as a URL authority: an IPv6 literal bracketed with its zone encoded (`%25`, RFC 6874).
    A host that holds `:` and is not IPv6 is kept as written (`db:5432`), unless the port field is set too. No host is
    refused: every URL rivet gets from a Connection is built here, and without a host its driver dials a default."""
    if not conn.host:
        raise PreflightRefusal(INCOMPLETE, f"{conn.conn_type} connection `{conn.conn_id}` has no host")
    host = str(conn.host)
    bracketed = host.startswith("[") and host.endswith("]")
    bare = host[1:-1] if bracketed else host
    address, percent, zone = bare.partition("%")
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        if ":" in host and conn.port:
            raise PreflightRefusal(
                UNSUPPORTED,
                f"connection `{getattr(conn, 'conn_id', '?')}` has host `{host}`, which holds a `:` but is no IPv6 address, "
                "and a port as well; put the port in the port field only",
            ) from None
        if _HOST_CHARS.search(host):
            raise PreflightRefusal(
                UNSUPPORTED,
                f"connection `{getattr(conn, 'conn_id', '?')}` has a host holding `@`, `/`, `?`, `#`, `\\` or whitespace, "
                "which a URL cannot carry; put the address alone in the host field",
            ) from None
        return host
    if percent:
        zone = quote(unquote(zone[2:] if bracketed and zone.startswith("25") else zone))
        address = f"{address}%25{zone}"
    return f"[{address}]"


def param(value: Any) -> str:
    return ("true" if value else "false") if isinstance(value, bool) else quote(str(value))


def database_path(scheme: str, database: str, conn_id: str) -> str:
    """The database as the URL path of `scheme`: percent-encoded where the driver decodes it, as written where rivet
    reads it itself, and refused when a character of it would end the name or the credentials there: rivet would
    connect to another database, or refuse with a wrong cause."""
    if scheme not in RAW_PATH:
        return quote(database)
    engine, cut = RAW_PATH[scheme]
    for char in cut:
        if char in database:
            raise PreflightRefusal(
                UNSUPPORTED,
                f"connection `{conn_id}` names the {engine} database `{database}`, which holds `{char}`: rivet's "
                f"{engine} URL reads that character as the end of the name or of the credentials, so it cannot "
                "carry this name; rename the database",
            )
    return database


def connection_url(conn: Any, scheme: str | None = None) -> str:
    """A rivet URL from an Airflow Connection's fields, credentials percent-encoded; an unknown scheme is refused.
    Well-known extras (`URL_EXTRAS`) become query parameters, Mongo's `srv` the `mongodb+srv` scheme; an extra in
    `URL_UNSUPPORTED` is refused; `rivet_params` is appended and wins for a parameter it names."""
    extra = getattr(conn, "extra_dejson", None) or {}
    conn_id = getattr(conn, "conn_id", "?")
    scheme = scheme or extra.get("rivet_scheme") or SCHEMES.get(conn.conn_type, conn.conn_type)
    if scheme not in RIVET_SCHEMES:
        raise PreflightRefusal(
            Code.CONNECTION_SCHEME,
            f"connection `{conn_id}` has conn_type `{conn.conn_type}`, which names no rivet URL "
            f"scheme; pass the scheme as (conn_id, scheme) or set the connection extra `rivet_scheme` to one of {RIVET_SCHEMES}",
        )
    for name, what in URL_UNSUPPORTED.get(scheme, {}).items():
        if extra.get(name):
            raise PreflightRefusal(
                UNSUPPORTED, f"connection `{conn_id}` sets extra `{name}` ({what}), which a rivet URL cannot carry"
            )
    if yes(extra.get("srv")):
        scheme = SRV_SCHEMES.get(scheme, scheme)
    if scheme == "mongodb+srv" and conn.port:
        raise PreflightRefusal(
            UNSUPPORTED, f"connection `{conn_id}` is an SRV (`mongodb+srv`) connection with a port; clear the port"
        )
    auth = quote(conn.login or "")
    if conn.password:
        auth += ":" + quote(conn.password)
    auth += "@" if auth else ""
    host = url_host(conn)
    port = f":{conn.port}" if conn.port else BRACKETED_HOST_PORTS.get(scheme, "") if host.startswith("[") else ""
    database = str((extra.get(DATABASE_EXTRAS[scheme]) if scheme in DATABASE_EXTRAS else None) or conn.schema or "")
    own = str(extra.get("rivet_params") or "")
    named = {pair.partition("=")[0] for pair in own.split("&") if pair}
    params = [
        f"{key}={param(extra[name])}"
        for name, key in URL_EXTRAS.get(scheme, {}).items()
        if extra.get(name) not in (None, "") and key not in named
    ]
    query = "&".join([*params, *([own] if own else [])])
    return f"{scheme}://{auth}{host}{port}/{database_path(scheme, database, conn_id)}{'?' + query if query else ''}"
