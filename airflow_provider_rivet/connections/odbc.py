"""An odbc.ini data source read as unixODBC reads it, in the shape `connection_url` takes from a Connection."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..preflight import PreflightRefusal
from .engines import EZCONNECT, ODBC_DRIVERS, ODBC_FIELDS
from .fields import UNSUPPORTED, yes


@dataclass(frozen=True)
class OdbcConnection:
    """An odbc.ini data source in the shape `connection_url` reads from an Airflow Connection; `repr` leaves out the password and the extras."""

    conn_id: str
    conn_type: str
    host: str | None
    port: int | None
    login: str | None
    password: str | None = field(repr=False)
    schema: str | None
    extra_dejson: Mapping[str, Any] = field(default_factory=dict, repr=False)


class OdbcFileUnavailable(Exception):
    """The odbc.ini cannot be read at all; `reason` says why, without a word of its content."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def odbc_section(path: str, name: str) -> dict[str, str] | None:
    """The keys (lower-cased) of the data source `name` in the odbc.ini at `path`, read as unixODBC reads it (each rule
    measured with `isql -v`): the name matches in ASCII case-insensitively with its padding trimmed, only the first
    section of that name counts, and the first value of a key wins. `;` and `#` start a comment, and a key is split from
    its value at the first `=`. The first line of substance must be a header at column 0, or unixODBC finds no data
    source in the file; after that an indented or unclosed `[name` is a header too. Only the chosen section is decoded,
    so a stray byte elsewhere in a shared file does no harm."""
    try:
        data = Path(path).read_bytes()
    except OSError as exc:
        raise OdbcFileUnavailable(
            "does not exist on this worker" if isinstance(exc, FileNotFoundError) else f"cannot be read ({exc.strerror})"
        ) from None
    wanted = name.encode(errors="backslashreplace").lower()
    lines = [
        (number, line)
        for number, line in enumerate(data.splitlines(), 1)
        if line.strip() and not line.strip().startswith((b";", b"#"))
    ]
    if lines and not lines[0][1].startswith(b"["):
        raise PreflightRefusal(
            UNSUPPORTED,
            f"{path} is not a readable odbc.ini: line {lines[0][0]} is neither a comment nor inside a [section], "
            "and unixODBC finds no data source in such a file",
        )
    found: dict[bytes, bytes] | None = None
    for _, line in lines:
        body = line.strip()
        if body.startswith(b"["):
            if found is not None:
                break
            found = {} if body[1:].partition(b"]")[0].strip().lower() == wanted else None
        elif found is not None:
            key, equals, value = body.partition(b"=")
            if equals:
                found.setdefault(key.strip().lower(), value.strip())
    if found is None:
        return None
    try:
        return {key.decode(): value.decode() for key, value in found.items()}
    except UnicodeDecodeError:
        raise PreflightRefusal(
            UNSUPPORTED,
            f"ODBC data source [{name}] in {path} holds bytes that are not UTF-8, which the provider cannot read: "
            f"save the file as UTF-8, or create an Airflow Connection `{name}` instead",
        ) from None


def odbc_connection(path: str, name: str) -> OdbcConnection | None:
    """The data source `[name]` of the odbc.ini at `path` (`odbc_section`), or None when the file has no such section.
    A file that cannot be read raises `OdbcFileUnavailable`. A driver rivet has no URL for, or a port that is no port
    number, is refused: the data source exists, so a fallback would hide it."""
    section = odbc_section(path, name)
    if section is None:
        return None
    driver = section.get("driver", "")
    conn_type = next((kind for word, kind in ODBC_DRIVERS if word in driver.lower()), None)
    where = f"ODBC data source [{name}] in {path}"
    if conn_type is None:
        why = (
            "MongoDB's ODBC driver reads through the BI Connector's MySQL protocol, not the database rivet reads"
            if "mongo" in driver.lower()
            else "rivet reads MySQL, PostgreSQL, SQL Server and Oracle data sources from odbc.ini"
        )
        raise PreflightRefusal(
            UNSUPPORTED, f"{where} uses driver `{driver}`; {why}: create an Airflow Connection `{name}` instead"
        )
    values = {f: next((section[k].strip() for k in keys if section.get(k, "").strip()), None) for f, keys in ODBC_FIELDS.items()}
    if conn_type == "mssql":
        odbc_sqlserver(section, values, where)
    elif conn_type == "oracle":
        odbc_oracle(values, where)
    port = values.pop("port")
    if port is not None and not (port.isascii() and port.isdigit()):
        raise PreflightRefusal(UNSUPPORTED, f"{where} has port `{port}`, which is no number")
    if port is not None and int(port) > 65535:
        raise PreflightRefusal(UNSUPPORTED, f"{where} has port `{port}`, which is above 65535")
    return OdbcConnection(conn_id=name, conn_type=conn_type, port=int(port) if port else None, **values)


def odbc_sqlserver(section: Mapping[str, str], values: dict[str, Any], where: str) -> None:
    """SQL Server's `Server`: `[tcp:]host[,port]`; a named instance (`host\\name`) and Windows or Entra sign-in are
    refused, since a rivet URL carries a host, a port and a password."""
    if yes(section.get("trusted_connection")) or section.get("authentication"):
        raise PreflightRefusal(
            UNSUPPORTED, f"{where} signs in with Windows or Entra ID; rivet signs in with a SQL login: set UID and PWD"
        )
    host = values["host"]
    if host is None:
        return
    if "\\" in host:
        raise PreflightRefusal(
            UNSUPPORTED, f"{where} names the instance `{host}`; give the instance's TCP port: Server = host,port"
        )
    host, comma, port = host.removeprefix("tcp:").partition(",")
    values["host"] = host.strip() or None
    if comma:
        values["port"] = port.strip()


def odbc_oracle(values: dict[str, Any], where: str) -> None:
    """Oracle's `ServerName` as EZConnect `[//]host[:port]/service`, the service becoming the database; a tnsnames.ora
    alias is refused, since resolving it needs the worker's Oracle network files."""
    if values["host"] is None:
        raise PreflightRefusal(UNSUPPORTED, f"{where} has no ServerName: write ServerName = host:port/service")
    match = EZCONNECT.fullmatch(values["host"])
    if match is None:
        raise PreflightRefusal(
            UNSUPPORTED,
            f"{where} names `{values['host']}`, a tnsnames.ora alias; write ServerName = host:port/service, or create "
            "an Airflow Connection",
        )
    values["host"], values["schema"] = match["host"], match["service"]
    if match["port"] is not None:
        values["port"] = match["port"]
