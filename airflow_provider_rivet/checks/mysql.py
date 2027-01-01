"""The MySQL settings, grants and replica id a CDC stream needs."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from . import base
from .base import FAIL, PASS, SKIP, WARN, Check, fetch_rows, first_value, reached_or_failed

MYSQL_CDC_SETTINGS = (
    ("log_bin", ("1", "ON"), "enable the binary log: `log_bin` (and a `server_id`) under [mysqld], then restart"),
    ("binlog_format", ("ROW",), "SET PERSIST binlog_format = 'ROW';"),
    ("binlog_row_image", ("FULL",), "SET PERSIST binlog_row_image = 'FULL';"),
    ("binlog_row_metadata", ("FULL",), "SET PERSIST binlog_row_metadata = 'FULL';"),
)
MYSQL_GRANTS = ("REPLICATION SLAVE", "REPLICATION CLIENT", "SELECT")
MYSQL_GRANT_NAMES = {"BINLOG MONITOR": "REPLICATION CLIENT", "REPLICATION REPLICA": "REPLICATION SLAVE"}
RIVET_DEFAULT_SERVER_ID = 4271


def _connector(driver: Any, tls: str | None) -> Callable[[Any], Any]:
    """The function that opens a connection to a source Connection with `driver`, over TLS unless `tls` is off."""

    def _connect(c: Any) -> Any:
        password = "passwd" if driver.__name__ == "MySQLdb" else "password"
        args = {"host": c.host, "port": int(c.port or 3306), "user": c.login, password: c.password or "", "connect_timeout": 10}
        if tls not in (None, "disable"):
            args.update({"ssl_mode": "REQUIRED"} if driver.__name__ == "MySQLdb" else {"ssl": {"fake_flag_to_enable_tls": True}})
        return driver.connect(**args)

    return _connect


def _setting_checks(cur: Any) -> list[Check]:
    """One check per binary-log setting a CDC stream needs, and the replica's `log_replica_updates` when it is one."""
    out: list[Check] = []
    values = {variable: first_value(cur, f"SELECT @@global.{variable}") for variable, _, _ in MYSQL_CDC_SETTINGS}
    for variable, wanted, fix in MYSQL_CDC_SETTINGS:
        got = values[variable]
        if got is None:
            out.append(Check(f"mysql {variable}", WARN, "could not be read", f"run by hand: SELECT @@global.{variable};"))
            continue
        ok = str(got).upper() in wanted
        out.append(Check(f"mysql {variable}", PASS if ok else FAIL, f"is {got}", "" if ok else fix))
    if fetch_rows(cur, "SHOW REPLICA STATUS") or fetch_rows(cur, "SHOW SLAVE STATUS"):
        relog = first_value(cur, "SELECT @@global.log_replica_updates") or first_value(cur, "SELECT @@global.log_slave_updates")
        ok = str(relog).upper() in ("1", "ON")
        out.append(
            Check(
                "mysql log_replica_updates",
                PASS if ok else FAIL,
                f"this server is a replica and log_replica_updates is {relog}",
                "" if ok else "log_replica_updates = ON under [mysqld] (read-only at run time), then restart",
            )
        )
    return out


def _grants_check(cur: Any, login: Any) -> Check:
    """Whether the login holds the privileges a CDC stream reads with."""
    held = _mysql_grants(str(r[0]) for r in fetch_rows(cur, "SHOW GRANTS"))
    missing = [g for g in MYSQL_GRANTS if g not in held]
    return Check(
        "mysql grants",
        FAIL if missing else PASS,
        f"missing {', '.join(missing)}" if missing else "REPLICATION SLAVE, REPLICATION CLIENT, SELECT",
        f"GRANT {', '.join(missing)} ON *.* TO '{login}'@'%';" if missing else "",
    )


def _process_check(cur: Any, login: Any) -> Check:
    """Whether the login holds PROCESS, which rivet 0.35 and later asks of a MySQL CDC login."""
    held = "PROCESS" in _mysql_grants(str(r[0]) for r in fetch_rows(cur, "SHOW GRANTS"))
    return Check(
        "mysql PROCESS",
        PASS if held else WARN,
        "held" if held else "not held; rivet 0.35 and later asks for it",
        "" if held else f"GRANT PROCESS ON *.* TO '{login}'@'%';",
    )


def _server_id_check(cur: Any, wanted_id: int) -> Check:
    """Whether the stream's replica id is free: not the server's own and not a connected replica's."""
    own = first_value(cur, "SELECT @@global.server_id")
    peers = [
        r for r in fetch_rows(cur, "SHOW REPLICAS") or fetch_rows(cur, "SHOW SLAVE HOSTS") if r and str(r[0]) == str(wanted_id)
    ]
    clash = str(own) == str(wanted_id) or peers
    return Check(
        "mysql server_id",
        WARN if clash else PASS,
        f"the stream's server_id {wanted_id} "
        + ("is taken (the server's own or a connected replica's)" if clash else f"is free (the server's is {own})"),
        "set `cdc.server_id` in the config to an id no replica of this server uses" if clash else "",
    )


def mysql_source(
    source: Any,
    server_id: int | None,
    connect: Callable[[Any], Any] | None = None,
    tls: str | None = None,
    process: bool = False,
) -> list[Check]:
    """The MySQL settings, grants and replica id a CDC stream needs, read from the source as rivet will read them."""
    name = "mysql cdc"
    sql = "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata; SHOW GRANTS"
    if connect is None:
        driver = base.optional_modules("MySQLdb", "pymysql")
        if driver is None:
            return [
                Check(
                    name,
                    SKIP,
                    "no MySQL driver on this worker (MySQLdb or pymysql), so it was not reached",
                    f"run by hand: {sql}",
                )
            ]
        connect = _connector(driver, tls)
    db, refused = reached_or_failed(name, connect, source, f"{source.host}:{source.port or 3306}", f"run by hand: {sql}")
    if refused:
        return refused
    try:
        cur = db.cursor()
        out = [*_setting_checks(cur), _grants_check(cur, source.login)]
        if process:
            out.append(_process_check(cur, source.login))
        if server_id is None:
            out.append(Check("mysql server_id", SKIP, "`rivet init` names the stream's server_id; the next run checks it"))
        else:
            out.append(_server_id_check(cur, server_id))
    finally:
        db.close()
    return out


def _mysql_grants(lines: Iterable[str]) -> set[str]:
    """The privileges `SHOW GRANTS` gives the stream: replication ones only `ON *.*`, SELECT on any database."""
    held: set[str] = set()
    for line in lines:
        privileges, _, target = line.upper().removeprefix("GRANT ").partition(" ON ")
        names = {MYSQL_GRANT_NAMES.get(n.strip(), n.strip()) for n in privileges.split(",")}
        names = set(MYSQL_GRANTS) if "ALL PRIVILEGES" in names else names
        held |= names if target.startswith("*.*") else names & {"SELECT"}
    return held
