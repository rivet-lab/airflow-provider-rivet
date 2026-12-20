"""The MySQL settings, grants and replica id a CDC stream needs."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from . import base
from .base import FAIL, PASS, SKIP, WARN, Check, _first, _reached, _rows

MYSQL_CDC_SETTINGS = (
    ("log_bin", ("1", "ON"), "enable the binary log: `log_bin` (and a `server_id`) under [mysqld], then restart"),
    ("binlog_format", ("ROW",), "SET PERSIST binlog_format = 'ROW';"),
    ("binlog_row_image", ("FULL",), "SET PERSIST binlog_row_image = 'FULL';"),
    ("binlog_row_metadata", ("FULL",), "SET PERSIST binlog_row_metadata = 'FULL';"),
)
MYSQL_GRANTS = ("REPLICATION SLAVE", "REPLICATION CLIENT", "SELECT")
MYSQL_GRANT_NAMES = {"BINLOG MONITOR": "REPLICATION CLIENT", "REPLICATION REPLICA": "REPLICATION SLAVE"}
RIVET_DEFAULT_SERVER_ID = 4271


def mysql_source(
    source: Any, server_id: int | None, connect: Callable[[Any], Any] | None = None, tls: str | None = None
) -> list[Check]:
    """The MySQL settings, grants and replica id a CDC stream needs, read from the source as rivet will read them."""
    name = "mysql cdc"
    sql = "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata; SHOW GRANTS"
    if connect is None:
        driver = base._optional("MySQLdb", "pymysql")
        if driver is None:
            return [
                Check(
                    name,
                    SKIP,
                    "no MySQL driver on this worker (MySQLdb or pymysql), so it was not reached",
                    f"run by hand: {sql}",
                )
            ]

        def _connect(c: Any) -> Any:
            password = "passwd" if driver.__name__ == "MySQLdb" else "password"
            args = {
                "host": c.host,
                "port": int(c.port or 3306),
                "user": c.login,
                password: c.password or "",
                "connect_timeout": 10,
            }
            if tls not in (None, "disable"):
                args.update(
                    {"ssl_mode": "REQUIRED"} if driver.__name__ == "MySQLdb" else {"ssl": {"fake_flag_to_enable_tls": True}}
                )
            return driver.connect(**args)

        connect = _connect

    db, refused = _reached(name, connect, source, f"{source.host}:{source.port or 3306}", f"run by hand: {sql}")
    if refused:
        return refused
    out: list[Check] = []
    try:
        cur = db.cursor()
        values = {}
        for variable, _, _ in MYSQL_CDC_SETTINGS:
            values[variable] = _first(cur, f"SELECT @@global.{variable}")
        for variable, wanted, fix in MYSQL_CDC_SETTINGS:
            got = values[variable]
            if got is None:
                out.append(Check(f"mysql {variable}", WARN, "could not be read", f"run by hand: SELECT @@global.{variable};"))
                continue
            ok = str(got).upper() in wanted
            out.append(Check(f"mysql {variable}", PASS if ok else FAIL, f"is {got}", "" if ok else fix))
        replicating = _rows(cur, "SHOW REPLICA STATUS") or _rows(cur, "SHOW SLAVE STATUS")
        if replicating:
            relog = _first(cur, "SELECT @@global.log_replica_updates") or _first(cur, "SELECT @@global.log_slave_updates")
            ok = str(relog).upper() in ("1", "ON")
            out.append(
                Check(
                    "mysql log_replica_updates",
                    PASS if ok else FAIL,
                    f"this server is a replica and log_replica_updates is {relog}",
                    "" if ok else "log_replica_updates = ON under [mysqld] (read-only at run time), then restart",
                )
            )
        held = _mysql_grants(str(r[0]) for r in _rows(cur, "SHOW GRANTS"))
        missing = [g for g in MYSQL_GRANTS if g not in held]
        out.append(
            Check(
                "mysql grants",
                FAIL if missing else PASS,
                f"missing {', '.join(missing)}" if missing else "REPLICATION SLAVE, REPLICATION CLIENT, SELECT",
                f"GRANT {', '.join(missing)} ON *.* TO '{source.login}'@'%';" if missing else "",
            )
        )
        own = _first(cur, "SELECT @@global.server_id")
        if server_id is None:
            out.append(Check("mysql server_id", SKIP, "`rivet init` names the stream's server_id; the next run checks it"))
            return out
        wanted_id = server_id
        peers = [r for r in _rows(cur, "SHOW REPLICAS") or _rows(cur, "SHOW SLAVE HOSTS") if r and str(r[0]) == str(wanted_id)]
        clash = str(own) == str(wanted_id) or peers
        out.append(
            Check(
                "mysql server_id",
                WARN if clash else PASS,
                f"the stream's server_id {wanted_id} "
                + ("is taken (the server's own or a connected replica's)" if clash else f"is free (the server's is {own})"),
                "set `cdc.server_id` in the config to an id no replica of this server uses" if clash else "",
            )
        )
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
