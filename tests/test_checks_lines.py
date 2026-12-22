"""Each check of the preflight: its name and outcome exactly, and that it says what it found and what to change, with the values it
found; the words around them are free."""

from __future__ import annotations

import os
import re
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

import pytest

from airflow_provider_rivet import checks
from airflow_provider_rivet.checks import Check


class Like:
    """What a check must be: its name and status exactly, a detail and a fix that are there or not, and the values its text
    carries (numbers, paths, names, setting values); the words around them are free."""

    def __init__(self, name: str, status: str, detail: str, fix: str = "") -> None:
        self.name, self.status, self.detail, self.fix = name, status, detail, fix

    @staticmethod
    def values(text: str) -> list[str]:
        found = re.findall(r"[\w.:/-]*[\d_./:][\w.:/-]*|\b[A-Z][A-Z_]{2,}\b", text)
        return [v.strip(".,;:") for v in found if v.strip(".,;:")]

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Check):
            return NotImplemented
        return (
            (other.name, other.status) == (self.name, self.status)
            and all(bool(have) == bool(want) for have, want in ((other.detail, self.detail), (other.fix, self.fix)))
            and all(v in other.detail for v in self.values(self.detail))
            and all(v in other.fix for v in self.values(self.fix))
        )

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"Like({self.name!r}, {self.status!r}, {self.detail!r}, {self.fix!r})"


class Db:
    """A database whose queries are answered from `answers` (a list of rows, or an exception to raise); any other fails."""

    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers, self.asked, self.answer, self.closed = answers, [], [], False

    def cursor(self) -> Db:
        return self

    def __enter__(self) -> Db:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self.asked.append(sql if params is None else (sql, params))
        answer = self.answers.get(sql, Exception("no such query"))
        if isinstance(answer, Exception):
            raise answer
        self.answer = answer

    def fetchone(self) -> Any:
        return self.answer[0] if self.answer else None

    def fetchall(self) -> Any:
        return self.answer

    def close(self) -> None:
        self.closed = True


MYSQL = NS(host="db.example", port=None, login="rivet", password="pw")
MYSQL_OK = {
    "SELECT @@global.log_bin": [(1,)],
    "SELECT @@global.binlog_format": [("ROW",)],
    "SELECT @@global.binlog_row_image": [("FULL",)],
    "SELECT @@global.binlog_row_metadata": [("FULL",)],
    "SHOW REPLICA STATUS": [],
    "SHOW SLAVE STATUS": [],
    "SHOW GRANTS": [("GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO `rivet`@`%`",)],
    "SELECT @@global.server_id": [(7,)],
    "SHOW REPLICAS": [],
    "SHOW SLAVE HOSTS": [],
}


def mysql(answers: dict[str, Any], server_id: int | None = 4271) -> list[Check]:
    db = Db({**MYSQL_OK, **answers})
    found = checks.mysql_source(MYSQL, server_id, lambda source: db)
    assert db.closed is True
    return found


PG = NS(host="pg.example", login="rivet")
PG_OK = {
    "SHOW wal_level": [("logical",)],
    "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user": [(True,)],
    "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)": [(3,)],
}


def postgres(answers: dict[str, Any]) -> list[Check]:
    db = Db({**PG_OK, **answers})
    found = checks.postgres_source(PG, lambda source: db)
    assert db.closed is True
    return found


STATE_SERVER = NS(host="pg.example", port=None, schema="app", login="rivet", extra_dejson={})
EXISTS = "SELECT 1 FROM pg_database WHERE datname = %s"
CAN_CREATE = "SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user"


def state(answers: dict[str, Any], database: str | None = "rivet_state_shop", server: Any = STATE_SERVER) -> list[Check]:
    db = Db({EXISTS: [(1,)], CAN_CREATE: [(False,)], **answers})
    found = checks.state(server, database, "rivet_state", lambda s: db)
    assert db.closed and db.asked[0] == (EXISTS, (database or server.schema,))
    return found


def state_tls(host: str | None, **extra: Any) -> Check:
    return checks.state_tls(NS(host=host, extra_dejson=extra), "rivet_state")


class Bucket:
    location = "EU"

    def __init__(self, fail: bool = False) -> None:
        self.fail, self.names, self.deleted = fail, [], False

    def blob(self, name: str) -> Bucket:
        self.names.append(name)
        return self

    def upload_from_string(self, data: bytes) -> None:
        self.uploaded = data
        if self.fail:
            raise PermissionError("denied")

    def delete(self) -> None:
        self.deleted = True


class Storage:
    def __init__(self, bucket: Bucket | None, lookup: Exception | None = None) -> None:
        self.bucket, self.lookup, self.listed = bucket, lookup, []

    def lookup_bucket(self, name: str) -> Bucket | None:
        if self.lookup:
            raise self.lookup
        self.asked = name
        return self.bucket

    def list_blobs(self, bucket: str, prefix: str, max_results: int) -> list[str]:
        self.listed.append((bucket, prefix, max_results))
        return []


class NotFound(Exception):
    pass


class Job:
    def __init__(self, fail: Exception | None) -> None:
        self.fail = fail

    def result(self) -> None:
        if self.fail:
            raise self.fail


class Warehouse:
    def __init__(self, location: str = "EU", get: Exception | None = None, fail: Exception | None = None) -> None:
        self.location, self.get, self.fail, self.queries, self.asked = location, get, fail, [], []

    def get_dataset(self, ref: str) -> Warehouse:
        self.asked.append(ref)
        if self.get:
            raise self.get
        return self

    def query(self, sql: str) -> Job:
        self.queries.append(sql)
        return Job(self.fail)


def test_mysql_all_good_reads_each_setting_the_grants_and_a_free_server_id() -> None:
    assert mysql({}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_with_no_stream_server_id_skips_that_check() -> None:
    assert mysql({}, None) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Check(
            name="mysql server_id",
            status="SKIP",
            detail="`rivet init` names the stream's server_id; the next run checks it",
            fix="",
        ),
    ]


def test_mysql_unreadable_and_wrong_settings_are_told_with_their_remedy() -> None:
    assert mysql(
        {
            "SELECT @@global.log_bin": [(0,)],
            "SELECT @@global.binlog_format": [("MIXED",)],
            "SELECT @@global.binlog_row_image": [(None,)],
            "SELECT @@global.binlog_row_metadata": Exception("x"),
        }
    ) == [
        Check(
            name="mysql log_bin",
            status="FAIL",
            detail="is 0",
            fix="enable the binary log: `log_bin` (and a `server_id`) under [mysqld], then restart",
        ),
        Like(name="mysql binlog_format", status="FAIL", detail="is MIXED", fix="SET PERSIST binlog_format = 'ROW';"),
        Check(
            name="mysql binlog_row_image",
            status="WARN",
            detail="could not be read",
            fix="run by hand: SELECT @@global.binlog_row_image;",
        ),
        Check(
            name="mysql binlog_row_metadata",
            status="WARN",
            detail="could not be read",
            fix="run by hand: SELECT @@global.binlog_row_metadata;",
        ),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_replica_that_logs_its_updates_passes() -> None:
    assert mysql({"SHOW REPLICA STATUS": [("x",)], "SELECT @@global.log_replica_updates": [("ON",)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Check(
            name="mysql log_replica_updates",
            status="PASS",
            detail="this server is a replica and log_replica_updates is ON",
            fix="",
        ),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_replica_on_the_old_names_that_does_not_log_its_updates_fails() -> None:
    assert mysql(
        {
            "SHOW REPLICA STATUS": Exception("n"),
            "SHOW SLAVE STATUS": [("x",)],
            "SELECT @@global.log_replica_updates": Exception("n"),
            "SELECT @@global.log_slave_updates": [(0,)],
        }
    ) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Check(
            name="mysql log_replica_updates",
            status="FAIL",
            detail="this server is a replica and log_replica_updates is 0",
            fix="log_replica_updates = ON under [mysqld] (read-only at run time), then restart",
        ),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_missing_grants_are_listed_with_the_grant_to_make() -> None:
    assert mysql({"SHOW GRANTS": [("GRANT SELECT ON *.* TO `rivet`@`%`",), ("GRANT USAGE ON x",)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Check(
            name="mysql grants",
            status="FAIL",
            detail="missing REPLICATION SLAVE, REPLICATION CLIENT",
            fix="GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'rivet'@'%';",
        ),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_all_privileges_cover_every_grant() -> None:
    assert mysql({"SHOW GRANTS": [("grant all privileges on *.* to x",)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_a_server_id_the_server_has_is_taken() -> None:
    assert mysql({"SELECT @@global.server_id": [(4271,)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Check(
            name="mysql server_id",
            status="WARN",
            detail="the stream's server_id 4271 is taken (the server's own or a connected replica's)",
            fix="set `cdc.server_id` in the config to an id no replica of this server uses",
        ),
    ]


def test_mysql_a_server_id_a_replica_has_is_taken() -> None:
    assert mysql({"SHOW REPLICAS": [(4271, "h")]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Check(
            name="mysql server_id",
            status="WARN",
            detail="the stream's server_id 4271 is taken (the server's own or a connected replica's)",
            fix="set `cdc.server_id` in the config to an id no replica of this server uses",
        ),
    ]


def test_mysql_a_replica_listed_by_the_old_name_is_found_among_others() -> None:
    assert mysql({"SHOW REPLICAS": Exception("n"), "SHOW SLAVE HOSTS": [(9,), (4271,)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Check(
            name="mysql server_id",
            status="WARN",
            detail="the stream's server_id 4271 is taken (the server's own or a connected replica's)",
            fix="set `cdc.server_id` in the config to an id no replica of this server uses",
        ),
    ]


def test_mysql_replicas_with_other_ids_or_no_columns_leave_the_id_free() -> None:
    assert mysql({"SHOW REPLICAS": [(9,), ()]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is 1", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_mysql_a_setting_is_read_in_any_case() -> None:
    assert mysql({"SELECT @@global.log_bin": [("on",)]}) == [
        Like(name="mysql log_bin", status="PASS", detail="is on", fix=""),
        Like(name="mysql binlog_format", status="PASS", detail="is ROW", fix=""),
        Like(name="mysql binlog_row_image", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql binlog_row_metadata", status="PASS", detail="is FULL", fix=""),
        Like(name="mysql grants", status="PASS", detail="REPLICATION SLAVE, REPLICATION CLIENT, SELECT", fix=""),
        Like(name="mysql server_id", status="PASS", detail="the stream's server_id 4271 is free (the server's is 7)", fix=""),
    ]


def test_postgres_all_good_reads_the_level_the_role_and_the_slots() -> None:
    assert postgres({}) == [
        Check(
            name="postgres wal_level",
            status="PASS",
            detail="is logical",
            fix="ALTER SYSTEM SET wal_level = logical; then restart",
        ),
        Check(
            name="postgres replication role", status="PASS", detail="the role may replicate", fix="ALTER ROLE rivet REPLICATION;"
        ),
        Check(
            name="postgres replication slots",
            status="PASS",
            detail="3 free",
            fix="raise max_replication_slots, or drop an unused slot",
        ),
    ]


def test_postgres_a_low_level_a_plain_role_and_no_free_slot_fail_with_their_remedy() -> None:
    assert postgres(
        {
            "SHOW wal_level": [("minimal",)],
            "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user": [(False,)],
            "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)": [(0,)],
        }
    ) == [
        Check(
            name="postgres wal_level",
            status="FAIL",
            detail="is minimal",
            fix="ALTER SYSTEM SET wal_level = logical; then restart",
        ),
        Check(
            name="postgres replication role",
            status="FAIL",
            detail="the role has no REPLICATION",
            fix="ALTER ROLE rivet REPLICATION;",
        ),
        Check(
            name="postgres replication slots",
            status="FAIL",
            detail="0 free",
            fix="raise max_replication_slots, or drop an unused slot",
        ),
    ]


def test_postgres_what_the_server_refuses_is_not_a_pass() -> None:
    assert postgres(
        {
            "SHOW wal_level": Exception("n"),
            "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user": Exception("n"),
            "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)": Exception("n"),
        }
    ) == [
        Check(
            name="postgres wal_level", status="FAIL", detail="is None", fix="ALTER SYSTEM SET wal_level = logical; then restart"
        ),
        Check(
            name="postgres replication role",
            status="FAIL",
            detail="the role has no REPLICATION",
            fix="ALTER ROLE rivet REPLICATION;",
        ),
        Check(
            name="postgres replication slots",
            status="FAIL",
            detail="None free",
            fix="raise max_replication_slots, or drop an unused slot",
        ),
    ]


def test_state_database_that_exists_is_used() -> None:
    assert state({}) == [
        Check(
            name="state database",
            status="PASS",
            detail="`rivet_state_shop` on pg.example:5432 (Connection `rivet_state`) exists; every task of this source reads and writes its state there",
            fix="",
        ),
    ]


def test_state_database_that_is_missing_is_created_by_init_when_the_role_may() -> None:
    assert state({EXISTS: [], CAN_CREATE: [(True,)]}) == [
        Check(
            name="state database",
            status="PASS",
            detail="`rivet_state_shop` on pg.example:5432 (Connection `rivet_state`) does not exist yet; `init` creates it (the role may CREATEDB)",
            fix="",
        ),
    ]


def test_state_database_that_is_missing_and_may_not_be_created_fails_with_the_statements() -> None:
    assert state({EXISTS: [], CAN_CREATE: [(False,)]}) == [
        Check(
            name="state database",
            status="FAIL",
            detail="`rivet_state_shop` on pg.example:5432 (Connection `rivet_state`) does not exist and the Connection's role may not create it",
            fix='CREATE DATABASE "rivet_state_shop"; or ALTER ROLE rivet CREATEDB;',
        ),
    ]


def test_state_database_of_the_connection_itself_is_never_created() -> None:
    assert state({EXISTS: [], CAN_CREATE: [(True,)]}, None) == [
        Check(
            name="state database",
            status="FAIL",
            detail="`app` on pg.example:5432 (Connection `rivet_state`) does not exist and the Connection's role may not create it",
            fix='CREATE DATABASE "app"; or ALTER ROLE rivet CREATEDB;',
        ),
    ]


def test_state_database_of_the_connection_on_a_port() -> None:
    assert state({}, None, NS(host="pg.example", port=6543, schema="app", login="rivet", extra_dejson={})) == [
        Check(
            name="state database",
            status="PASS",
            detail="`app` on pg.example:6543 (Connection `rivet_state`) exists; every task of this source reads and writes its state there",
            fix="",
        ),
    ]


def test_state_role_the_server_does_not_know_may_not_create() -> None:
    assert state({EXISTS: [], CAN_CREATE: []}) == [
        Check(
            name="state database",
            status="FAIL",
            detail="`rivet_state_shop` on pg.example:5432 (Connection `rivet_state`) does not exist and the Connection's role may not create it",
            fix='CREATE DATABASE "rivet_state_shop"; or ALTER ROLE rivet CREATEDB;',
        ),
    ]


def test_state_tls_mode_rivet_negotiates() -> None:
    assert [state_tls("db.example", sslmode=m) for m in ("disable", "require", "verify-ca", "verify-full")] == [
        Like(name="state database tls", status="PASS", detail="Connection `rivet_state` says sslmode=disable", fix=""),
        Like(name="state database tls", status="PASS", detail="Connection `rivet_state` says sslmode=require", fix=""),
        Like(name="state database tls", status="PASS", detail="Connection `rivet_state` says sslmode=verify-ca", fix=""),
        Like(name="state database tls", status="PASS", detail="Connection `rivet_state` says sslmode=verify-full", fix=""),
    ]


def test_state_tls_loopback_hosts_need_none() -> None:
    assert [state_tls(h) for h in ("localhost", "127.0.0.1,::1", "[::1]", "/var/run/postgresql")] == [
        Like(name="state database tls", status="PASS", detail="localhost is this machine, so no sslmode is needed", fix=""),
        Like(name="state database tls", status="PASS", detail="127.0.0.1,::1 is this machine, so no sslmode is needed", fix=""),
        Like(name="state database tls", status="PASS", detail="[::1] is this machine, so no sslmode is needed", fix=""),
        Check(
            name="state database tls",
            status="PASS",
            detail="/var/run/postgresql is this machine, so no sslmode is needed",
            fix="",
        ),
    ]


def test_state_tls_remote_host_with_no_mode() -> None:
    assert state_tls("db.example") == Check(
        name="state database tls",
        status="FAIL",
        detail="Connection `rivet_state` points at db.example, a remote host, and names no sslmode; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)",
        fix="set the Connection's extra sslmode: `require` (or `verify-ca`, `verify-full`) with TLS on the state server, or `disable` for plaintext on a private network",
    )


def test_state_tls_remote_host_with_a_mode_rivet_cannot_negotiate() -> None:
    assert state_tls("db.example", sslmode="prefer") == Check(
        name="state database tls",
        status="FAIL",
        detail="Connection `rivet_state` points at db.example, a remote host, and says sslmode=prefer, which rivet cannot negotiate; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)",
        fix="set the Connection's extra sslmode: `require` (or `verify-ca`, `verify-full`) with TLS on the state server, or `disable` for plaintext on a private network",
    )


def test_state_tls_mixed_hosts_are_remote() -> None:
    assert state_tls("localhost,db.example") == Check(
        name="state database tls",
        status="FAIL",
        detail="Connection `rivet_state` points at localhost,db.example, a remote host, and names no sslmode; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)",
        fix="set the Connection's extra sslmode: `require` (or `verify-ca`, `verify-full`) with TLS on the state server, or `disable` for plaintext on a private network",
    )


def test_state_tls_no_host_is_remote() -> None:
    assert state_tls(None) == Check(
        name="state database tls",
        status="FAIL",
        detail="Connection `rivet_state` points at , a remote host, and names no sslmode; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)",
        fix="set the Connection's extra sslmode: `require` (or `verify-ca`, `verify-full`) with TLS on the state server, or `disable` for plaintext on a private network",
    )


def test_gcs_writes_lists_and_deletes_an_object_under_the_prefix() -> None:
    assert checks.gcs("b", "shop/cdc/", Storage(Bucket())) == (
        [
            Check(
                name="gcs gs://b/shop/cdc/",
                status="PASS",
                detail="exists in EU; an object was written, listed and deleted",
                fix="",
            ),
        ],
        "EU",
    )


def test_gcs_a_bucket_that_is_missing_fails_with_the_command_to_make_it() -> None:
    assert checks.gcs("b", "p/", Storage(None)) == (
        [
            Check(
                name="gcs gs://b/p/",
                status="FAIL",
                detail="the bucket does not exist",
                fix="gcloud storage buckets create gs://b --location=<the dataset's>",
            ),
        ],
        None,
    )


def test_gcs_a_bucket_that_cannot_be_read_fails_naming_the_role() -> None:
    assert checks.gcs("b", "p/", Storage(None, PermissionError("403"))) == (
        [
            Check(
                name="gcs gs://b/p/",
                status="FAIL",
                detail="cannot read the bucket (PermissionError: 403)",
                fix="grant the worker's identity roles/storage.objectAdmin on it",
            ),
        ],
        None,
    )


def test_gcs_an_object_that_cannot_be_written_fails_and_the_location_is_still_known() -> None:
    assert checks.gcs("b", "p/", Storage(Bucket(fail=True))) == (
        [
            Check(
                name="gcs gs://b/p/",
                status="FAIL",
                detail="cannot write, list and delete there (PermissionError: denied)",
                fix="grant the worker's identity roles/storage.objectAdmin on the bucket",
            ),
        ],
        "EU",
    )


def test_bigquery_a_dataset_beside_the_bucket_passes() -> None:
    assert checks.bigquery("p", "d", "EU", Warehouse()) == [
        Like(name="bigquery p.d", status="PASS", detail="exists in EU; a table was created and dropped", fix=""),
    ]


def test_bigquery_a_dataset_with_no_bucket_to_compare_passes() -> None:
    assert checks.bigquery("p", "d", None, Warehouse()) == [
        Like(name="bigquery p.d", status="PASS", detail="exists in EU; a table was created and dropped", fix=""),
    ]


def test_bigquery_the_location_is_compared_in_any_case() -> None:
    assert checks.bigquery("p", "d", "eu", Warehouse()) == [
        Like(name="bigquery p.d", status="PASS", detail="exists in EU; a table was created and dropped", fix=""),
    ]


def test_bigquery_a_dataset_elsewhere_warns_and_still_passes_the_write() -> None:
    assert checks.bigquery("p", "d", "US", Warehouse()) == [
        Like(name="bigquery p.d", status="PASS", detail="exists in EU; a table was created and dropped", fix=""),
        Check(
            name="bigquery p.d location",
            status="WARN",
            detail="the dataset is in EU, the bucket in US",
            fix="a load reads a bucket in the dataset's location (or a region inside its multi-region); put them together",
        ),
    ]


def test_bigquery_a_dataset_that_is_missing_fails_with_the_command_to_make_it() -> None:
    assert checks.bigquery("p", "d", "EU", Warehouse(get=NotFound("x"))) == [
        Check(
            name="bigquery p.d",
            status="FAIL",
            detail="the dataset does not exist",
            fix="bq mk --dataset --location=<the bucket's> p:d",
        ),
    ]


def test_bigquery_a_dataset_that_cannot_be_read_fails_naming_the_roles() -> None:
    assert checks.bigquery("p", "d", "EU", Warehouse(get=PermissionError("403"))) == [
        Check(
            name="bigquery p.d",
            status="FAIL",
            detail="cannot read it (PermissionError: 403)",
            fix="grant roles/bigquery.dataEditor and roles/bigquery.jobUser",
        ),
    ]


def test_bigquery_a_table_that_cannot_be_made_fails_after_the_location_warning() -> None:
    assert checks.bigquery("p", "d", "US", Warehouse(fail=PermissionError("denied"))) == [
        Check(
            name="bigquery p.d location",
            status="WARN",
            detail="the dataset is in EU, the bucket in US",
            fix="a load reads a bucket in the dataset's location (or a region inside its multi-region); put them together",
        ),
        Check(
            name="bigquery p.d",
            status="FAIL",
            detail="cannot create and drop a table there (PermissionError: denied)",
            fix="grant roles/bigquery.dataEditor on the dataset and roles/bigquery.jobUser on the project",
        ),
    ]


def test_baseline_no_table_is_a_warning() -> None:
    assert [checks.baseline({}, "c.yaml"), checks.baseline({"tables": [1, "x"]}, "c.yaml")] == [
        Check(
            name="baseline",
            status="WARN",
            detail="`rivet init --discover` finds no table",
            fix="check the source's `schema`, `include` and `exclude`",
        ),
        Check(
            name="baseline",
            status="WARN",
            detail="`rivet init --discover` finds no table",
            fix="check the source's `schema`, `include` and `exclude`",
        ),
    ]


def test_baseline_many_mysql_tables_are_one_stream_each_read_by_its_recipe() -> None:
    assert checks.baseline(
        {"source_type": "mysql", "tables": [{"table": "a"}, {"table": "b", "suggested_mode": "chunked"}]}, "c.yaml"
    ) == Check(
        name="baseline", status="PASS", detail="2 tables in one stream; each baseline is read through its batch recipe", fix=""
    )


def test_baseline_many_public_postgres_tables_likewise() -> None:
    assert checks.baseline(
        {"source_type": "postgres", "tables": [{"schema": "public", "table": "a"}, {"schema": "public", "table": "b"}]}, "c.yaml"
    ) == Check(
        name="baseline", status="PASS", detail="2 tables in one stream; each baseline is read through its batch recipe", fix=""
    )


def test_baseline_postgres_tables_of_other_schemas_are_judged_one_by_one() -> None:
    assert checks.baseline(
        {
            "source_type": "postgres",
            "tables": [
                {"schema": "public", "table": "a"},
                {"schema": "app", "table": "b", "suggested_mode": "chunked", "row_estimate": 12345678},
            ],
        },
        "c.yaml",
    ) == Check(
        name="baseline",
        status="WARN",
        detail="`app.b` (~12,345,678 rows) read in one SELECT each on one connection though rivet would page them, and `tuning.statement_timeout_s` stops a SELECT (300 s under the `balanced` profile)",
        fix="after `init`, in c.yaml replace `initial: snapshot` with `backfill: auto` and add a batch export of each of these tables as its recipe (`mode: chunked`, `chunk_by_key: <key>`, `parallel: 4`); raising `tuning.statement_timeout_s` instead keeps one SELECT (rivet-lab/rivet#878)",
    )


def test_baseline_one_table_rivet_would_not_page_is_one_select() -> None:
    assert checks.baseline(
        {"source_type": "mysql", "tables": [{"table": "a", "suggested_mode": "full", "row_estimate": 5}]}, "c.yaml"
    ) == Like(name="baseline", status="PASS", detail="`a` (~5 rows) read in one SELECT each, as rivet suggests", fix="")


def test_baseline_one_table_with_no_suggestion_is_one_select() -> None:
    assert checks.baseline(
        {"source_type": "oracle", "tables": [{"schema": "s", "table": "a"}, {"table": "b", "suggested_mode": None}]}, "c.yaml"
    ) == Like(name="baseline", status="PASS", detail="`s.a`, `b` read in one SELECT each, as rivet suggests", fix="")


def test_baseline_a_table_rivet_would_page_warns_with_the_recipe() -> None:
    assert checks.baseline(
        {"source_type": "mysql", "tables": [{"table": "big", "suggested_mode": "chunked", "row_estimate": 1234567}]},
        "cfg/shop.yaml",
    ) == Check(
        name="baseline",
        status="WARN",
        detail="`big` (~1,234,567 rows) read in one SELECT each on one connection though rivet would page them, and `tuning.statement_timeout_s` stops a SELECT (300 s under the `balanced` profile)",
        fix="after `init`, in cfg/shop.yaml replace `initial: snapshot` with `backfill: auto` and add a batch export of each of these tables as its recipe (`mode: chunked`, `chunk_by_key: <key>`, `parallel: 4`); raising `tuning.statement_timeout_s` instead keeps one SELECT (rivet-lab/rivet#878)",
    )


def test_baseline_tables_are_named_with_schema_and_estimate() -> None:
    assert (
        checks._tables(
            [
                {"schema": "s", "table": "a", "row_estimate": 1000},
                {"table": "b", "row_estimate": "many"},
                {"schema": "s", "table": "c"},
                {"schema": None, "table": "d", "row_estimate": 0},
            ]
        )
        == "`s.a` (~1,000 rows), `b`, `s.c`, `d` (~0 rows)"
    )


def test_discovery_args_keep_the_flags_that_choose_tables_and_their_values() -> None:
    assert checks.discovery_args(
        [
            "--gcs-bucket",
            "b",
            "--include",
            "a",
            "b",
            "--tls=disable",
            "--bigquery-dataset",
            "d",
            "--exclude=x",
            "y",
            "--schema",
            "s",
            "--table",
            "t",
            "--tls-ca",
            "ca.pem",
        ]
    ) == ["--include", "a", "b", "--tls=disable", "--exclude=x", "y", "--schema", "s", "--table", "t", "--tls-ca", "ca.pem"]


def test_discovery_args_drop_a_value_after_a_flag_that_is_dropped() -> None:
    assert checks.discovery_args(["--gcs-bucket", "--include", "x"]) == ["--include", "x"]


def test_discovery_args_of_nothing() -> None:
    assert checks.discovery_args([]) == []


RUN_BY_HAND = "run by hand: SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata; SHOW GRANTS"


def refuse(source: Any) -> Any:
    raise ConnectionError("refused")


def test_mysql_a_source_that_refuses_the_connection_is_a_failure_naming_host_and_port() -> None:
    assert "ConnectionError" in checks.mysql_source(MYSQL, 1, refuse)[0].detail
    assert checks.mysql_source(NS(host="h", port=3307, login="u", password=None), 1, refuse) == [
        Like("mysql cdc", "FAIL", "cannot connect to h:3307 (ConnectionError)", RUN_BY_HAND)
    ]
    assert checks.mysql_source(MYSQL, 1, refuse) == [
        Like("mysql cdc", "FAIL", "cannot connect to db.example:3306 (ConnectionError)", RUN_BY_HAND)
    ]


def test_mysql_a_worker_with_no_driver_skips_the_check_and_gives_the_queries() -> None:
    asked: list[tuple[str, ...]] = []

    def none(*modules: str) -> None:
        asked.append(modules)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", none)
        found = checks.mysql_source(MYSQL, 1)
    assert found == [
        Like("mysql cdc", "SKIP", "no MySQL driver on this worker (MySQLdb or pymysql), so it was not reached", RUN_BY_HAND)
    ]
    assert asked == [("MySQLdb", "pymysql")]


@pytest.mark.parametrize(("driver", "password"), [("MySQLdb", "passwd"), ("pymysql", "password")])
def test_mysql_each_driver_is_given_the_connection_in_its_own_words(driver: str, password: str) -> None:
    seen: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> Db:
        seen.append(kwargs)
        return Db(MYSQL_OK)

    Driver = NS(__name__=driver, connect=connect)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", lambda *modules: Driver)
        found = checks.mysql_source(NS(host="h", port="3307", login="u", password=None), 1)
    assert [c.status for c in found] == ["PASS"] * 6
    assert seen == [{"host": "h", "port": 3307, "user": "u", password: "", "connect_timeout": 10}]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", lambda *modules: Driver)
        checks.mysql_source(NS(host="h", port=None, login="u", password="pw"), 1)
    assert seen[1] == {"host": "h", "port": 3306, "user": "u", password: "pw", "connect_timeout": 10}


def test_postgres_a_source_that_refuses_the_connection_is_a_failure_naming_the_host() -> None:
    assert "ConnectionError" in checks.postgres_source(PG, refuse)[0].detail
    assert checks.postgres_source(PG, refuse) == [
        Like("postgres cdc", "FAIL", "cannot connect to pg.example (ConnectionError)", "check the source Connection")
    ]


def test_postgres_a_worker_with_no_driver_skips_the_check() -> None:
    asked: list[tuple[str, ...]] = []

    def none(*modules: str) -> None:
        asked.append(modules)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", none)
        found = checks.postgres_source(PG)
    assert found == [
        Like("postgres cdc", "SKIP", "psycopg2 is not installed, so the source was not reached", "run by hand: SHOW wal_level;")
    ]
    assert asked == [("psycopg2",)]


def test_postgres_the_driver_is_given_the_url_of_the_connection() -> None:
    urls: list[str] = []
    source = NS(conn_type="generic", host="pg.example", port=None, login="u", password="p w", schema="app", extra_dejson={})

    class Driver:
        @staticmethod
        def connect(url: str) -> Db:
            urls.append(url)
            return Db(PG_OK)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", lambda *modules: Driver)
        found = checks.postgres_source(source)
    assert [c.status for c in found] == ["PASS"] * 3
    assert urls == ["postgresql://u:p%20w@pg.example/app"]


def test_state_a_server_that_refuses_the_connection_is_a_failure_naming_the_connection() -> None:
    assert checks.state(STATE_SERVER, "d", "rivet_state", refuse) == [
        Check(
            "state database",
            "FAIL",
            "`d` on pg.example:5432 (Connection `rivet_state`): cannot connect (ConnectionError: refused)",
            "check Connection `rivet_state`",
        )
    ]


def test_state_a_worker_with_no_driver_skips_the_check() -> None:
    asked: list[tuple[str, ...]] = []

    def none(*modules: str) -> None:
        asked.append(modules)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", none)
        found = checks.state(STATE_SERVER, None, "rivet_state")
    assert found == [
        Check(
            "state database",
            "SKIP",
            "`app` on pg.example:5432 (Connection `rivet_state`); psycopg2 is not installed, so it was not reached",
            "pip install psycopg2-binary",
        )
    ]
    assert asked == [("psycopg2",)]


@pytest.mark.parametrize(("schema", "dialed"), [("app", "app"), (None, "postgres")])
def test_state_the_driver_is_given_the_url_of_the_connections_server_and_its_own_database(
    schema: str | None, dialed: str
) -> None:
    urls: list[str] = []
    server = NS(conn_type="postgres", host="pg.example", port=None, login="u", password="p", schema=schema, extra_dejson={})

    class Driver:
        @staticmethod
        def connect(url: str) -> Db:
            urls.append(url)
            return Db({EXISTS: [(1,)], CAN_CREATE: [(True,)]})

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_optional", lambda *modules: Driver)
        found = checks.state(server, "shop", "rivet_state")
    assert [c.status for c in found] == ["PASS"] and urls == [f"postgresql://u:p@pg.example/{dialed}"]


@pytest.mark.parametrize(
    ("host", "loopback"),
    [
        ("localhost", True),
        ("LOCALHOST", True),
        ("127.0.0.1", True),
        ("::1", True),
        ("[::1]", True),
        (" 127.0.0.2 ", True),
        ("/var/run/postgresql", True),
        ("10.0.0.5", False),
        ("db.example", False),
        ("[::2]", False),
        ("", False),
    ],
)
def test_a_host_stays_on_this_machine_when_it_is_a_loopback_name_address_or_socket(host: str, loopback: bool) -> None:
    assert checks._loopback(host) is loopback


def test_a_check_is_one_line_with_its_fix_unless_it_passed() -> None:
    assert Check("a", "FAIL", "found", "do this").line() == "FAIL a: found -> fix: do this"
    assert Check("a", "WARN", "found").line() == "WARN a: found"
    assert Check("a", "PASS", "found", "do this").line() == "PASS a: found"
    assert Check("a", "SKIP", "found", "by hand").line() == "SKIP a: found -> fix: by hand"


def test_the_failed_checks_and_the_count_of_each_outcome() -> None:
    found = [
        Check("a", "PASS", ""),
        Check("b", "FAIL", ""),
        Check("c", "WARN", ""),
        Check("d", "FAIL", ""),
        Check("e", "SKIP", ""),
    ]
    assert [c.name for c in checks.failed(found)] == ["b", "d"]
    assert checks.summary(found) == {"PASS": 1, "WARN": 1, "FAIL": 2, "SKIP": 1}
    assert list(checks.summary(found)) == ["PASS", "WARN", "FAIL", "SKIP"]
    assert checks.summary([]) == {"PASS": 0, "WARN": 0, "FAIL": 0, "SKIP": 0}


def test_optional_gives_the_first_module_that_imports() -> None:
    import os.path

    assert checks._optional("no_such_module_anywhere", "os.path") is os.path
    assert checks._optional("no_such_module_anywhere", "also_not_there") is None
    assert checks._optional() is None


def test_a_folder_that_exists_and_a_missing_one_beside_it_are_writable(tmp_path: Path) -> None:
    assert checks.folder("state folder", tmp_path) == Check("state folder", "PASS", f"{tmp_path} is writable")
    deep = tmp_path / "a" / "b"
    assert checks.folder("state folder", deep) == Check(
        "state folder", "PASS", f"{tmp_path} is writable; {deep} is created there"
    )
    assert not (tmp_path / "a").exists()


def test_a_folder_that_must_exist_is_never_made(tmp_path: Path) -> None:
    gone = tmp_path / "gone"
    assert checks.folder("config folder", gone, must_exist=True) == Check(
        "config folder",
        "FAIL",
        f"{gone} does not exist on this worker",
        "mount the volume at this path in every Airflow service",
    )
    assert not gone.exists()
    assert checks.folder("config folder", tmp_path, must_exist=True).status == "PASS"


def test_a_folder_this_worker_cannot_write_is_a_failure_naming_who_owns_it(tmp_path: Path) -> None:
    probed: list[Path] = []

    def denied(folder: Path) -> None:
        probed.append(folder)
        raise PermissionError(13, "Permission denied")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "write_probe", denied)
        found = checks.folder("state folder", tmp_path / "new")
    assert probed == [tmp_path]
    assert found == Check("state folder", "FAIL", *checks.not_writable(tmp_path, PermissionError(13, "Permission denied")))


def test_what_a_folder_that_is_not_writable_found_and_the_remedy(tmp_path: Path) -> None:
    tmp_path.chmod(0o750)
    found, fix = checks.not_writable(tmp_path / "x" / "y", PermissionError(13, "Permission denied"))
    uid, gid, st = os.getuid(), os.getgid(), tmp_path.stat()
    assert found == (
        f"{tmp_path / 'x' / 'y'} is not writable by this worker (uid {uid}, gid {gid}: Permission denied); {tmp_path} is owned "
        f"by uid {st.st_uid}, gid {st.st_gid}, mode 750"
    )
    assert fix == (
        f"on the host, `sudo chown -R {uid}:0 <folder> && sudo chmod -R g+w <folder>` (the official Airflow image runs as "
        "AIRFLOW_UID, 50000 by default, in group 0), not a world-writable folder"
    )
    assert checks.not_writable(tmp_path, OSError("the volume is gone"))[0].startswith(
        f"{tmp_path} is not writable by this worker (uid {uid}, gid {gid}: the volume is gone); "
    )


def test_the_probe_leaves_nothing_in_the_folder(tmp_path: Path) -> None:
    folder = tmp_path / "probed"
    folder.mkdir()
    checks.write_probe(folder)
    assert list(folder.iterdir()) == []
    seen: list[str] = []
    real = checks.tempfile.mkstemp

    def spy(**kwargs: Any) -> Any:
        seen.append(kwargs["prefix"])
        return real(**kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks.tempfile, "mkstemp", spy)
        checks.write_probe(folder)
    assert seen == [".rivet-airflow-probe-"]


class Lib:
    """A Google client library: `Client` records how it was made."""

    made: list[tuple[str, dict[str, Any]]]

    def __init__(self, name: str) -> None:
        self.name, self.made = name, []

    def Client(self, **kwargs: Any) -> tuple[str, dict[str, Any]]:
        self.made.append((self.name, kwargs))
        return (self.name, kwargs)


class Auth:
    @staticmethod
    def load_credentials_from_file(path: str, scopes: list[str]) -> tuple[str, str]:
        return f"credentials of {path} for {scopes}", "own-project"


def optional_of(*libs: Any) -> Any:
    found = {lib.name: lib for lib in libs}
    return lambda *modules: found.get(modules[0])


def test_a_google_client_is_made_on_the_default_credentials_or_a_key_file() -> None:
    lib = Lib("bigquery")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            checks,
            "_optional",
            optional_of(lib, NS(name="google.auth", load_credentials_from_file=Auth.load_credentials_from_file)),
        )
        assert checks._google_client("bigquery", None) == ("bigquery", {})
        assert checks._google_client("bigquery", None, "p") == ("bigquery", {"project": "p"})
        scope = "https://www.googleapis.com/auth/cloud-platform"
        assert checks._google_client("bigquery", "k.json") == (
            "bigquery",
            {"credentials": f"credentials of k.json for ['{scope}']", "project": "own-project"},
        )
        assert checks._google_client("bigquery", "k.json", "p")[1]["project"] == "p"
        assert checks._google_client("storage", None) is None


def test_a_client_that_cannot_be_made_is_a_failure_naming_the_credentials() -> None:
    fix = (
        "GOOGLE_APPLICATION_CREDENTIALS names a file every worker can read: a service account key or the file of "
        "`gcloud auth application-default login`"
    )
    boom = ValueError("bad")
    assert checks._credentials_failed("n", None, boom) == Check(
        "n", "FAIL", "cannot use the default credentials (ValueError: bad)", fix
    )
    assert checks._credentials_failed("n", "k.json", boom) == Check(
        "n", "FAIL", "cannot use the key file k.json (ValueError: bad)", fix
    )


def test_gcs_and_bigquery_make_their_client_from_the_key_file_and_name_what_failed() -> None:
    made: list[tuple[str, str | None, str | None]] = []

    def make(module: str, key_file: str | None, project: str | None = None) -> Any:
        made.append((module, key_file, project))
        raise ValueError("bad key")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_google_client", make)
        assert checks.gcs("b", "p/", key_file="k.json") == (
            [checks._credentials_failed("gcs gs://b/p/", "k.json", ValueError("bad key"))],
            None,
        )
        assert checks.bigquery("p", "d", None, key_file="k.json") == [
            checks._credentials_failed("bigquery p.d", "k.json", ValueError("bad key"))
        ]
    assert made == [("google.cloud.storage", "k.json", None), ("google.cloud.bigquery", "k.json", "p")]


def test_gcs_and_bigquery_without_their_library_skip_and_give_the_command() -> None:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(checks, "_google_client", lambda *args: None)
        assert checks.gcs("b", "p/") == (
            [Like("gcs gs://b/p/", "SKIP", "google-cloud-storage is not installed", "run by hand: gcloud storage ls gs://b/")],
            None,
        )
        assert checks.bigquery("p", "d", None) == [
            Like("bigquery p.d", "SKIP", "google-cloud-bigquery is not installed", "run by hand: bq show p:d")
        ]


def test_gcs_the_object_it_writes_is_named_under_the_prefix_and_deleted() -> None:
    bucket = Bucket()
    storage = Storage(bucket)
    checks.gcs("b", "shop/cdc/", storage)
    [name] = bucket.names
    assert re.fullmatch(r"shop/cdc/\.rivet-airflow-preflight-[0-9a-f]{32}", name) and bucket.deleted
    assert storage.asked == "b" and storage.listed == [("b", "shop/cdc/", 1)] and bucket.uploaded == b""


def test_bigquery_the_table_it_makes_is_named_in_the_dataset_and_dropped_with_it() -> None:
    warehouse = Warehouse()
    checks.bigquery("p", "d", "EU", warehouse)
    [sql] = warehouse.queries
    assert warehouse.asked == ["p.d"]
    assert re.fullmatch(
        r"CREATE TABLE `p\.d\._rivet_airflow_preflight_[0-9a-f]{12}` \(id INT64\); DROP TABLE `p\.d\._rivet_airflow_preflight_[0-9a-f]{12}`;",
        sql,
    )
    assert sql.split("`")[1] == sql.split("`")[3]


def test_state_tls_of_a_connection_with_no_extras_names_no_mode() -> None:
    assert checks.state_tls(NS(host="localhost"), "c").status == "PASS"
    assert checks.state_tls(NS(host="localhost", extra_dejson=None), "c").status == "PASS"
    assert checks.state_tls(NS(host="db.example", extra_dejson=None), "c").detail.endswith(
        "and names no sslmode; rivet refuses it (RIVET_STATE_URL_TLS_REQUIRED)"
    )


@pytest.mark.parametrize("relog", [1, "1", "ON", "on"])
def test_mysql_a_replica_that_logs_its_updates_passes_whichever_way_the_server_says_it(relog: Any) -> None:
    found = mysql({"SHOW REPLICA STATUS": [("x",)], "SELECT @@global.log_replica_updates": [(relog,)]})
    assert [c.status for c in found if c.name == "mysql log_replica_updates"] == ["PASS"]


def test_mysql_a_grant_is_found_in_whichever_row_the_server_lists_it() -> None:
    rows = [("GRANT REPLICATION",), ("SLAVE, REPLICATION CLIENT, SELECT ON *.*",)]
    assert [c for c in mysql({"SHOW GRANTS": rows}) if c.name == "mysql grants"][0].detail == "missing REPLICATION SLAVE"
    split = [("GRANT REPLICATION SLAVE ON *.* TO u",), ("GRANT REPLICATION CLIENT ON *.* TO u",), ("GRANT SELECT ON *.* TO u",)]
    assert [c for c in mysql({"SHOW GRANTS": split}) if c.name == "mysql grants"][0].status == "PASS"


def test_postgres_one_free_slot_is_enough() -> None:
    slots = "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)"
    assert [c.status for c in postgres({slots: [(1,)]})] == ["PASS", "PASS", "PASS"]


def test_discovery_args_leave_out_what_comes_before_the_first_flag() -> None:
    assert checks.discovery_args(["orphan", "--include", "x"]) == ["--include", "x"]
