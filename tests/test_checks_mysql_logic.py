"""Logic of the MySQL source check: driver choice, connect arguments, statuses and what each status carries."""

from __future__ import annotations

import types
from typing import Any

import pytest

from airflow_provider_rivet import checks
from airflow_provider_rivet.checks import FAIL, PASS, SKIP, WARN
from airflow_provider_rivet.checks.mysql import _mysql_grants

OK = {
    "SELECT @@global.log_bin": (1,),
    "SELECT @@global.binlog_format": ("ROW",),
    "SELECT @@global.binlog_row_image": ("FULL",),
    "SELECT @@global.binlog_row_metadata": ("FULL",),
    "SHOW GRANTS": [("GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `u`@`%`",)],
    "SELECT @@global.server_id": (1,),
}
SOURCE = types.SimpleNamespace(host="my", port=3307, login="reader", password="pw")


class Cursor:
    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers, self.last = answers, None

    def execute(self, sql: str) -> None:
        self.last = self.answers.get(sql)

    def fetchone(self) -> Any:
        return self.last[0] if isinstance(self.last, list) else self.last

    def fetchall(self) -> Any:
        return self.last if isinstance(self.last, list) else ([self.last] if self.last else [])


def run(answers: dict[str, Any], server_id: int | None = 4271) -> dict[str, Any]:
    db = types.SimpleNamespace(cursor=lambda: Cursor({**OK, **answers}), close=lambda: None)
    return {c.name: c for c in checks.mysql_source(SOURCE, server_id, connect=lambda _: db)}


def dial(monkeypatch: pytest.MonkeyPatch, driver: str, source: Any, tls: str | None = None) -> dict[str, Any]:
    seen: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> Any:
        seen.append(kwargs)
        raise OSError("no server")

    monkeypatch.setattr(checks.base, "optional_modules", lambda *_: types.SimpleNamespace(__name__=driver, connect=connect))
    checks.mysql_source(source, None, tls=tls)
    return seen[0]


def test_the_driver_is_looked_up_as_mysqldb_then_pymysql(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[tuple[str, ...]] = []
    monkeypatch.setattr(checks.base, "optional_modules", lambda *names: asked.append(names))
    checks.mysql_source(SOURCE, None)
    assert asked == [("MySQLdb", "pymysql")]


def test_without_a_driver_the_check_is_a_skip_that_says_why_and_what_to_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(checks.base, "optional_modules", lambda *_: None)
    (found,) = checks.mysql_source(SOURCE, None)
    assert (found.name, found.status) == ("mysql cdc", SKIP)
    assert isinstance(found.detail, str) and found.detail
    assert isinstance(found.fix, str) and "SHOW GRANTS" in found.fix


def test_mysqldb_is_dialled_with_passwd_and_every_connection_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    assert dial(monkeypatch, "MySQLdb", SOURCE) == {
        "host": "my",
        "port": 3307,
        "user": "reader",
        "passwd": "pw",
        "connect_timeout": 10,
    }


def test_pymysql_is_dialled_with_password_and_every_connection_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    assert dial(monkeypatch, "pymysql", SOURCE) == {
        "host": "my",
        "port": 3307,
        "user": "reader",
        "password": "pw",
        "connect_timeout": 10,
    }


def test_a_connection_without_port_or_password_is_dialled_on_3306_with_an_empty_password(monkeypatch: pytest.MonkeyPatch) -> None:
    bare = types.SimpleNamespace(host="my", port=None, login="reader", password=None)
    assert dial(monkeypatch, "pymysql", bare)["port"] == 3306
    assert dial(monkeypatch, "pymysql", bare)["password"] == ""
    assert dial(monkeypatch, "MySQLdb", bare)["passwd"] == ""


def test_a_setting_the_server_does_not_answer_is_a_warning_and_the_others_are_still_checked() -> None:
    found = run({"SELECT @@global.log_bin": None})
    assert found["mysql log_bin"].status == WARN
    assert "SELECT @@global.log_bin" in found["mysql log_bin"].fix
    assert found["mysql log_bin"].detail != ""
    assert [found[f"mysql {v}"].status for v in ("binlog_format", "binlog_row_image", "binlog_row_metadata")] == [PASS] * 3


def test_a_passing_setting_has_no_fix_and_a_failing_one_has_a_fix() -> None:
    found = run({"SELECT @@global.binlog_format": "MIXED"})
    assert found["mysql binlog_format"].status == FAIL and found["mysql binlog_format"].fix
    assert found["mysql binlog_row_image"].status == PASS and found["mysql binlog_row_image"].fix == ""


def test_a_replica_reported_only_by_the_older_statement_is_still_a_replica() -> None:
    found = run({"SHOW SLAVE STATUS": [("primary",)], "SELECT @@global.log_replica_updates": (1,)})
    assert found["mysql log_replica_updates"].status == PASS


def test_a_server_that_is_no_replica_has_no_log_replica_updates_check() -> None:
    assert "mysql log_replica_updates" not in run({})


def test_a_replica_falls_back_to_the_older_log_slave_updates_variable() -> None:
    found = run({"SHOW REPLICA STATUS": [("primary",)], "SELECT @@global.log_slave_updates": (1,)})
    assert found["mysql log_replica_updates"].status == PASS
    off = run({"SHOW REPLICA STATUS": [("primary",)], "SELECT @@global.log_slave_updates": (0,)})
    assert off["mysql log_replica_updates"].status == FAIL


@pytest.mark.parametrize("value", ["ON", "on", "1", 1])
def test_log_replica_updates_on_in_any_case_passes_with_no_fix(value: Any) -> None:
    found = run({"SHOW REPLICA STATUS": [("primary",)], "SELECT @@global.log_replica_updates": (value,)})
    assert found["mysql log_replica_updates"].status == PASS
    assert found["mysql log_replica_updates"].fix == ""


@pytest.mark.parametrize("value", ["OFF", 0, None])
def test_log_replica_updates_off_or_unknown_fails_with_a_fix(value: Any) -> None:
    found = run({"SHOW REPLICA STATUS": [("primary",)], "SELECT @@global.log_replica_updates": (value,)})
    assert found["mysql log_replica_updates"].status == FAIL
    assert found["mysql log_replica_updates"].fix != ""


def test_full_grants_pass_with_no_fix_and_no_missing_list() -> None:
    found = run({})["mysql grants"]
    assert found.status == PASS and found.fix == ""
    assert "missing" not in found.detail and found.detail


def test_a_missing_grant_fails_naming_it_and_the_user_to_grant_it_to() -> None:
    found = run({"SHOW GRANTS": [("GRANT SELECT, REPLICATION SLAVE ON *.* TO `u`@`%`",)]})["mysql grants"]
    assert found.status == FAIL
    assert "REPLICATION CLIENT" in found.detail and "REPLICATION CLIENT" in found.fix
    assert "reader" in found.fix and "SELECT" not in found.detail


def test_a_server_id_nobody_uses_passes_with_no_fix_and_says_the_id() -> None:
    found = run({"SHOW REPLICAS": [(9999, "", 3306, 1)]})["mysql server_id"]
    assert found.status == PASS and found.fix == ""
    assert "4271" in found.detail and "free" in found.detail


def test_a_server_id_a_replica_listed_by_the_older_statement_uses_is_a_warning() -> None:
    found = run({"SHOW SLAVE HOSTS": [(4271, "", 3306, 1)]})["mysql server_id"]
    assert found.status == WARN


def test_a_server_id_clash_warns_with_a_fix_and_does_not_call_the_id_free() -> None:
    found = run({"SELECT @@global.server_id": (4271,)})["mysql server_id"]
    assert found.status == WARN and found.fix
    assert "4271" in found.detail and "free" not in found.detail


def test_an_empty_replica_row_does_not_break_the_server_id_check() -> None:
    assert run({"SHOW REPLICAS": [(), (9999,)]})["mysql server_id"].status == PASS
    assert run({"SHOW REPLICAS": [(), (4271,)]})["mysql server_id"].status == WARN


@pytest.mark.parametrize(
    ("lines", "held"),
    [
        (["GRANT SELECT ON *.* TO u"], {"SELECT"}),
        (["GRANT SELECT ON db.* TO u"], {"SELECT"}),
        (["GRANT REPLICATION SLAVE ON db.* TO u"], set()),
        (["GRANT REPLICATION SLAVE ON *.* TO u"], {"REPLICATION SLAVE"}),
        (["grant replication client on *.* to u"], {"REPLICATION CLIENT"}),
        (["GRANT ALL PRIVILEGES ON *.* TO u"], {"REPLICATION SLAVE", "REPLICATION CLIENT", "SELECT"}),
        (["GRANT ALL PRIVILEGES ON db.* TO u"], {"SELECT"}),
        (["GRANT BINLOG MONITOR, REPLICATION REPLICA ON *.* TO u"], {"REPLICATION CLIENT", "REPLICATION SLAVE"}),
        (["GRANT INSERT ON *.* TO u", "GRANT SELECT ON a.* TO u"], {"INSERT", "SELECT"}),
        (["GRANT USAGE ON *.* TO u"], {"USAGE"}),
        ([], set()),
    ],
)
def test_mysql_grants_reads_which_privileges_the_stream_holds(lines: list[str], held: set[str]) -> None:
    assert _mysql_grants(lines) == held


def test_process_is_asked_only_for_rivet_0_35_and_later_and_a_gap_is_a_warning() -> None:
    db = types.SimpleNamespace(cursor=lambda: Cursor(dict(OK)), close=lambda: None)
    assert "mysql PROCESS" not in {c.name for c in checks.mysql_source(SOURCE, 4271, connect=lambda _: db)}
    missing = {c.name: c for c in checks.mysql_source(SOURCE, 4271, connect=lambda _: db, process=True)}["mysql PROCESS"]
    assert (
        missing.status == WARN
        and "not held" in missing.detail
        and "GRANT PROCESS" in missing.fix
        and "'reader'@'%'" in missing.fix
    )
    held = {**OK, "SHOW GRANTS": [("GRANT SELECT, PROCESS, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `u`@`%`",)]}
    db = types.SimpleNamespace(cursor=lambda: Cursor(held), close=lambda: None)
    found = {c.name: c for c in checks.mysql_source(SOURCE, 4271, connect=lambda _: db, process=True)}
    assert (found["mysql PROCESS"].status, found["mysql PROCESS"].fix) == (PASS, "") and found["mysql grants"].status == PASS
    assert "not held" not in found["mysql PROCESS"].detail and found["mysql PROCESS"].detail.startswith("held")
