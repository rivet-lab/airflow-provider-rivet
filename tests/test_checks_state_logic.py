"""Logic of `checks.state`, `state_tls` and `_loopback`: statuses, names, the URL dialed, the hosts that stay local."""

from __future__ import annotations

import ipaddress
import types
from typing import Any

import pytest

from airflow_provider_rivet.checks import FAIL, PASS, SKIP, base, state, state_tls
from airflow_provider_rivet.checks.state import _loopback

EXISTS = "SELECT 1 FROM pg_database WHERE datname = %s"
CREATEDB = "SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user"
NAME = "state database"
TLS = "state database tls"


class Cur:
    def __init__(self, answers: dict[str, Any], log: list[Any]) -> None:
        self.answers, self.log, self.last = answers, log, None

    def __enter__(self) -> Cur:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, args: Any = None) -> None:
        self.log.append((sql, args))
        self.last = self.answers.get(sql)

    def fetchone(self) -> Any:
        return self.last


def db_of(answers: dict[str, Any], log: list[Any] | None = None) -> Any:
    log = [] if log is None else log
    return types.SimpleNamespace(cursor=lambda: Cur(answers, log), close=lambda: None)


def server(schema: str | None = "admin") -> Any:
    return types.SimpleNamespace(
        conn_id="pg", conn_type="postgres", host="pg", port=None, schema=schema, login="rivet", password="pw", extra_dejson={}
    )


def run(answers: dict[str, Any], database: str | None = "app", **kw: Any) -> Any:
    (found,) = state(server(), database, "pg", connect=lambda _: db_of(answers), **kw)
    return found


def tls(host: str | None, extra: dict[str, Any] | None = None) -> Any:
    return state_tls(types.SimpleNamespace(host=host, extra_dejson=extra or {}), "pg")


@pytest.mark.parametrize(
    "answers",
    [
        {EXISTS: (1,), CREATEDB: (False,)},
        {EXISTS: None, CREATEDB: (True,)},
        {EXISTS: None, CREATEDB: (False,)},
    ],
)
def test_every_outcome_is_named_the_state_database(answers: dict[str, Any]) -> None:
    assert run(answers).name == NAME


def test_a_config_with_no_init_and_a_creating_role_is_named_the_state_database() -> None:
    found = run({EXISTS: None, CREATEDB: (True,)}, init_creates=False)
    assert (found.name, found.status) == (NAME, FAIL)


def test_an_unnamed_database_the_role_may_create_is_named_the_state_database() -> None:
    found = run({EXISTS: None, CREATEDB: (True,)}, database=None)
    assert (found.name, found.status) == (NAME, FAIL)


def test_an_unreachable_server_is_named_the_state_database() -> None:
    def refuse(_: Any) -> Any:
        raise OSError("down")

    (found,) = state(server(), "app", "pg", connect=refuse)
    assert (found.name, found.status) == (NAME, FAIL)


def test_the_existence_query_is_asked_with_the_target_as_its_only_parameter() -> None:
    log: list[Any] = []
    state(server(), "app", "pg", connect=lambda _: db_of({EXISTS: (1,)}, log))
    assert (EXISTS, ("app",)) in log


def test_a_missing_psycopg2_skips_the_check(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[tuple[str, ...]] = []

    def optional(*modules: str) -> Any:
        asked.append(modules)
        return None

    monkeypatch.setattr(base, "optional_modules", optional)
    (found,) = state(server(), "app", "pg")
    assert found.status == SKIP and found.name == NAME
    assert asked == [("psycopg2",)]


@pytest.mark.parametrize(("schema", "dialed"), [("admin", "/admin"), (None, "/postgres")])
def test_the_default_connect_dials_the_connections_schema_or_postgres(
    monkeypatch: pytest.MonkeyPatch, schema: str | None, dialed: str
) -> None:
    urls: list[Any] = []
    psycopg2 = types.SimpleNamespace(connect=lambda url: urls.append(url) or db_of({EXISTS: (1,)}))
    monkeypatch.setattr(base, "optional_modules", lambda *m: psycopg2)
    (found,) = state(server(schema), "app", "pg")
    assert found.status == PASS
    (url,) = urls
    assert url.startswith("postgresql://rivet:pw@pg") and url.endswith(dialed)


@pytest.mark.parametrize("host", ["/var/run/postgresql", "localhost,/tmp"])
def test_a_socket_path_stays_on_this_machine(host: str) -> None:
    assert tls(host).status == PASS


@pytest.mark.parametrize("host", ["10.0.0.1", "192.168.1.5", "::ffff:127.0.0.1", "pg-state"])
def test_a_non_loopback_or_mapped_address_is_remote(host: str) -> None:
    assert _loopback(host) is False


@pytest.mark.parametrize("host", ["127.0.0.1", "::1", "[::1]", " LocalHost "])
def test_loopback_forms_are_local(host: str) -> None:
    assert _loopback(host) is True


def test_a_server_without_extras_is_judged_by_its_host() -> None:
    found = state_tls(types.SimpleNamespace(host="localhost"), "pg")
    assert found.status == PASS


def test_an_unset_host_is_remote_and_names_no_invented_host() -> None:
    found = tls(None)
    assert found.status == FAIL and "XX" not in found.detail


def test_every_host_of_a_comma_list_is_judged_alone() -> None:
    assert tls("localhost,127.0.0.1").status == PASS
    assert tls("localhost,10.0.0.1").status == FAIL


def test_a_local_host_passes_and_the_detail_names_it() -> None:
    found = tls("127.0.0.1")
    assert found.status == PASS and found.name == TLS and "127.0.0.1" in found.detail


def test_an_unnegotiable_sslmode_on_a_remote_host_is_refused_naming_the_mode() -> None:
    found = tls("pg-state", {"sslmode": "prefer"})
    assert found.status == FAIL and "prefer" in found.detail


def test_a_remote_host_with_no_sslmode_is_refused() -> None:
    found = tls("pg-state")
    assert found.status == FAIL and "sslmode=" not in found.detail


def test_a_loopback_that_is_an_ipv4_mapped_address_is_not_local(monkeypatch: pytest.MonkeyPatch) -> None:
    mapped = types.SimpleNamespace(is_loopback=True, ipv4_mapped=object())
    monkeypatch.setattr(ipaddress, "ip_address", lambda host: mapped)
    assert _loopback("::ffff:127.0.0.1") is False
