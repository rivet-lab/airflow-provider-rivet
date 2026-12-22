"""The where-lines of a task log and the small helpers around them."""

from __future__ import annotations

import os
import stat
import types
from pathlib import Path
from typing import Any

import pytest

from airflow_provider_rivet.operators import RivetInitOperator, _mapping_of, _place_text, _value_of, make_shared_folder
from airflow_provider_rivet.preflight import STATE_URL_ENV
from airflow_provider_rivet.tasklog import TaskLog, _duration
from tests.test_source_dags import connection, init_operator, lookup


class Said:
    """A logger that keeps every call as (level, format, args)."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, tuple[Any, ...]]] = []

    def __getattr__(self, level: str) -> Any:
        return lambda fmt="", *args: self.calls.append((level, fmt, args))


@pytest.fixture
def said(monkeypatch: pytest.MonkeyPatch) -> Said:
    log = Said()
    monkeypatch.setattr(RivetInitOperator, "log", log)
    return log


def state_operator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RivetInitOperator:
    lookup(monkeypatch, {"st": connection("st", "postgres", schema="meta"), "shop": connection("shop", "mysql")})
    return init_operator(tmp_path)


def test_the_state_database_line_names_the_database_the_server_and_the_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: Said
) -> None:
    op = state_operator(tmp_path, monkeypatch)
    op._say_where({STATE_URL_ENV: {"conn_id": "st", "database": "rivet_state"}}, {})
    assert said.calls == [("info", "state    database `%s` on %s (Connection `%s`)", ("rivet_state", "st.host:5432", "st"))]


def test_the_state_database_line_falls_back_to_the_schema_of_the_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: Said
) -> None:
    op = state_operator(tmp_path, monkeypatch)
    op._say_where({STATE_URL_ENV: {"conn_id": "st"}}, {})
    assert said.calls[0][2] == ("meta", "st.host:5432", "st")


def test_no_state_connection_is_no_state_line_and_the_places_are_listed_when_the_config_writes_any(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: Said
) -> None:
    op = state_operator(tmp_path, monkeypatch)
    op._say_where({"RIVET_OTHER": {"conn_id": "st"}}, {})
    assert said.calls == []
    op._say_where({}, {"exports": [{"name": "a", "destination": {"type": "gcs", "bucket": "b", "prefix": "p/"}}]})
    assert [(c[1], c[2]) for c in said.calls] == [("writes   %s", ("gs://b/p/",))]


class Cursor:
    def __init__(self, found: bool, sql: list[Any]) -> None:
        self.found, self.sql = found, sql

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, args: Any = None) -> None:
        self.sql.append((sql, args))

    def fetchone(self) -> Any:
        return (1,) if self.found else None


def driver(found: bool, urls: list[str], sql: list[Any]) -> Any:
    class Conn:
        autocommit = False

        def cursor(self) -> Cursor:
            return Cursor(found, sql)

        def close(self) -> None:
            sql.append("closed")

    return types.SimpleNamespace(connect=lambda url: (urls.append(url), Conn())[1])


@pytest.mark.parametrize(("found", "word"), [(True, "exists"), (False, "created")])
def test_a_state_database_that_exists_is_said_so_and_a_missing_one_is_created_and_said_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, said: Said, found: bool, word: str
) -> None:
    op = state_operator(tmp_path, monkeypatch)
    urls: list[str] = []
    sql: list[Any] = []
    ref = {"conn_id": "st"}
    op._create_database_on(driver(found, urls, sql), op._server(ref), "rivet_state", ref)
    assert said.calls == [("info", f"state database `%s` {word} on %s (Connection `%s`)", ("rivet_state", "st.host:5432", "st"))]
    assert "/meta" in urls[0] and sql[0] == ("SELECT 1 FROM pg_database WHERE datname = %s", ("rivet_state",))
    assert sql[-1] == "closed" and (len(sql) == 2) is found
    assert found or sql[1] == ('CREATE DATABASE "rivet_state"', None)


def test_the_places_of_a_config_are_read_with_the_variables_the_task_was_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    op = state_operator(tmp_path, monkeypatch)
    seen: list[Any] = []
    monkeypatch.setattr(op, "_config_doc", lambda variables: (seen.append(variables), {"exports": []})[1])
    assert op._written_places_doc({"V": "1"}) == {"exports": []} and seen == [{"V": "1"}]


@pytest.mark.parametrize(
    ("seconds", "text"),
    [
        (0, "0 s"),
        (59.9, "59 s"),
        (60, "1m 0s"),
        (61, "1m 1s"),
        (3599, "59m 59s"),
        (3600, "1h 0m"),
        (7325, "2h 2m"),
        (86399, "23h 59m"),
    ],
)
def test_a_running_time_reads_as_seconds_minutes_or_hours_at_the_boundaries(seconds: float, text: str) -> None:
    assert _duration(seconds) == text


def test_the_first_heartbeat_names_the_step_and_how_to_follow_it_and_later_ones_do_not() -> None:
    log = TaskLog.__new__(TaskLog)
    log.steps = [{"step": "init"}]
    first = log._beat({"step": "init", "elapsed": 125, "stderr_bytes": 2048, "idle": 7, "stderr_path": "/x/err.log"})
    assert first.startswith("rivet init running for 2m 5s; stderr ") and "last written 7 s ago" in first
    assert first.endswith("; follow it: tail -f /x/err.log")
    assert "follow it" not in log._beat({"step": "init", "elapsed": 1, "stderr_path": "/x/err.log"})


def test_a_heartbeat_without_figures_reads_as_zero_not_as_one() -> None:
    log = TaskLog.__new__(TaskLog)
    log.steps = []
    assert log._beat({"step": "load"}) == "rivet load running for 0 s; stderr 0 B, last written 0 s ago"
    assert log._beat({"step": "load", "stderr_path": "/e"}).endswith("tail -f /e")
    assert log.steps == []


def test_value_of_reads_a_flag_given_apart_or_with_an_equals_sign_and_the_last_one_wins() -> None:
    assert _value_of(["--a", "1", "--b=2"], "--b") == "2"
    assert _value_of(["--a", "1", "--b=x=y"], "--b") == "x=y"
    assert _value_of(["--a", "1", "--a", "3"], "--a") == "3"
    assert _value_of(["--a"], "--a") is None and _value_of([], "--a") is None
    assert _value_of(["--a=1", "--a"], "--a") == "1"


def test_a_mapping_is_itself_and_anything_else_is_empty() -> None:
    data = {"a": 1}
    assert _mapping_of(data) is data and _mapping_of(None) == {} and _mapping_of(["x"]) == {} and _mapping_of("x") == {}


def test_a_place_reads_as_its_bucket_prefix_and_its_dataset_only_when_it_has_one() -> None:
    base = {"bucket": "b", "prefix": "p/", "project": "pr", "dataset": ""}
    assert _place_text(base) == "gs://b/p/"
    assert _place_text({**base, "dataset": "ds"}) == "gs://b/p/ and bigquery pr.ds"


def test_a_shared_folder_and_its_missing_parents_gain_group_write_and_an_existing_one_is_left_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    previous = os.umask(0o022)
    existing = tmp_path / "keep"
    existing.mkdir(mode=0o755)
    make_shared_folder(existing)
    assert stat.S_IMODE(existing.stat().st_mode) == 0o755
    deep = existing / "a" / "b"
    make_shared_folder(deep)
    for path in (existing / "a", deep):
        assert stat.S_IMODE(path.stat().st_mode) == 0o775
    make_shared_folder(deep)
    os.umask(previous)
    assert stat.S_IMODE(deep.stat().st_mode) == 0o775
