"""The pure functions behind `init` and the preflight (operators/init_logic.py, preflight_logic.py, config_files.py)."""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import says

from airflow_provider_rivet import exports
from airflow_provider_rivet.checks import FAIL, PASS, SKIP, WARN, Check
from airflow_provider_rivet.operators import config_files, init_logic, preflight_logic


def test_a_mapping_is_itself_and_anything_else_is_empty() -> None:
    value = {"a": 1}
    assert preflight_logic.mapping_of(value) is value
    assert preflight_logic.mapping_of(None) == {}
    assert preflight_logic.mapping_of(["a"]) == {}


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["--tls", "off"], "off"),
        (["--tls=off"], "off"),
        (["--tls", "a", "--tls=b"], "b"),
        (["--tls=a", "--tls", "b"], "b"),
        (["--tls"], None),
        (["--tls=a=b"], "a=b"),
        (["--tlsx=1", "--other", "x"], None),
        ([], None),
    ],
)
def test_the_value_of_a_flag_is_the_last_one_given(args: list[str], expected: str | None) -> None:
    assert preflight_logic.value_of(args, "--tls") == expected


def test_the_source_name_is_the_task_s_own_or_the_configs_url_env() -> None:
    assert preflight_logic.source_name("SRC", {"source": {"url_env": "OTHER"}}) == "SRC"
    assert preflight_logic.source_name(None, {"source": {"url_env": "OTHER"}}) == "OTHER"
    assert preflight_logic.source_name("", {"source": {"url_env": "OTHER"}}) == "OTHER"
    assert preflight_logic.source_name(None, {}) == ""
    assert preflight_logic.source_name(None, {"source": "x"}) == ""


def test_a_source_the_task_passes_no_connection_for_is_skipped_by_name() -> None:
    assert preflight_logic.no_source_entry("SRC") == [
        Check("source", SKIP, "env_from_connections names no `SRC` entry, so the source was not reached")
    ]
    assert says(preflight_logic.no_source_entry("")[0].detail, "env_from_connections", "`source`")


def test_a_connection_of_another_type_is_named_and_skipped() -> None:
    conn = SimpleNamespace(conn_type="oracle")
    assert preflight_logic.source_checks(conn, "rivet_src", {}, []) == [
        Check("source", SKIP, "Connection `rivet_src` is of type `oracle`; only MySQL and PostgreSQL are checked")
    ]
    assert preflight_logic.source_checks(SimpleNamespace(), "c", {}, [])[0].detail.startswith("Connection `c` is of type ``;")


def test_a_mysql_source_is_checked_with_the_tls_mode_the_config_or_the_init_args_name(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[Any, ...]] = []

    def mysql_source(conn: Any, server_id: Any, tls: Any, process: Any) -> list[Check]:
        seen.append((conn, server_id, tls))
        return [Check("mysql", PASS, "ok")]

    monkeypatch.setattr("airflow_provider_rivet.checks.engines.mysql_source", mysql_source)
    conn = SimpleNamespace(conn_type="mysql")
    assert preflight_logic.source_checks(conn, "c", {"source": {"tls": {"mode": "skip"}}}, ["--tls", "off"]) == [
        Check("mysql", PASS, "ok")
    ]
    assert seen[-1][2] == "skip"
    preflight_logic.source_checks(conn, "c", {"source": {"tls": {}}}, ["--tls", "off"])
    assert seen[-1][2] == "off"
    preflight_logic.source_checks(conn, "c", {"source": {"tls": {"mode": ""}}}, [])
    assert seen[-1][2] == "verify-full"
    preflight_logic.source_checks(conn, "c", {}, ["--tls=off"])
    assert seen[-1][2] == "off"
    preflight_logic.source_checks(conn, "c", {"source": {"tls": {"mode": "skip"}}, "server_id": 7}, [])
    assert seen[-1][0] is conn


@pytest.mark.parametrize("kind", ["postgres", "postgresql"])
def test_a_postgres_source_is_checked_with_the_configs_slot(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(
        "airflow_provider_rivet.checks.engines.postgres_source",
        lambda conn, slot, publication, tables: seen.append((conn, slot)) or [],
    )
    conn = SimpleNamespace(conn_type=kind)
    assert preflight_logic.source_checks(conn, "c", {"slot": "s1"}, []) == []
    assert seen == [(conn, exports.slot_of({"slot": "s1"}))]


def test_without_a_gcs_bucket_the_staging_check_is_skipped() -> None:
    for args in (["--bigquery-dataset", "d"], []):
        found = preflight_logic.staging_checks(preflight_logic.init_place(args), {})
        assert [(c.name, c.status) for c in found] == [("bucket", SKIP)]


def test_the_staging_check_uses_the_key_file_and_reaches_bigquery_only_with_project_and_dataset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, tuple[Any, ...], Any]] = []

    def gcs(bucket: str, prefix: str, key_file: Any) -> tuple[list[Check], str]:
        calls.append(("gcs", (bucket, prefix), key_file))
        return [Check("bucket", PASS, "gcs")], "EU"

    def bigquery(project: str, dataset: str, location: str, key_file: Any) -> list[Check]:
        calls.append(("bq", (project, dataset, location), key_file))
        return [Check("dataset", PASS, "bq")]

    monkeypatch.setattr(preflight_logic.checks, "gcs", gcs)
    monkeypatch.setattr(preflight_logic.checks, "bigquery", bigquery)
    env = {"GOOGLE_APPLICATION_CREDENTIALS": "/k.json"}
    full = ["--gcs-bucket", "b", "--bigquery-project", "p", "--bigquery-dataset=d"]
    assert [c.name for c in preflight_logic.staging_checks(preflight_logic.init_place(full), env)] == ["bucket", "dataset"]
    assert calls == [("gcs", ("b", ""), "/k.json"), ("bq", ("p", "d", "EU"), "/k.json")]
    calls.clear()
    assert [
        c.name
        for c in preflight_logic.staging_checks(preflight_logic.init_place(["--gcs-bucket", "b", "--bigquery-project", "p"]), {})
    ] == ["bucket"]
    assert calls == [("gcs", ("b", ""), None)]
    calls.clear()
    assert [
        c.name
        for c in preflight_logic.staging_checks(preflight_logic.init_place(["--gcs-bucket", "b", "--bigquery-dataset", "d"]), {})
    ] == ["bucket"]


def test_the_folder_checks_name_the_config_folder_and_the_state_folder(tmp_path: Path) -> None:
    config = tmp_path / "cfg" / "shop.yaml"
    config.parent.mkdir()
    state = tmp_path / "state"
    found = preflight_logic.folder_checks(config, state)
    assert [c.name for c in found] == ["config folder", "state folder"]
    assert found[0].detail == f"{config.parent} is writable"
    assert found[1] == Check("state folder", PASS, f"{tmp_path} is writable")
    state.mkdir()
    existing = preflight_logic.folder_checks(config, state)
    assert [c.name for c in existing] == ["config folder", "state folder"]
    assert existing[1].detail == f"{state} is writable"
    missing = preflight_logic.folder_checks(config, tmp_path / "no" / "state")
    assert missing[1].status == FAIL
    assert says(missing[1].detail, str(tmp_path / "no"))


def test_a_warehouse_refusal_is_the_log_line_that_could_not_confirm_with_a_denial(tmp_path: Path) -> None:
    log = tmp_path / "check.log"
    log.write_text("WARN ok\nWARN could not confirm database `d` exists: HTTP 403 Forbidden\n")
    assert says(preflight_logic.warehouse_refusal(log), "WARN", "database `d`", "HTTP 403")
    for word in ("401", "authentication failed", "forbidden"):
        log.write_text(f"  Could Not Confirm x: {word}  \n")
        assert preflight_logic.warehouse_refusal(log) == f"Could Not Confirm x: {word}"
    log.write_text("could not confirm x: timeout\n403 forbidden without the phrase\n")
    assert preflight_logic.warehouse_refusal(log) is None
    log.write_bytes(b"\xff\xfe junk\ncould not confirm d: 403\n")
    assert preflight_logic.warehouse_refusal(log) == "could not confirm d: 403"
    assert preflight_logic.warehouse_refusal(tmp_path / "missing.log") is None
    log.write_text("could not confirm " + "x" * 400 + " 403\n")
    assert len(preflight_logic.warehouse_refusal(log) or "") == 300


def test_the_check_verdict_is_a_pass_or_the_warehouse_refusal(tmp_path: Path) -> None:
    log = tmp_path / "check.log"
    log.write_text("fine\n")
    assert preflight_logic.check_verdict("c.yaml", log) == Check("rivet check", PASS, "c.yaml checks clean")
    log.write_text("could not confirm d: 403\n")
    verdict = preflight_logic.check_verdict("c.yaml", log)
    assert verdict.status == FAIL
    assert says(verdict.detail, "c.yaml", "refused", "403")
    assert says(verdict.fix, "rivet init --clickhouse-user", "user: ${RIVET_CLICKHOUSE_USER}")


FLOOR = ".".join(str(n) for n in preflight_logic.MIN_RIVET_VERSION)
INSTALL = f"pip install 'rivet-cli>={FLOOR}' in the image every Airflow service runs"


def test_a_binary_that_cannot_be_found_is_a_failed_check_with_the_floor_in_its_remedy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(rivet_bin: str, env: Any) -> str:
        raise preflight_logic.PreflightRefusal("RIVET_AIRFLOW_BINARY_MISSING", "no rivet here")

    monkeypatch.setattr(preflight_logic, "resolve_binary", refuse)
    binary, found = preflight_logic.binary_checks("rivet", {})
    assert binary is None
    assert found == [
        Check(
            "rivet binary", FAIL, str(preflight_logic.PreflightRefusal("RIVET_AIRFLOW_BINARY_MISSING", "no rivet here")), INSTALL
        )
    ]
    assert found[0].fix.startswith("pip install 'rivet-cli>=")


def test_a_probe_that_fails_or_a_binary_that_is_too_old_is_a_failed_check(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(preflight_logic, "resolve_binary", lambda rivet_bin, env: "/bin/rivet")

    def broken(_: str) -> Any:
        raise preflight_logic.ProbeFailed("no answer")

    monkeypatch.setattr(preflight_logic, "probe", broken)
    assert preflight_logic.binary_checks("rivet", {}) == (
        None,
        [
            Check(
                "rivet binary",
                FAIL,
                "/bin/rivet is installed but does not answer its probes (no answer)",
                f"reinstall it ({INSTALL}), or point `rivet_bin` at a binary that runs `--version`",
            )
        ],
    )
    monkeypatch.setattr(preflight_logic, "probe", lambda _: SimpleNamespace(version_text="0.1.0 (x)", new_enough=lambda: False))
    assert preflight_logic.binary_checks("rivet", {}) == (
        "/bin/rivet",
        [Check("rivet binary", FAIL, f"rivet 0.1.0 (x) at /bin/rivet; this provider needs {FLOOR} or later", INSTALL)],
    )
    monkeypatch.setattr(preflight_logic, "probe", lambda _: SimpleNamespace(version_text="9.9.9 (x)", new_enough=lambda: True))
    assert preflight_logic.binary_checks("rivet", {}) == (
        "/bin/rivet",
        [Check("rivet binary", PASS, "rivet 9.9.9 (x) at /bin/rivet")],
    )


class _Drift:
    def __init__(self, found: bool) -> None:
        self.found = found

    def __bool__(self) -> bool:
        return self.found

    def text(self, config: Path) -> str:
        return f"drift in {config}"


@pytest.mark.parametrize(
    ("found", "mode", "started", "expected"),
    [
        (False, "cdc", False, Check("include and exclude", PASS, "the config captures what the sources file names")),
        (True, "cdc", True, Check("include and exclude", WARN, "drift in {c}", "edit the config at the places named")),
        (True, "batch", True, Check("include and exclude", WARN, "drift in {c}", "edit the config at the places named")),
        (
            True,
            "batch",
            False,
            Check(
                "include and exclude",
                WARN,
                "drift in {c}; a batch source keeps its progress in the state database, which this "
                "check does not read, so it cannot tell whether the source has loaded",
                "edit the config at the places named; move {c} aside only if the source never loaded (its "
                "per-table settings go with it, and `init` writes it again)",
            ),
        ),
        (
            True,
            "cdc",
            False,
            Check(
                "include and exclude",
                FAIL,
                "drift in {c}",
                "move {c} aside: the next run's `init` writes it again with the include and exclude",
            ),
        ),
    ],
)
def test_the_drift_check_is_a_fail_only_for_a_stream_that_has_not_started(
    found: bool, mode: str, started: bool, expected: Check, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / "shop.yaml"
    config.write_text("# SKIPPED t: no key\n")
    seen: list[Any] = []

    def drift(doc: Any, mode: str, include: Any, exclude: Any, skipped: Any) -> _Drift:
        seen.append((doc, mode, include, exclude, skipped))
        return _Drift(found)

    monkeypatch.setattr(preflight_logic, "drift", drift)
    got = preflight_logic.drift_check(str(config), {"d": 1}, mode, ["i"], ["e"], started)
    fill = {"c": str(config)}
    assert got == Check(expected.name, expected.status, expected.detail.format(**fill), expected.fix.format(**fill))
    assert seen == [({"d": 1}, mode, ["i"], ["e"], ["t"])]


def test_the_clash_text_names_the_places_the_other_config_and_the_remedies() -> None:
    text = init_logic.clash_text(Path("/c/shop.yaml"), Path("/c/other.yaml"), ["gs://b/p/", "bigquery p.d"])
    assert says(
        text,
        "rivet init",
        "--gcs-bucket",
        "--s3-bucket",
        "--bigquery-dataset shop",
        "--clickhouse-database shop",
        "shop.yaml",
        "gs://b/p/",
        "p.d",
        "/c/other.yaml",
        "init_args",
    )


def _config(path: Path, prefix: str) -> None:
    path.write_text(f"exports:\n  - name: e\n    destination:\n      type: gcs\n      bucket: b\n      prefix: {prefix}\n")


def test_a_config_that_writes_where_a_neighbour_writes_is_refused_and_an_own_place_is_not(tmp_path: Path) -> None:
    mine, other = tmp_path / "a.yaml", tmp_path / "b.yaml"
    _config(mine, "p/")
    _config(other, "p/")
    doc = {"exports": [{"name": "e", "destination": {"type": "gcs", "bucket": "b", "prefix": "p/"}}]}
    assert init_logic.shared_places(doc, mine) == init_logic.clash_text(mine, other, ["gs://b/p/"])
    _config(other, "q/")
    assert init_logic.shared_places(doc, mine) is None
    (tmp_path / "c.yaml").write_text("{unreadable: [")
    assert init_logic.shared_places(doc, mine) is None


def test_a_flag_is_found_bare_or_with_its_value() -> None:
    assert init_logic.has_flag(["--x"], "--x")
    assert init_logic.has_flag(["--x=1"], "--x")
    assert not init_logic.has_flag(["--xy"], "--x")
    assert not init_logic.has_flag(["--xy=1"], "--x")
    assert not init_logic.has_flag([], "--x")


def test_the_clickhouse_login_is_asked_for_only_when_the_args_name_an_endpoint_and_no_user() -> None:
    asked: list[str] = []

    def lookup(conn_id: str) -> Any:
        asked.append(conn_id)
        return SimpleNamespace(conn_id=conn_id, conn_type="clickhouse", login="etl", host="h", port=None)

    url = ["--clickhouse-url", "http://h"]
    assert init_logic.clickhouse_login(["--other"], ["c"], lookup) == ([], None)
    assert init_logic.clickhouse_login([*url, "--clickhouse-user", "u"], ["c"], lookup) == ([], None)
    assert init_logic.clickhouse_login(["--clickhouse-url=http://h", "--clickhouse-user=u"], ["c"], lookup) == ([], None)
    assert asked == []
    assert init_logic.clickhouse_login(url, ["c"], lookup) == (["--clickhouse-user", "etl"], "c")
    assert init_logic.clickhouse_login(["--clickhouse-url=http://h"], ["c"], lookup) == (["--clickhouse-user", "etl"], "c")
    assert asked == ["c", "c"]
    assert init_logic.clickhouse_login(url, [], lookup) == ([], None)


def test_a_connection_that_is_no_clickhouse_or_has_no_login_is_passed_over(monkeypatch: pytest.MonkeyPatch) -> None:
    conns = {
        "bad": SimpleNamespace(conn_id="bad", conn_type="", login="x"),
        "pg": SimpleNamespace(conn_id="pg", conn_type="postgres", login="x", host="h", port=5432, schema="s"),
        "nologin": SimpleNamespace(conn_id="nologin", conn_type="clickhouse", login=None, host="h", port=None),
        "ok": SimpleNamespace(conn_id="ok", conn_type="clickhouse", login="etl", host="h", port=None),
    }
    url = ["--clickhouse-url", "http://h"]
    assert init_logic.clickhouse_login(url, ["bad", "pg", "nologin"], conns.__getitem__) == ([], None)
    assert init_logic.clickhouse_login(url, ["bad", "pg", "nologin", "ok"], conns.__getitem__) == (
        ["--clickhouse-user", "etl"],
        "ok",
    )


def test_the_init_command_line_carries_the_source_the_mode_and_the_draft() -> None:
    draft = Path("/s/.init/shop.yaml")
    assert init_logic.init_argv("batch", "SRC", draft, ["--x", "1"]) == [
        "init",
        "--source-env",
        "SRC",
        "-o",
        str(draft),
        "--x",
        "1",
    ]
    assert init_logic.init_argv("cdc", "SRC", draft, []) == ["init", "--source-env", "SRC", "--mode", "cdc", "-o", str(draft)]


def test_the_exports_a_config_wrote_are_listed_with_their_mode_and_tables() -> None:
    doc = {"exports": [{"name": "a", "query": "select 1 from t"}, {"name": "b", "mode": "cdc", "tables": ["x.y", "z"]}]}
    exports = init_logic.exports_written(doc)
    assert [e["name"] for e in exports] == ["a", "b"]
    assert exports[1] == {"name": "b", "mode": "cdc", "tables": ["x.y", "z"]}
    assert init_logic.exports_written({}) == []


def test_an_export_line_names_its_mode_and_its_tables_when_it_has_any() -> None:
    assert init_logic.export_line({"name": "a", "mode": "batch", "tables": []}) == "export a (batch)"
    assert init_logic.export_line({"name": "b", "mode": "cdc", "tables": ["x", "y"]}) == "export b (cdc): x, y"


def test_a_config_is_present_when_it_opens_and_absent_when_it_does_not(tmp_path: Path) -> None:
    (tmp_path / "a.yaml").write_text("x")
    assert config_files.config_present(tmp_path / "a.yaml") is True
    assert config_files.config_present(tmp_path / "b.yaml") is False


def test_the_places_of_a_config_are_its_bucket_prefixes_and_its_warehouse() -> None:
    doc = {
        "exports": [
            {"destination": {"type": "gcs", "bucket": "b", "prefix": "p/"}},
            {"destination": {"type": "s3", "bucket": "c"}},
            {"destination": {"type": "local"}},
            {},
        ],
        "load": {"target": "bigquery", "project": "pr", "dataset": "ds"},
    }
    assert config_files.places(doc) == {"gs://b/p/", "s3://c/", "bigquery pr.ds"}
    assert config_files.places({"load": {"target": "clickhouse", "database": "db", "schema": "x"}}) == {"clickhouse db.x"}
    assert config_files.places({"load": {"target": "t"}}) == set()
    assert config_files.places({}) == set()


def test_a_shared_folder_is_made_with_its_parents_group_writable_and_existing_ones_are_left(tmp_path: Path) -> None:
    (tmp_path / "old").mkdir()
    (tmp_path / "old").chmod(0o755)
    target = tmp_path / "old" / "new" / "deeper"
    config_files.make_shared_folder(target)
    assert target.is_dir()
    assert (target.parent.stat().st_mode & 0o020) != 0
    assert (tmp_path / "old").stat().st_mode & 0o777 == 0o755
    assert not (target.stat().st_mode & 0o002)
    config_files.make_shared_folder(target)


def _preflight(tmp_path: Path, **kwargs: Any) -> Any:
    from airflow_provider_rivet.operators import RivetPreflightOperator

    return RivetPreflightOperator(task_id="preflight", config=str(tmp_path / "shop.yaml"), mode="cdc", **kwargs)


def _init(tmp_path: Path) -> Any:
    from airflow_provider_rivet.operators import RivetInitOperator

    return RivetInitOperator(
        task_id="init",
        config=str(tmp_path / "shop.yaml"),
        mode="batch",
        source_env="SRC",
        env_from_connections={"SRC": "src_conn"},
    )


class _Log:
    """A logger that keeps each line as it is formatted."""

    def __init__(self) -> None:
        self.lines: list[str] = []

    def _keep(self, message: str, *args: Any) -> None:
        self.lines.append(message % args)

    info = warning = error = debug = _keep


def _logged(op: Any, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    log = _Log()
    monkeypatch.setattr(type(op), "log", log, raising=False)
    return log.lines


def test_a_baseline_without_a_source_env_is_skipped_by_name(tmp_path: Path) -> None:
    assert _preflight(tmp_path)._baseline("rivet", {}, tmp_path) == Check(
        "baseline", SKIP, "no `source_env`, so `rivet init --discover` did not run"
    )


def test_a_state_database_is_not_counted_without_psycopg2_and_the_log_names_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import RivetCdcRunOperator

    op = RivetCdcRunOperator(task_id="run", config=str(tmp_path / "c.yaml"), export="e", state_dir=str(tmp_path))
    lines = _logged(op, monkeypatch)
    monkeypatch.setitem(sys.modules, "psycopg2", None)
    assert op._table_count(SimpleNamespace(schema="own")) is None
    assert lines == ["psycopg2 is not installed: the state database `own` was not checked for tables"]


def test_tables_are_counted_by_a_name_pattern_that_defaults_to_every_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import RivetCdcRunOperator

    op = RivetCdcRunOperator(task_id="run", config=str(tmp_path / "c.yaml"), export="e", state_dir=str(tmp_path))
    asked: list[Any] = []
    row: list[Any] = [(4,)]

    class Cursor:
        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

        def execute(self, sql: str, params: tuple[str]) -> None:
            asked.append(params)

        def fetchone(self) -> Any:
            return row[0]

    class Db:
        def cursor(self) -> Cursor:
            return Cursor()

        def close(self) -> None:
            asked.append("closed")

    module = SimpleNamespace(connect=lambda dsn: Db(), Error=Exception)
    monkeypatch.setitem(sys.modules, "psycopg2", module)
    conn = SimpleNamespace(
        conn_id="c", conn_type="postgres", login="u", password="p", host="h", port=5432, schema="s", extra_dejson={}
    )
    assert op._table_count(conn) == 4
    assert op._table_count(conn, "export_state") == 4
    assert asked == [("%",), "closed", ("export_state",), "closed"]
    row[0] = None
    assert op._table_count(conn) is None


def test_the_state_database_that_exists_or_is_created_is_logged_with_its_server_and_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    op = _init(tmp_path)
    lines = _logged(op, monkeypatch)
    ref = {"conn_id": "src_conn"}
    op._servers["src_conn"] = SimpleNamespace(host="h", port=None, schema="s")
    executed: list[str] = []
    found: list[Any] = [(1,)]

    class Cursor:
        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            executed.append(sql)

        def fetchone(self) -> Any:
            return found[0]

    class Db:
        autocommit = False

        def cursor(self) -> Cursor:
            return Cursor()

        def close(self) -> None:
            return None

    module = SimpleNamespace(connect=lambda dsn: Db())
    conn = SimpleNamespace(
        conn_id="c", conn_type="postgres", login="u", password="p", host="h", port=5432, schema="s", extra_dejson={}
    )
    op._create_database_on(module, conn, "rivet_state", ref)
    found[0] = None
    op._create_database_on(module, conn, "rivet_state", ref)
    assert lines == [
        "state database `rivet_state` exists on h:5432 (Connection `src_conn`)",
        "state database `rivet_state` created on h:5432 (Connection `src_conn`)",
    ]
    assert executed[-1] == 'CREATE DATABASE "rivet_state"'


def _spawner(code: int, out_text: str = "", err_text: str = "") -> tuple[Any, list[Any]]:
    """A `spawn` that writes what rivet would and returns its exit code; the calls it got are kept."""
    calls: list[Any] = []

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        calls.append((argv, out.name, err if isinstance(err, int) else err.name, env, cwd, on_process))
        out.write(out_text.encode() if "b" in out.mode else out_text)
        if not isinstance(err, int):
            err.write(err_text)
        return code

    return spawn, calls


def _discovering(tmp_path: Path) -> Any:
    from airflow_provider_rivet.operators import RivetPreflightOperator

    return RivetPreflightOperator(
        task_id="preflight",
        config=str(tmp_path / "shop.yaml"),
        mode="cdc",
        source_env="SRC",
        env_from_connections={"SRC": "src_conn"},
        init_args=["--gcs-bucket", "b", "--include", "orders"],
    )


def test_a_stop_asked_for_before_the_discovery_starts_none_and_names_the_step(tmp_path: Path) -> None:
    from airflow_provider_rivet.locks import Stopped

    op = _discovering(tmp_path)
    op.on_kill()
    with pytest.raises(Stopped, match="before rivet init started") as stop:
        op._baseline("rivet", {}, tmp_path)
    assert stop.value.step == "init"


def test_the_discovery_runs_in_the_state_folder_and_its_json_is_the_baseline_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _discovering(tmp_path)
    spawn, calls = _spawner(0, out_text='{"tables": []}')
    monkeypatch.setattr(preflight_task, "spawn", spawn)
    graded: list[Any] = []
    monkeypatch.setattr(
        preflight_task.checks, "baseline", lambda doc, config: graded.append((doc, config)) or Check("b", PASS, "graded")
    )
    env = {"K": "V"}
    assert op._baseline("/bin/rivet", env, tmp_path) == Check("b", PASS, "graded")
    work = tmp_path / ".init"
    argv, out, err, got_env, cwd, hold = calls[0]
    assert argv == ["/bin/rivet", "init", "--source-env", "SRC", "--discover", "--include", "orders"]
    assert (out, err, cwd) == (str(work / "discover.json"), str(work / "discover.log"), str(work))
    assert got_env is env
    assert hold == op._hold
    assert graded == [({"tables": []}, op.config)]
    assert sorted(p.name for p in work.iterdir()) == []


def test_a_discovery_that_fails_logs_the_last_twenty_stderr_lines_and_warns_even_when_it_wrote_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _discovering(tmp_path)
    lines = _logged(op, monkeypatch)
    stderr = "".join(f"line {n}\n" for n in range(25)) + "caf\u00e9\n"
    spawn, _ = _spawner(1, out_text='{"tables": []}', err_text=stderr)
    monkeypatch.setattr(preflight_task, "spawn", spawn)
    found = op._baseline("rivet", {}, tmp_path)
    assert found == Check(
        "baseline",
        WARN,
        "`rivet init --discover` exited 1; its stderr is above",
        "run by hand: rivet init --source-env SRC --discover --include orders",
    )
    assert lines == [f"line {n}" for n in range(6, 25)] + ["caf\u00e9"]
    assert sorted(p.name for p in (tmp_path / ".init").iterdir()) == []


def test_a_discovery_log_that_is_not_utf8_is_read_with_replacements(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _discovering(tmp_path)
    lines = _logged(op, monkeypatch)

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        Path(err.name).write_bytes(b"bad \xff byte\n")
        return 2

    monkeypatch.setattr(preflight_task, "spawn", spawn)
    assert op._baseline("rivet", {}, tmp_path).status == WARN
    assert lines == ["bad \ufffd byte"]


def test_a_discovery_that_cannot_use_its_files_skips_the_check_by_reason_and_removes_what_is_left(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from airflow_provider_rivet.operators import preflight_task

    op = _discovering(tmp_path)

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(preflight_task, "spawn", spawn)
    assert op._baseline("rivet", {}, tmp_path) == Check(
        "baseline",
        SKIP,
        f"{tmp_path / '.init'} could not be used (No space left on device), so `rivet init --discover` did not run",
    )
    assert sorted(p.name for p in (tmp_path / ".init").iterdir()) == []


@pytest.mark.parametrize("gone", ["discover.json", "discover.log"])
def test_a_discovery_file_that_vanished_is_no_error_of_the_cleanup(
    gone: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _discovering(tmp_path)

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        out.write("{}")
        (tmp_path / ".init" / gone).unlink()
        return 0

    monkeypatch.setattr(preflight_task, "spawn", spawn)
    found = op._baseline("rivet", {}, tmp_path)
    assert found.status == SKIP
    assert says(found.detail, "rivet init --discover", str(tmp_path / ".init"))


def test_the_rivet_check_of_a_written_config_runs_in_the_state_folder_and_passes_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import source

    op = _discovering(tmp_path)
    spawn, calls = _spawner(0, out_text="all good\n")
    monkeypatch.setattr(source, "spawn", spawn)
    assert op._rivet_check("/bin/rivet", {"K": "V"}, tmp_path) == Check("rivet check", PASS, f"{op.config} checks clean")
    work = tmp_path / ".init"
    assert work.is_dir()
    assert calls[0][0] == ["/bin/rivet", "check", "--config", op.config]
    assert calls[0][4] == str(work)


def test_a_rivet_check_that_exits_nonzero_fails_with_the_exit_in_its_text_and_no_suffix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import source

    op = _discovering(tmp_path)
    spawn, _ = _spawner(3, out_text="boom\n")
    monkeypatch.setattr(source, "spawn", spawn)
    assert op._rivet_check("rivet", {}, tmp_path) == Check(
        "rivet check", FAIL, "`rivet check` exited 3; its output is above", "its output is above"
    )


def test_a_work_folder_that_cannot_be_made_skips_the_rivet_check_by_reason(tmp_path: Path) -> None:
    import errno
    import os

    op = _discovering(tmp_path)
    blocked = tmp_path / "state"
    blocked.write_text("a file, not a folder")
    assert op._rivet_check("rivet", {}, blocked) == Check(
        "rivet check", SKIP, f"{blocked / '.init'} could not be made ({os.strerror(errno.ENOTDIR)}), so it did not run"
    )


def test_a_cdc_run_hands_its_secrets_folder_to_the_environment_and_checks_the_state_after_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import RivetBaseOperator, RivetCdcRunOperator

    op = RivetCdcRunOperator(task_id="run", config=str(tmp_path / "c.yaml"), export="e", state_dir=str(tmp_path))
    order: list[Any] = []
    monkeypatch.setattr(RivetBaseOperator, "_environment", lambda self, secrets: order.append(("env", secrets)) or {"K": "V"})
    monkeypatch.setattr(RivetCdcRunOperator, "_refuse_empty_state_of_a_started_stream", lambda self: order.append("checked"))
    assert op._environment(tmp_path / "secrets") == {"K": "V"}
    assert order == [("env", tmp_path / "secrets"), "checked"]


def test_the_preflight_reads_the_config_with_the_env_and_the_variables_over_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _preflight(tmp_path, env={"A": "1", "B": "env"})
    (tmp_path / "shop.yaml").write_text("x: 1\n")
    read: list[Any] = []
    monkeypatch.setattr(preflight_task, "read_config", lambda config, env: read.append((config, env)) or {"x": 1})
    assert op._config_doc({"B": "variable", "C": "3"}) == {"x": 1}
    assert op._config_doc() == {"x": 1}
    assert read == [(op.config, {"A": "1", "B": "variable", "C": "3"}), (op.config, {"A": "1", "B": "env"})]
    assert _preflight(tmp_path)._config_doc() == {"x": 1}
    assert read[-1] == (op.config, {})
    (tmp_path / "shop.yaml").unlink()
    assert op._config_doc() == {}


def test_a_refusal_while_the_preflight_builds_its_environment_fails_the_task_with_the_refusal_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from conftest import FakeTI

    from airflow_provider_rivet._compat import AirflowFailException
    from airflow_provider_rivet.preflight import PreflightRefusal

    op = _preflight(tmp_path)

    def refuse(secrets: Path) -> dict[str, str]:
        raise PreflightRefusal("RIVET_AIRFLOW_STATE_DATABASE", "no state database")

    monkeypatch.setattr(op, "_environment", refuse)
    ti = FakeTI()
    with pytest.raises(AirflowFailException, match="no state database"):
        op.execute({"ti": ti, "run_id": ti.run_id})
    assert ti.store[("task", "return_value")]["decision"] == "fail"


def test_a_warehouse_login_found_for_init_is_logged_with_its_connection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.operators import RivetInitOperator, init

    op = RivetInitOperator(
        task_id="init",
        config=str(tmp_path / "shop.yaml"),
        mode="batch",
        source_env="SRC",
        env_from_connections={"SRC": "src_conn"},
        init_args=["--clickhouse-url", "http://h"],
        connections=["ch"],
    )
    lines = _logged(op, monkeypatch)
    conn = SimpleNamespace(conn_id="ch", conn_type="clickhouse", login="etl")
    monkeypatch.setattr(init, "get_connection", lambda conn_id: conn)
    assert op._warehouse_login() == ["--clickhouse-user", "etl"]
    assert lines == ["rivet init --clickhouse-user etl: the login of Connection `ch`"]
    op.init_args = ["--other"]
    assert op._warehouse_login() == []
    assert len(lines) == 1


def _verdicts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, found: list[Check]) -> tuple[Any, list[str], Any]:
    from conftest import FakeTI

    op = _preflight(tmp_path)
    lines = _logged(op, monkeypatch)
    seen: list[Any] = []
    monkeypatch.setattr(op, "_environment", lambda secrets: seen.append(secrets) or {"E": "1"})
    monkeypatch.setattr(op, "_checks", lambda env: seen.append(env) or found)
    return op, lines, (FakeTI(), seen)


def test_a_preflight_with_no_failed_check_publishes_its_lines_and_passes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    found = [Check("a", PASS, "ok"), Check("b", WARN, "careful", "look"), Check("c", SKIP, "n/a")]
    op, lines, (ti, seen) = _verdicts(tmp_path, monkeypatch, found)
    payload = op.execute({"ti": ti, "run_id": ti.run_id})
    assert payload == {"command": "preflight", "decision": "pass", "checks": [c.line() for c in found]}
    assert lines == [c.line() for c in found] + ["preflight: 1 PASS, 1 WARN, 0 FAIL, 1 SKIP"]
    assert seen[1] == {"E": "1"}
    assert isinstance(seen[0], Path)


def test_a_preflight_with_a_failed_check_fails_without_a_retry_and_names_the_failed_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet._compat import AirflowFailException
    from airflow_provider_rivet.operators.source import source_refusal

    found = [Check("a", PASS, "ok"), Check("b", FAIL, "bad", "fix b"), Check("c", FAIL, "worse", "fix c")]
    op, lines, (ti, _) = _verdicts(tmp_path, monkeypatch, found)
    with pytest.raises(AirflowFailException, match="2 check") as failure:
        op.execute({"ti": ti, "run_id": ti.run_id})
    assert type(failure.value) is AirflowFailException
    assert says(str(failure.value), "failed")
    assert ti.store[("task", "return_value")] == {
        "command": "preflight",
        "decision": "fail",
        "checks": [c.line() for c in found],
        "error": source_refusal().to_xcom(),
        "units": [],
    }
    assert "preflight: 1 PASS, 0 WARN, 2 FAIL, 0 SKIP" in lines


def test_a_config_the_preflight_cannot_read_is_one_failed_check_with_the_remedy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.preflight import PreflightRefusal

    op = _preflight(tmp_path)
    seen: list[Any] = []

    def refuse(variables: Any) -> Any:
        seen.append(variables)
        raise PreflightRefusal("RIVET_AIRFLOW_CONFIG_UNREADABLE", "cannot read it")

    monkeypatch.setattr(op, "_config_doc", refuse)
    assert op._checks({"E": "1"}) == [
        Check(
            "config",
            FAIL,
            str(PreflightRefusal("RIVET_AIRFLOW_CONFIG_UNREADABLE", "cannot read it")),
            f"fix {op.config}, or move it aside so `init` writes it again",
        )
    ]
    assert seen == [{"E": "1"}]


@pytest.mark.parametrize(
    ("doc", "marked", "creates"),
    [
        ({}, False, True),
        ({}, True, True),
        ({"source": {"url_env": "X"}}, False, True),
        ({"source": {"url_env": "X"}}, True, False),
    ],
)
def test_the_state_checks_know_whether_a_task_will_create_the_state_database(
    doc: dict[str, Any], marked: bool, creates: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task
    from airflow_provider_rivet.preflight import STATE_URL_ENV

    state_dir = tmp_path / "workdir"
    state_dir.mkdir()
    if marked:
        (state_dir / ".rivet_airflow_marker").write_text("abc")
    op = _preflight(
        tmp_path, state_dir=str(state_dir), env_from_connections={STATE_URL_ENV: {"conn_id": "state", "database": "d"}}
    )
    server = SimpleNamespace(schema="s")
    op._servers["state"] = server
    monkeypatch.setattr(op, "_config_doc", lambda variables: doc)
    monkeypatch.setattr(preflight_task, "binary_checks", lambda rivet_bin, env: (None, [Check("rivet binary", PASS, "x")]))
    monkeypatch.setattr(preflight_task.checks, "state_tls", lambda srv, conn_id: Check("tls", PASS, f"{conn_id}"))
    asked: list[Any] = []
    monkeypatch.setattr(
        preflight_task.checks,
        "state",
        lambda srv, database, conn_id, init_creates: (
            asked.append((srv, database, conn_id, init_creates)) or [Check("state", PASS, "s")]
        ),
    )
    monkeypatch.setattr(op, "_drift", lambda found, started: Check("drift", PASS, "d"))
    found = op._checks({})
    assert asked == [(server, "d", "state", creates)]
    assert asked[0][3] is creates
    names = [c.name for c in found]
    assert names[:2] == ["rivet binary", "config folder"] and "tls" in names and "state" in names
    assert (tmp_path / "state").exists() is False


def test_a_source_without_an_entry_is_skipped_by_its_name_and_one_with_an_entry_is_checked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _preflight(tmp_path, source_env="SRC", env_from_connections={"SRC": "src_conn"}, init_args=["--tls", "off"])
    assert op._source({}, {}) == [
        Check("source", SKIP, "env_from_connections names no `SRC` entry, so the source was not reached")
    ]
    conn = SimpleNamespace(conn_type="mysql")
    monkeypatch.setattr(op, "_database", lambda ref: conn)
    asked: list[Any] = []
    monkeypatch.setattr(preflight_task, "source_checks", lambda *args: asked.append(args) or [Check("source", PASS, "ok")])
    assert op._source({"d": 1}, {"SRC": {"conn_id": "src_conn"}}) == [Check("source", PASS, "ok")]
    assert asked == [(conn, "src_conn", {"d": 1}, ["--tls", "off"], None)]


def _run_task(tmp_path: Path, **kwargs: Any) -> Any:
    from airflow_provider_rivet.operators import RivetRunOperator

    return RivetRunOperator(task_id="run", config=str(tmp_path / "c.yaml"), **kwargs)


def test_the_task_log_says_where_the_state_lives_and_where_the_config_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.preflight import STATE_URL_ENV

    op = _run_task(tmp_path)
    lines = _logged(op, monkeypatch)
    op._servers["c"] = SimpleNamespace(host="h", port=None, schema="own")
    doc = {
        "exports": [
            {"destination": {"type": "s3", "bucket": "z"}},
            {"destination": {"type": "gcs", "bucket": "b", "prefix": "p/"}},
        ]
    }
    op._say_where({STATE_URL_ENV: {"conn_id": "c", "database": "d"}}, doc)
    op._say_where({STATE_URL_ENV: {"conn_id": "c"}}, {})
    op._say_where({}, {})
    assert lines == [
        "state    database `d` on h:5432 (Connection `c`)",
        "writes   gs://b/p/, s3://z/",
        "state    database `own` on h:5432 (Connection `c`)",
    ]


def test_the_places_a_config_writes_are_read_with_the_variables_the_task_resolved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.preflight import PreflightRefusal

    op = _run_task(tmp_path)
    seen: list[Any] = []
    monkeypatch.setattr(op, "_config_doc", lambda variables: seen.append(variables) or {"d": 1})
    assert op._written_places_doc({"A": "1"}) == {"d": 1}
    assert seen == [{"A": "1"}]

    def refuse(variables: Any) -> Any:
        raise PreflightRefusal("RIVET_AIRFLOW_CONFIG_UNREADABLE", "no")

    monkeypatch.setattr(op, "_config_doc", refuse)
    assert op._written_places_doc({}) == {}


def test_a_run_operator_keeps_its_defaults_and_hands_every_setting_on(tmp_path: Path) -> None:
    op = _run_task(tmp_path)
    assert (op.deployment, op.extra_args, op.lock_wait, op.rivet_notifications, op.crashed_retries) == (
        "auto",
        None,
        600,
        False,
        1,
    )
    assert (op.stderr_dir, op.stream_stderr, op.progress_every, op.log_keep, op.cwd, op.single_host) == (
        None,
        False,
        60,
        10,
        None,
        False,
    )
    op = _run_task(
        tmp_path,
        deployment="pod",
        extra_args=["-p", "x=1"],
        lock_wait=5,
        rivet_notifications=True,
        crashed_retries=3,
        stderr_dir="/e",
        stream_stderr=True,
        progress_every=7.5,
        log_keep=2,
        cwd="/w",
        single_host=True,
    )
    assert (op.deployment, op.extra_args, op.lock_wait, op.rivet_notifications, op.crashed_retries) == (
        "pod",
        ["-p", "x=1"],
        5,
        True,
        3,
    )
    assert (op.stderr_dir, op.stream_stderr, op.progress_every, op.log_keep, op.cwd, op.single_host) == (
        "/e",
        True,
        7.5,
        2,
        "/w",
        True,
    )


def test_the_markers_of_the_upstream_tasks_are_those_dicts_that_carry_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    op = _run_task(tmp_path)
    op.upstream_task_ids = {"u"}
    pulled: list[Any] = [[{"state_marker": "m1"}, "junk", {"other": 1}, {"state_marker": ""}, {"state_marker": "m2"}]]
    ti = SimpleNamespace(xcom_pull=lambda task_ids, key: pulled[0])
    assert op._upstream_markers(ti) == ["m1", "m2"]
    pulled[0] = {"state_marker": "m3"}
    assert op._upstream_markers(ti) == ["m3"]
    pulled[0] = None
    assert op._upstream_markers(ti) == []
    op.upstream_task_ids = set()
    assert op._upstream_markers(ti) == []


def test_a_source_task_runs_the_rivet_on_the_path_unless_told_otherwise(tmp_path: Path) -> None:
    assert _preflight(tmp_path).rivet_bin == "rivet"
    assert _preflight(tmp_path, rivet_bin="/opt/rivet").rivet_bin == "/opt/rivet"


def test_the_environment_reads_the_written_places_with_the_variables_it_resolved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.operators import base

    op = _run_task(tmp_path, env_from_variables={"A": "key"})
    monkeypatch.setattr(base, "airflow_variable", lambda key: f"value-of-{key}")
    monkeypatch.setattr(base, "build_environment", lambda environ, spec, conns, secrets: {"built": "yes"})
    seen: list[Any] = []
    monkeypatch.setattr(op, "_config_doc", lambda variables: seen.append(variables) or {})
    assert op._environment(tmp_path) == {"built": "yes"}
    assert seen == [{"A": "value-of-key"}]


def test_a_made_folder_gets_exactly_the_group_write_bit_over_its_umask(tmp_path: Path) -> None:
    import os

    old = os.umask(0o077)
    try:
        config_files.make_shared_folder(tmp_path / "a" / "b")
    finally:
        os.umask(old)
    assert (tmp_path / "a").stat().st_mode & 0o777 == 0o720
    assert (tmp_path / "a" / "b").stat().st_mode & 0o777 == 0o720


def test_a_folder_another_task_made_meanwhile_is_no_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    real = Path.mkdir
    raced: list[Path] = []

    def racing(self: Path, *args: Any, **kwargs: Any) -> None:
        if not raced:
            raced.append(self)
            os.mkdir(self)
        real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", racing)
    config_files.make_shared_folder(tmp_path / "a" / "b")
    assert raced == [tmp_path / "a"]
    assert (tmp_path / "a" / "b").is_dir()
    assert (tmp_path / "a").stat().st_mode & 0o020


def test_a_clickhouse_connection_with_no_login_attribute_is_passed_over() -> None:
    conns = {"bare": SimpleNamespace(conn_id="bare", conn_type="clickhouse", host="h", port=None)}
    assert init_logic.clickhouse_login(["--clickhouse-url", "http://h"], ["bare"], conns.__getitem__) == ([], None)


def _creating(op: Any, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Make the operator's state-database creation record its calls instead of reaching a server."""
    made: list[str] = []
    monkeypatch.setattr(op, "_create_state_database", lambda: made.append("created"))
    return made


def test_a_state_directory_with_no_marker_gets_its_state_database_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = tmp_path / "state"
    state.mkdir()
    op = _run_task(tmp_path, state_dir=str(state))
    made = _creating(op, monkeypatch)
    op._create_state_database_of_a_new_directory()
    assert made == ["created"]


def test_a_state_directory_with_a_marker_never_gets_a_database_created(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = tmp_path / "state"
    state.mkdir()
    (state / ".rivet_airflow_marker").write_text("abc")
    op = _run_task(tmp_path, state_dir=str(state))
    made = _creating(op, monkeypatch)
    op._create_state_database_of_a_new_directory()
    assert made == []


def test_no_state_directory_or_a_missing_one_creates_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for state_dir in (None, str(tmp_path / "absent")):
        op = _run_task(tmp_path, state_dir=state_dir)
        made = _creating(op, monkeypatch)
        op._create_state_database_of_a_new_directory()
        assert made == []


def test_a_refused_state_database_creation_is_reported_on_the_task_instance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from airflow_provider_rivet.codes import Code
    from airflow_provider_rivet.preflight import PreflightRefusal

    op = _run_task(tmp_path)

    def refuse() -> None:
        raise PreflightRefusal(Code.STATE_DATABASE, "creating state database `x` failed")

    seen: list[Any] = []
    ti = SimpleNamespace(task_id="run")
    monkeypatch.setattr(op, "_create_state_database_of_a_new_directory", refuse)
    monkeypatch.setattr(
        op, "_refuse", lambda given, refusal: seen.append((given, refusal.code)) or (_ for _ in ()).throw(RuntimeError("stop"))
    )
    with pytest.raises(RuntimeError, match="stop"):
        op._run_with_secrets(ti, "r", "run", tmp_path)
    assert seen == [(ti, Code.STATE_DATABASE)]


@pytest.mark.parametrize(("version", "asked"), [((0, 34, 0), False), ((0, 35, 0), True), ((0, 36, 1), True), (None, False)])
def test_a_cdc_source_is_checked_for_the_grants_of_rivet_0_35_only_when_the_binary_is_that_new(
    version: Any, asked: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(
        "airflow_provider_rivet.checks.engines.postgres_source",
        lambda c, s, publication, tables: seen.append((publication, tables)) or [],
    )
    doc = {"slot": "s", "exports": [{"name": "a", "mode": "cdc", "tables": ["t1", "t2"]}, {"name": "b", "table": "x"}]}
    preflight_logic.source_checks(SimpleNamespace(conn_type="postgres"), "c", doc, [], version)
    assert seen == [(asked, ["t1", "t2"])]


def test_the_source_check_is_given_the_binary_the_tasks_will_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _preflight(tmp_path, state_dir=str(tmp_path))
    monkeypatch.setattr(op, "_config_doc", lambda variables: {"exports": []})
    monkeypatch.setattr(
        preflight_task, "binary_checks", lambda rivet_bin, env: ("/opt/rivet", [Check("rivet binary", PASS, "x")])
    )
    monkeypatch.setattr(preflight_task, "folder_checks", lambda config, state_dir: [])
    monkeypatch.setattr(op, "_drift", lambda found, started: Check("drift", PASS, "d"))
    monkeypatch.setattr(op, "_staging", lambda doc, env, state_dir: [])
    monkeypatch.setattr(op, "_rivet_check", lambda binary, env, state_dir: Check("rivet check", PASS, "c"))
    asked: list[Any] = []
    monkeypatch.setattr(op, "_source", lambda doc, refs, binary=None: asked.append(binary) or [])
    op._checks({})
    assert asked == ["/opt/rivet"]


def test_the_binary_version_is_probed_and_no_answer_is_no_version(monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.capabilities import ProbeFailed
    from airflow_provider_rivet.operators import RivetPreflightOperator, preflight_task

    asked: list[str] = []
    monkeypatch.setattr(preflight_task, "probe", lambda binary: asked.append(binary) or SimpleNamespace(version=(0, 35, 0)))
    assert RivetPreflightOperator._version("/opt/rivet") == (0, 35, 0) and asked == ["/opt/rivet"]
    assert RivetPreflightOperator._version(None) is None and asked == ["/opt/rivet"]

    def silent(binary: str) -> Any:
        raise ProbeFailed("no answer")

    monkeypatch.setattr(preflight_task, "probe", silent)
    assert RivetPreflightOperator._version("/opt/rivet") is None


def test_the_source_check_asks_the_version_of_the_binary_it_was_given(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.operators import preflight_task

    op = _preflight(tmp_path, source_env="SRC", env_from_connections={"SRC": "src_conn"})
    monkeypatch.setattr(op, "_database", lambda ref: SimpleNamespace(conn_type="mysql"))
    monkeypatch.setattr(op, "_version", lambda binary: (0, 35, 0) if binary == "/opt/rivet" else None)
    seen: list[Any] = []
    monkeypatch.setattr(preflight_task, "source_checks", lambda *args: seen.append(args[-1]) or [])
    op._source({}, {"SRC": {"conn_id": "src_conn"}}, "/opt/rivet")
    assert seen == [(0, 35, 0)]


@pytest.mark.parametrize(("version", "asked"), [((0, 34, 0), False), ((0, 35, 0), True), (None, False)])
def test_a_mysql_source_is_checked_for_process_only_when_the_binary_is_rivet_0_35_or_later(
    version: Any, asked: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(
        "airflow_provider_rivet.checks.engines.mysql_source", lambda conn, server_id, tls, process: seen.append(process) or []
    )
    preflight_logic.source_checks(SimpleNamespace(conn_type="mysql"), "c", {}, [], version)
    assert seen == [asked] and seen[0] is asked
