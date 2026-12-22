"""build_source_dags: a DAG per named database, which writes its own config with `rivet init` and then runs it."""

from __future__ import annotations

import json
import re
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from conftest import FakeTI, install_fake
from test_slack_alerts import posted_for

from airflow_provider_rivet._compat import AirflowFailException, AirflowNotFoundException
from airflow_provider_rivet.connections import (
    OdbcFileUnavailable,
    connection_url,
    database_ref,
    odbc_connection,
    with_database,
)
from airflow_provider_rivet.dags import build_source_dags
from airflow_provider_rivet.operators import XCOM_KEY, RivetInitOperator, _InitFailed
from airflow_provider_rivet.preflight import PreflightRefusal

ODBC = """\
[shop]
Driver = MySQL ODBC 8.0 Unicode Driver
SERVER = db1.internal
Port = 3307
UID = reader
PWD = p@ss:word
DATABASE = shop

[pg]
Driver = /usr/lib/psqlodbcw.so
Servername = pg1
Username = u
Database = billing

[mssql]
Driver = ODBC Driver 18 for SQL Server
Server = ms1
"""
LOAD = "  target: bigquery\n  project: p\n  dataset: shop\n  layout: base_buffer\n"
CDC_CONFIG = """\
source:
  type: mysql
  url_env: {env}
load:
  target: bigquery
  project: p
  dataset: shop
  layout: base_buffer
exports:
  - name: shop_orders
    table: orders
    mode: full
  - name: shop_cdc
    mode: cdc
    tables: [orders, customers]
    cdc:
      checkpoint: ./cdc/shop_cdc.ckpt
"""
BATCH_CONFIG = """\
source:
  type: mysql
  url_env: RIVET_SOURCE_URL
load:
  target: bigquery
  project: p
  dataset: shop
exports:
  - name: orders
    table: orders
    mode: incremental
  - name: customers
    table: customers
    mode: full
"""


class Conn(types.SimpleNamespace):
    """An Airflow Connection's fields."""


def connection(conn_id: str, conn_type: str, schema: str | None = None, extra: dict | None = None) -> Conn:
    return Conn(
        conn_id=conn_id,
        conn_type=conn_type,
        host=f"{conn_id}.host",
        port=None,
        login="u",
        password="pw",
        schema=schema,
        extra_dejson=extra or {},
    )


@pytest.fixture
def odbc_ini(tmp_path: Path) -> str:
    path = tmp_path / "odbc.ini"
    path.write_text(ODBC)
    return str(path)


# --- odbc.ini and database references ---


def test_an_odbc_data_source_reads_as_a_connection_whatever_the_key_case(odbc_ini: str) -> None:
    shop = odbc_connection(odbc_ini, "shop")
    assert (shop.conn_type, shop.host, shop.port, shop.login, shop.password, shop.schema) == (
        "mysql",
        "db1.internal",
        3307,
        "reader",
        "p@ss:word",
        "shop",
    )
    pg = odbc_connection(odbc_ini, "pg")
    assert (pg.conn_type, pg.host, pg.port, pg.login, pg.password, pg.schema) == ("postgres", "pg1", None, "u", None, "billing")


def test_a_missing_data_source_is_none_and_a_foreign_driver_is_refused(odbc_ini: str) -> None:
    assert odbc_connection(odbc_ini, "nope") is None
    assert odbc_connection(odbc_ini, "mssql").conn_type == "mssql"


def test_a_data_source_name_matches_in_any_case_as_in_unixodbc(odbc_ini: str) -> None:
    """`isql -v shop`, `SHOP` and `Shop` all reach the section `[shop]` (unixODBC 2.3.14, measured against the same file)."""
    for asked in ("shop", "SHOP", "Shop"):
        assert odbc_connection(odbc_ini, asked).host == "db1.internal", asked
    assert odbc_connection(odbc_ini, "shop").conn_id == "shop", "the id is the one asked for"
    assert odbc_connection(odbc_ini, "shö") is None and odbc_connection(odbc_ini, "SHÖP") is None, "ASCII case only"


def test_an_odbc_ini_that_cannot_be_read_is_not_a_missing_data_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(OdbcFileUnavailable) as absent:
        odbc_connection(str(tmp_path / "absent.ini"), "shop")
    assert absent.value.reason == "does not exist on this worker"
    assert str(absent.value) == "does not exist on this worker"
    with pytest.raises(OdbcFileUnavailable) as directory:
        odbc_connection(str(tmp_path), "shop")
    assert directory.value.reason == "cannot be read (Is a directory)"

    def denied(self: Path) -> bytes:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(Path, "read_bytes", denied)
    with pytest.raises(OdbcFileUnavailable) as unreadable:
        odbc_connection(str(tmp_path / "odbc.ini"), "shop")
    assert unreadable.value.reason == "cannot be read (Permission denied)"


@pytest.mark.parametrize(
    ("port", "said"),
    [
        ("33o6", "which is no number"),
        ("²", "which is no number"),  # str.isdigit() is True for a superscript, int() raises on it
        ("٣٣٠٦", "which is no number"),  # Arabic-Indic digits: int() reads them, a TCP port is not written so
        ("-1", "which is no number"),
        ("65536", "which is above 65535"),
        ("99999999999999999999", "which is above 65535"),
    ],
)
def test_a_port_that_is_no_port_number_is_refused(tmp_path: Path, port: str, said: str) -> None:
    path = tmp_path / "odbc.ini"
    path.write_text(f"[shop]\nDriver = MySQL\nServer = h\nPort = {port}\n", encoding="utf-8")
    refused = refusal(lambda: odbc_connection(str(path), "shop"))
    assert str(refused) == f"[RIVET_AIRFLOW_CONNECTION_UNSUPPORTED] ODBC data source [shop] in {path} has port `{port}`, {said}"
    path.write_text("[shop]\nDriver = MySQL\nServer = h\nPort = 65535\n")
    assert odbc_connection(str(path), "shop").port == 65535


def test_every_reference_form_reads_as_one_dict() -> None:
    assert database_ref("pg") == {"conn_id": "pg"}
    assert database_ref(("pg", "postgresql")) == {"conn_id": "pg", "scheme": "postgresql"}
    assert database_ref({"conn_id": "pg", "database": "d"}) == {"conn_id": "pg", "database": "d"}
    for bad in ({"conn_id": "pg", "db": "d"}, {"database": "d"}):
        with pytest.raises(ValueError, match="has `conn_id` and optionally"):
            database_ref(bad)


def test_with_database_replaces_only_the_database() -> None:
    conn = connection("state", "postgres", schema="postgres", extra={"rivet_params": "sslmode=disable"})
    moved = with_database(conn, "rivet_state_shop")
    assert (moved.schema, moved.host, moved.extra_dejson) == (
        "rivet_state_shop",
        "state.host",
        {"rivet_params": "sslmode=disable"},
    )
    assert conn.schema == "postgres" and with_database(conn, None) is conn


# --- the operator's lookup: an Airflow Connection, else the data source ---


def lookup(monkeypatch: pytest.MonkeyPatch, conns: dict[str, Any]) -> None:
    def get(conn_id: str) -> Any:
        if conn_id not in conns:
            raise AirflowNotFoundException(conn_id)
        return conns[conn_id]

    monkeypatch.setattr("airflow_provider_rivet.operators.base.BaseHook.get_connection", get)


def init_operator(tmp_path: Path, **kwargs: Any) -> RivetInitOperator:
    kwargs.setdefault("env_from_connections", {"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(tmp_path / "odbc.ini")}})
    kwargs.setdefault("state_dir", str(tmp_path / "state" / "shop"))
    return RivetInitOperator(
        task_id="init",
        source_env="RIVET_SOURCE_URL",
        config=str(tmp_path / "cfg" / "shop.yaml"),
        **{"rivet_bin": str(tmp_path / "bin" / "rivet"), "mode": "cdc", **kwargs},
    )


def test_a_connection_wins_over_a_data_source_of_the_same_name(
    odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup(monkeypatch, {"shop": connection("shop", "mysql", schema="from_airflow")})
    op = init_operator(tmp_path)
    assert op._database(database_ref(op.env_from_connections["RIVET_SOURCE_URL"])).schema == "from_airflow"


def test_without_a_connection_the_data_source_is_used_and_logged(
    odbc_ini: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture,
) -> None:
    lookup(monkeypatch, {})
    op = init_operator(tmp_path)
    with caplog.at_level("INFO"):
        conn = op._database(database_ref(op.env_from_connections["RIVET_SOURCE_URL"]))
    assert (conn.host, conn.schema) == ("db1.internal", "shop")
    assert f"ODBC data source [shop] in {odbc_ini}" in caplog.text + capsys.readouterr().out  # Airflow 3 logs to stdout


def test_neither_a_connection_nor_a_data_source_is_refused_naming_both(
    odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup(monkeypatch, {})
    op = init_operator(tmp_path, env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "nope", "odbc_ini": odbc_ini}})
    with pytest.raises(PreflightRefusal, match=rf"connection `nope` is not defined.*and {odbc_ini} has no data source \[nope\]"):
        op._database(database_ref(op.env_from_connections["RIVET_SOURCE_URL"]))


# --- RivetInitOperator ---


REFUSED_ERROR = {"code": None, "kind": None, "class": "refusal", "exit_code": None, "retryable": False, "action": None}


class Init:
    """A fake `rivet` for init and check, the operator and what the binary saw."""

    def __init__(self, tmp: Path, monkeypatch: pytest.MonkeyPatch, **spec: Any) -> None:
        self.tmp = tmp
        (tmp / "bin").mkdir()
        install_fake(tmp / "bin")
        (tmp / "odbc.ini").write_text(ODBC)
        self.spec(**spec)
        lookup(monkeypatch, {})
        self.config = tmp / "cfg" / "shop.yaml"
        (tmp / "state").mkdir()  # the state root, a mounted volume in a deployment

    def spec(self, **spec: Any) -> None:
        """The scenario of the next calls: the config `init` writes, its failure, and the check's exit."""
        init: dict[str, Any] = {"yaml": spec.get("yaml", CDC_CONFIG.format(env="RIVET_SOURCE_URL"))}
        if spec.get("sleep"):
            init["sleep"] = spec["sleep"]
        if spec.get("raw"):
            init["stdout_raw"] = "café table\n"
        if spec.get("init_exit"):
            init.update(exit=spec["init_exit"], stderr="error: cannot connect")
        check = (
            {"exit": spec["check_exit"], "stderr": "error: binlog_format is STATEMENT"}
            if spec.get("check_exit")
            else {"stdout": "check ok", "stderr": spec.get("check_warning", "")}
        )
        discovered = spec.get("discover", {"source_type": "mysql", "tables": [{"table": "orders"}, {"table": "customers"}]})
        discover: dict[str, Any] = {"stdout": json.dumps(discovered)}
        if spec.get("init_exit"):
            discover = init
        elif spec.get("discover_exit"):
            discover = {"exit": spec["discover_exit"], "stderr": "error: access denied"}
        scenario = {
            "record_env": ["RIVET_SOURCE_URL", "RIVET_STATE_URL"],
            "init": init,
            "init --discover": discover,
            "check": check,
        }
        (self.tmp / "bin" / "scenario.json").write_text(json.dumps(scenario))

    def calls(self) -> list[dict]:
        log = self.tmp / "bin" / "calls.jsonl"
        records = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return [
            {"argv": r["argv"], "url": r["env"]["RIVET_SOURCE_URL"], "state": r["env"]["RIVET_STATE_URL"], "cwd": r["cwd"]}
            for r in records
        ]

    def run(self, **kwargs: Any) -> Any:
        try:
            return init_operator(self.tmp, **kwargs).execute({"ti": FakeTI(task_id="init"), "run_id": "r"})
        except Exception as exc:
            return exc


@pytest.fixture
def init(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Init:
    return Init(tmp_path, monkeypatch)


def test_init_writes_the_config_after_init_and_check_ran_on_it_in_the_state_folder(init: Init) -> None:
    out = init.run(init_args=["--gcs-bucket", "b", "--tls", "disable"])
    assert out["written"] is True and init.config.read_text() == CDC_CONFIG.format(env="RIVET_SOURCE_URL")
    assert out["exports"][1] == {"name": "shop_cdc", "mode": "cdc", "tables": ["orders", "customers"]}
    draft = str(init.tmp / "state" / "shop" / ".init" / "shop.yaml")  # the stem names the stream's server_id and prefix
    first, second = init.calls()
    assert first["argv"] == [
        "init",
        "--source-env",
        "RIVET_SOURCE_URL",
        "--mode",
        "cdc",
        "-o",
        draft,
        "--gcs-bucket",
        "b",
        "--tls",
        "disable",
    ]
    assert second["argv"] == ["check", "--config", draft]
    assert first["url"] == "mysql://reader:p%40ss%3Aword@db1.internal:3307/shop" == second["url"]
    assert not list(init.config.parent.glob(".*.tmp"))


@pytest.mark.parametrize("failing", ["init_exit", "check_exit"])
def test_a_failed_init_or_check_writes_no_config_and_is_not_retried(init: Init, failing: str) -> None:
    init.spec(**{failing: 5})
    out = init.run()
    assert isinstance(out, AirflowFailException) and "exited 5" in str(out) and "no config was written" in str(out)
    assert not init.config.exists()
    init.spec()
    assert init.run()["written"] is True  # the next try starts over from a fresh draft


def test_an_existing_config_is_never_replaced(init: Init) -> None:
    init.config.parent.mkdir()
    init.config.write_text("# the operator's edit\n")
    assert init.run() == {"config": str(init.config), "written": False}
    assert init.config.read_text() == "# the operator's edit\n" and init.calls() == []


def test_a_config_written_meanwhile_is_kept(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    real = RivetInitOperator._rivet

    def racing(self: RivetInitOperator, binary: str, argv: list[str], env: Any, cwd: Path) -> None:
        real(self, binary, argv, env, cwd)
        if argv[0] == "check":
            init.config.parent.mkdir(exist_ok=True)
            init.config.write_text("# another try's\n")

    monkeypatch.setattr(RivetInitOperator, "_rivet", racing)
    assert init.run() == {"config": str(init.config), "written": False}
    assert init.config.read_text() == "# another try's\n"


def test_the_refusal_names_the_remedy_for_the_source_it_is_about(init: Init) -> None:
    init.spec(yaml=CDC_CONFIG.format(env="RIVET_SOURCE_URL") + "    destination: {type: gcs, bucket: b, prefix: shop/cdc/}\n")
    init.config.parent.mkdir()
    (init.config.parent / "billing.yaml").write_text(CDC_CONFIG.format(env="X"))
    out = init.run()
    assert isinstance(out, AirflowFailException)
    assert "`--bigquery-dataset shop`" in str(out) and "{name}" not in str(out)


def test_a_failed_init_publishes_its_payload_and_writes_its_task_log(init: Init, logged: Any) -> None:
    init.spec(init_exit=5)
    ti = FakeTI(task_id="init")
    with pytest.raises(AirflowFailException, match="exited 5"):
        init_operator(init.tmp).execute({"ti": ti, "run_id": "r"})
    assert ti.store[("init", XCOM_KEY)] == {
        "command": "init",
        "decision": "fail",
        "error": {"code": None, "kind": None, "class": "refusal", "exit_code": 5, "retryable": False, "action": None},
        "units": [],
    }
    assert "rivet init → REFUSED" in logged()


def test_a_refused_place_publishes_its_payload_and_writes_its_task_log(init: Init, logged: Any) -> None:
    init.config.parent.mkdir()
    (init.config.parent / "billing.yaml").write_text(CDC_CONFIG.format(env="X"))
    ti = FakeTI(task_id="init")
    with pytest.raises(AirflowFailException, match="writes to bigquery p.shop"):
        init_operator(init.tmp).execute({"ti": ti, "run_id": "r"})
    assert ti.store[("init", XCOM_KEY)] == {"command": "init", "decision": "fail", "error": REFUSED_ERROR, "units": []}
    assert "rivet init → " in logged()


def test_a_draft_this_reader_cannot_read_is_published_on_every_surface(
    init: Init, logged: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A draft that `rivet init` and `check` accept but the reader refuses: a failure, its coded payload, log and Slack text."""
    init.spec(yaml="source:\n  type: mysql\n  url_env: RIVET_SOURCE_URL\nexports: not-a-list\n")
    ti = FakeTI(task_id="init")
    with pytest.raises(AirflowFailException, match="RIVET_AIRFLOW_CONFIG_UNREADABLE") as exc:
        init_operator(init.tmp).execute({"ti": ti, "run_id": "r"})
    draft = init.tmp / "state" / "shop" / ".init" / "shop.yaml"
    assert str(exc.value) == f"[RIVET_AIRFLOW_CONFIG_UNREADABLE] config {draft}: `exports` is not a list"
    payload = {"command": "init", "decision": "fail", "preflight_refusal": "RIVET_AIRFLOW_CONFIG_UNREADABLE", "units": []}
    assert ti.store[("init", XCOM_KEY)] == payload
    assert "REFUSED [RIVET_AIRFLOW_CONFIG_UNREADABLE]" in logged()
    text = posted_for(monkeypatch, ti, exc.value)
    assert text.split("\n")[0] == ":x: *dag.init — RIVET_AIRFLOW_CONFIG_UNREADABLE (final)*"
    assert not init.config.exists()


def test_a_missing_state_root_publishes_its_payload(init: Init) -> None:
    ti = FakeTI(task_id="init")
    with pytest.raises(AirflowFailException, match="does not exist on this worker"):
        init_operator(init.tmp, state_dir=str(init.tmp / "nope" / "shop")).execute({"ti": ti, "run_id": "r"})
    assert ti.store[("init", XCOM_KEY)]["error"] == REFUSED_ERROR


def test_a_signal_that_ends_init_is_named_as_one(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("airflow_provider_rivet.operators.source.spawn", lambda *args, **kwargs: -9)
    with pytest.raises(_InitFailed) as exc:
        init_operator(init.tmp)._rivet("rivet", ["init"], {}, init.tmp)
    assert str(exc.value) == "`rivet init` was killed by signal 9; its output is above, and no config was written"
    assert exc.value.error.message == "rivet was killed by signal 9" and exc.value.error.class_ == "crashed"


def test_init_reports_each_export_as_rivet_reads_it(init: Init, logged: Any) -> None:
    yaml = CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace("- name: shop_orders", "- name: 2024")
    init.spec(yaml=yaml.replace("    tables: [orders, customers]\n", ""))
    out = init.run()
    assert out["exports"] == [
        {"name": "2024", "mode": "full", "tables": ["orders"]},
        {"name": "shop_cdc", "mode": "cdc", "tables": []},
    ]
    text = logged()
    assert said(text, "export 2024 (full): orders") and said(text, "export shop_cdc (cdc)")


def test_places_reads_the_exports_as_rivet_reads_them() -> None:
    from airflow_provider_rivet.operators import places

    assert places({"exports": ["not an export", {"destination": {"type": "gcs", "bucket": "b"}}]}) == {"gs://b/"}


def test_a_source_with_neither_connection_nor_data_source_fails_before_rivet(init: Init) -> None:
    out = init.run(env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "nope", "odbc_ini": str(init.tmp / "odbc.ini")}})
    assert isinstance(out, AirflowFailException) and "RIVET_AIRFLOW_CONNECTION_MISSING" in str(out)
    assert init.calls() == []


def test_the_operator_owns_the_source_the_output_and_the_mode(tmp_path: Path) -> None:
    for owned in ("--source-env", "-o", "--mode"):
        with pytest.raises(ValueError, match="init_args may not set"):
            init_operator(tmp_path, init_args=[owned, "x"])
    with pytest.raises(ValueError, match="names no `RIVET_SOURCE_URL`"):
        init_operator(tmp_path, env_from_connections={})


class FakeCursor:
    def __init__(self, server: FakeServer) -> None:
        self.server = server

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, args: tuple = ()) -> None:
        self.server.sql.append((sql, args))
        if sql.startswith("CREATE DATABASE"):
            self.server.databases.add(sql.split('"')[1])
        self.found = bool(args) and args[0] in self.server.databases

    def fetchone(self) -> Any:
        return (1,) if self.found else None


class FakeServer:
    def __init__(self, *databases: str) -> None:
        self.databases, self.sql, self.dsn = set(databases), [], []

    def connect(self, dsn: str) -> Any:
        self.dsn.append(dsn)
        return types.SimpleNamespace(cursor=lambda: FakeCursor(self), close=lambda: None, autocommit=False)


def test_the_state_database_is_created_once_on_the_state_server(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    server = FakeServer()
    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=server.connect))
    lookup(monkeypatch, {"rivet_state": connection("rivet_state", "postgres", extra={"rivet_params": "sslmode=disable"})})
    refs = {
        "RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(init.tmp / "odbc.ini")},
        "RIVET_STATE_URL": {"conn_id": "rivet_state", "database": "rivet_state_shop"},
    }
    init.run(env_from_connections=refs)
    assert server.dsn == ["postgresql://u:pw@rivet_state.host/postgres?sslmode=disable"]  # the server's own database
    assert server.databases == {"rivet_state_shop"}
    assert {c["state"] for c in init.calls()} == {"postgresql://u:pw@rivet_state.host/rivet_state_shop?sslmode=disable"}
    init.config.unlink()
    init.run(env_from_connections=refs)
    assert [s for s, _ in server.sql if s.startswith("CREATE")] == ['CREATE DATABASE "rivet_state_shop"']


# --- build_source_dags ---


def build(tmp_path: Path, mode: str = "cdc", **kwargs: Any) -> dict:
    kwargs.setdefault("init_args", ["--gcs-bucket", "b", "--bigquery-dataset", "rivet_{name}"])
    return build_source_dags(
        ["shop"],
        mode=mode,
        config_dir=str(tmp_path),
        state_root="/srv/state",
        state_connection="rivet_state",
        schedule="0 */2 * * *",
        **kwargs,
    )


def test_a_source_without_a_config_gets_a_paused_dag_whose_one_task_writes_it(tmp_path: Path) -> None:
    dag = build(tmp_path)["rivet_shop_cdc"]
    assert [t.task_id for t in dag.tasks] == ["init"]
    assert getattr(dag, "is_paused_upon_creation", None) is True and dag.max_active_runs == 1
    task = dag.get_task("init")
    assert (task.config, task.state_dir, task.mode, task.retries) == (str(tmp_path / "shop.yaml"), "/srv/state/shop", "cdc", 0)
    assert task.init_args == ["--gcs-bucket", "b", "--bigquery-dataset", "rivet_shop"]
    assert task.env_from_connections == {
        "RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": "/etc/odbc.ini", "dsn": "shop"},
        "RIVET_STATE_URL": {"conn_id": "rivet_state", "database": "rivet_state_shop"},
    }


def test_with_a_config_the_same_dag_streams_loads_and_compacts_each_table(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    dag = build(tmp_path, odbc_ini=None, operator_kwargs={"cloud_credentials": ["gcp"]})["rivet_shop_cdc"]
    assert {t.task_id for t in dag.tasks} == {
        "run",
        "load.orders",
        "load.customers",
        "compact.orders",
        "compact.customers",
        "watcher",
    }
    run = dag.get_task("run")
    assert (run.export, run.config, run.state_dir, run.cloud_credentials) == (
        "shop_cdc",
        str(tmp_path / "shop.yaml"),
        "/srv/state/shop",
        ("gcp",),
    )
    assert run.env_from_connections["RIVET_SOURCE_URL"] == {"conn_id": "shop"}


def test_a_config_moved_from_cron_gets_the_source_under_the_variable_it_names(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_MYSQL_URL"))
    run = build(tmp_path)["rivet_shop_cdc"].get_task("run")
    assert run.env_from_connections == {
        "RIVET_MYSQL_URL": {"conn_id": "shop", "odbc_ini": "/etc/odbc.ini", "dsn": "shop"},
        "RIVET_STATE_URL": {"conn_id": "rivet_state", "database": "rivet_state_shop"},
    }


def test_batch_runs_and_loads_every_export(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(BATCH_CONFIG)
    dag = build(tmp_path, mode="batch")["rivet_shop_batch"]
    assert {t.task_id for t in dag.tasks} == {"apply.orders", "apply.customers", "load.orders", "load.customers", "watcher"}
    checked = build(tmp_path, mode="batch", preflight=True)["rivet_shop_batch"]
    check = checked.get_task("preflight")
    assert (check.mode, check.retries) == ("batch", 0)
    assert check.downstream_task_ids == {"apply.orders", "apply.customers", "watcher"}
    assert {t.task_id for t in checked.tasks if not t.upstream_task_ids} == {"preflight"}


def batch_tasks(tmp_path: Path, text: str) -> set[str]:
    (tmp_path / "shop.yaml").write_text(text)
    return {t.task_id for t in build(tmp_path, mode="batch")["rivet_shop_batch"].tasks}


BATCH_BASE_BUFFER = BATCH_CONFIG.replace("  dataset: shop\n", "  dataset: shop\n  layout: base_buffer\n")


def test_a_batch_export_whose_layout_is_base_buffer_merges_what_it_loads(tmp_path: Path) -> None:
    """`rivet init --mode incremental` with BigQuery writes this: the load appends to `<t>__changes`, only compact merges."""
    found = batch_tasks(tmp_path, BATCH_BASE_BUFFER)
    assert found == {"apply.orders", "load.orders", "compact.orders", "apply.customers", "load.customers", "watcher"}
    compact = build(tmp_path, mode="batch")["rivet_shop_batch"].get_task("compact.orders")
    assert (compact.export, compact.table, compact.upstream_task_ids) == ("orders", None, {"load.orders"})


@pytest.mark.parametrize("fixture", ["init_oracle_batch", "init_mysql_batch", "init_mssql_batch"])
def test_the_batch_config_rivet_init_writes_gets_a_compaction_per_export(tmp_path: Path, fixture: str) -> None:
    """The gate's real `rivet init` output (gate/tests/fixtures): incremental exports and `layout: base_buffer`."""
    text = (Path(__file__).parent.parent / "gate" / "tests" / "fixtures" / f"{fixture}.yaml").read_text()
    found = batch_tasks(tmp_path, text)
    applied = {t.removeprefix("apply.") for t in found if t.startswith("apply.")}
    assert applied and {t for t in found if t.startswith("compact.")} == {f"compact.{n}" for n in applied}


def test_a_batch_export_without_a_mode_is_full_and_never_compacts(tmp_path: Path) -> None:
    text = BATCH_BASE_BUFFER.replace("    mode: incremental\n", "").replace("    mode: full\n", "")
    assert batch_tasks(tmp_path, text) == {"apply.orders", "load.orders", "apply.customers", "load.customers", "watcher"}


def test_a_stream_with_a_backfill_and_no_layout_merges_what_it_loads(tmp_path: Path) -> None:
    """rivet resolves an unwritten layout of a `backfill:` stream on BigQuery to a base and a buffer (ADR-0034 D7)."""
    text = cdc_config(load="  target: bigquery\n  project: p\n  dataset: shop\n", stream="    table: orders\n")
    assert tasks(tmp_path, text) == {"run", "load.orders", "watcher"}
    assert tasks(tmp_path, text.replace("      checkpoint:", "      backfill: auto\n      checkpoint:")) == {
        "run",
        "load.orders",
        "compact.orders",
        "watcher",
    }


def test_the_layout_of_a_captured_table_decides_its_own_compaction(tmp_path: Path) -> None:
    text = cdc_config().replace("    cdc:\n", "    load:\n      tables:\n        customers: {layout: log_view}\n    cdc:\n")
    assert tasks(tmp_path, text) == {"run", "load.orders", "load.customers", "compact.orders", "watcher"}


def test_a_numeric_export_name_is_the_text_rivet_reads(tmp_path: Path) -> None:
    assert "run" in tasks(tmp_path, cdc_config().replace("name: shop_cdc", "name: 2024"))
    assert build(tmp_path)["rivet_shop_cdc"].get_task("run").export == "2024"
    assert batch_tasks(tmp_path, BATCH_CONFIG.replace("name: orders", "name: 0x10")) >= {"apply.0x10", "load.0x10"}


@pytest.mark.parametrize("sources", [["Shop"], ["shop-1"], ["shop", "shop"], "shop"])
def test_source_names_are_distinct_file_and_database_names(tmp_path: Path, sources: Any) -> None:
    with pytest.raises(ValueError):
        build_source_dags(sources, mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="st")


def test_the_builder_owns_each_source_s_connections_config_and_state(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"may not set \['env_from_connections'\]"):
        build(tmp_path, operator_kwargs={"env_from_connections": {}})


def cdc_config(load: str = LOAD, stream: str = "    tables: [orders, customers]\n") -> str:
    head, tail = CDC_CONFIG.format(env="RIVET_SOURCE_URL").split("load:\n" + LOAD)
    return head + (f"load:\n{load}" if load else "") + tail.replace("    tables: [orders, customers]\n", stream)


def tasks(tmp_path: Path, text: str) -> set[str]:
    (tmp_path / "shop.yaml").write_text(text)
    return {t.task_id for t in build(tmp_path)["rivet_shop_cdc"].tasks}


def test_a_stream_without_a_warehouse_only_runs(tmp_path: Path) -> None:
    assert tasks(tmp_path, cdc_config(load="")) == {"run", "watcher"}


def test_a_change_log_warehouse_loads_without_compacting(tmp_path: Path) -> None:
    clickhouse = "  target: clickhouse\n  database: shop\n"
    assert tasks(tmp_path, cdc_config(load=clickhouse)) == {"run", "load.orders", "load.customers", "watcher"}


def test_a_stream_of_one_table_named_by_table(tmp_path: Path) -> None:
    assert tasks(tmp_path, cdc_config(stream="    table: orders\n")) == {"run", "load.orders", "compact.orders", "watcher"}


@pytest.mark.parametrize(
    ("other", "shared"),
    [
        (CDC_CONFIG.format(env="X"), "bigquery p.shop"),
        (
            CDC_CONFIG.format(env="X").replace("dataset: shop", "dataset: other")
            + "    destination: {type: gcs, bucket: b, prefix: shop/cdc/}\n",
            "gs://b/shop/cdc/",
        ),
    ],
)
def test_a_config_writing_where_another_source_writes_is_refused(init: Init, other: str, shared: str) -> None:
    init.spec(yaml=CDC_CONFIG.format(env="RIVET_SOURCE_URL") + "    destination: {type: gcs, bucket: b, prefix: shop/cdc/}\n")
    init.config.parent.mkdir()
    (init.config.parent / "billing.yaml").write_text(other)
    out = init.run()
    assert isinstance(out, AirflowFailException) and f"writes to {shared}, as" in str(out) and "no config was written" in str(out)
    assert not init.config.exists()


def test_a_config_writing_its_own_places_is_written_beside_others(init: Init) -> None:
    init.config.parent.mkdir()
    (init.config.parent / "billing.yaml").write_text(CDC_CONFIG.format(env="X").replace("dataset: shop", "dataset: billing"))
    assert init.run()["written"] is True


def test_init_makes_the_source_s_state_folder_but_never_the_state_root(init: Init) -> None:
    assert init.run(state_dir=str(init.tmp / "absent" / "shop")).args[0].startswith(f"{init.tmp / 'absent'} does not exist")
    assert not (init.tmp / "absent").exists() and init.calls() == []


def test_init_with_storage_and_warehouse_connections_reads_no_config(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    lookup(monkeypatch, {"s3": connection("s3", "aws")})  # every task of the DAG gets them, init before any config
    out = init.run(connections=["s3"])
    assert out["written"] is True


def test_the_client_layout_connection_rivet_name_falls_back_to_the_data_source_name(
    odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_MYSQL_URL"))
    run = build(tmp_path, source_connection="rivet_{name}", odbc_ini=odbc_ini)["rivet_shop_cdc"].get_task("run")
    ref = run.env_from_connections["RIVET_MYSQL_URL"]
    assert ref == {"conn_id": "rivet_shop", "odbc_ini": odbc_ini, "dsn": "shop"}
    lookup(monkeypatch, {"rivet_shop": connection("rivet_shop", "mysql", schema="from_airflow")})
    assert run._database(database_ref(ref)).schema == "from_airflow"
    lookup(monkeypatch, {})
    assert run._database(database_ref(ref)).host == "db1.internal"  # [shop], not [rivet_shop]


def stale(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stat that says `shop.yaml` is there when it is not, as Docker Desktop's file cache answered for a deleted file;
    every other path (mutmut's own files among them) is asked for real."""
    for name in ("exists", "is_file"):
        real = getattr(Path, name)
        monkeypatch.setattr(Path, name, lambda self, real=real: self.name == "shop.yaml" or real(self))


def test_a_config_that_vanishes_after_a_stat_still_builds_the_init_dag(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stale(monkeypatch)
    assert [t.task_id for t in build(tmp_path)["rivet_shop_cdc"].tasks] == ["init"]


def test_init_writes_a_config_a_stale_stat_claims_is_there(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    stale(monkeypatch)
    assert init.run()["written"] is True


# --- each message and decision, word for word ---


@pytest.fixture
def logged(caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture) -> Any:
    """The task log so far: Airflow 2 logs through logging, Airflow 3 to stdout."""
    caplog.set_level("INFO")
    return lambda: caplog.text + capsys.readouterr().out


def said(text: str, message: str) -> bool:
    """`message` is one whole log line: `] message [airflow...` on Airflow 3, `... message` at a line's end on 2.10."""
    framed = re.compile(rf"\] {re.escape(message)} +\[")  # Airflow 3 pads the message to a column
    return any(framed.search(line) or line.endswith(f" {message}") for line in text.splitlines())


def refusal(call: Any) -> PreflightRefusal:
    with pytest.raises(PreflightRefusal) as exc:
        call()
    return exc.value


def write(tmp_path: Path, text: str) -> str:
    path = tmp_path / "odbc.ini"
    path.write_text(text)
    return str(path)


def test_odbc_refusals_carry_their_code_and_text(tmp_path: Path) -> None:
    path = tmp_path / "odbc.ini"
    path.write_bytes(b"[shop]\nDriver = MySQL\nServer = h\nPassword = caf\xe9\n")
    r = refusal(lambda: odbc_connection(str(path), "shop"))
    assert (r.code, str(r)) == (
        "RIVET_AIRFLOW_CONNECTION_UNSUPPORTED",
        f"[{r.code}] ODBC data source [shop] in {path} holds bytes that are not UTF-8, which the provider cannot read: "
        "save the file as UTF-8, or create an Airflow Connection `shop` instead",
    )
    path = write(tmp_path, "[shop]\nDriver = MySQL\nServer = h\n")
    path = write(tmp_path, "[shop]\nServer = h\n")
    r = refusal(lambda: odbc_connection(path, "shop"))
    assert str(r) == (
        f"[RIVET_AIRFLOW_CONNECTION_UNSUPPORTED] ODBC data source [shop] in {path} uses driver ``; rivet reads MySQL, "
        "PostgreSQL, SQL Server and Oracle data sources from odbc.ini: create an Airflow Connection `shop` instead"
    )
    path = write(tmp_path, "[shop]\nDriver = MySQL\nPort = x\n")
    r = refusal(lambda: odbc_connection(path, "shop"))
    assert (r.code, str(r).split("] ", 1)[1]) == (
        "RIVET_AIRFLOW_CONNECTION_UNSUPPORTED",
        f"ODBC data source [shop] in {path} has port `x`, which is no number",
    )


def test_odbc_reads_percent_signs_as_written(tmp_path: Path) -> None:
    path = write(tmp_path, "[shop]\nDriver = MySQL\nServer = h\nPassword = 50%off\nDatabase = d\n")
    conn = odbc_connection(path, "shop")
    assert (conn.conn_id, conn.host, conn.password, conn.schema) == ("shop", "h", "50%off", "d")


def test_odbc_reads_the_first_value_of_a_key_and_the_first_section_of_a_name_as_unixodbc_does(tmp_path: Path) -> None:
    """Measured with `isql -v` (unixODBC 2.3.14) on files of this shape: it connected to `first.invalid`, and to the
    default database although a later `[shop]` section set one."""
    path = write(tmp_path, "[shop]\nDriver = MySQL\nServer = first.invalid\nSERVER = second.invalid\nserver=third.invalid\n")
    assert odbc_connection(path, "shop").host == "first.invalid"
    path = write(tmp_path, "[shop]\nDriver = MySQL\nServer = h\n[Other]\nDatabase = x\n[SHOP]\nDatabase = d\nServer = h2\n")
    conn = odbc_connection(path, "shop")
    assert (conn.host, conn.schema) == ("h", None), "a later section of the same name is not read"
    path = write(tmp_path, "[other]\nServer = x\n[Shop]\nDriver = MySQL\nServer = h\n[shop]\nServer = h2\nDatabase = d\n")
    conn = odbc_connection(path, "SHOP")
    assert (conn.host, conn.schema) == ("h", None), "the first section of that name in any case"


def test_odbc_lines_are_read_as_unixodbc_reads_them(tmp_path: Path) -> None:
    """Each line shape measured with `isql -v` (unixODBC 2.3.14): `;` and `#` start comments, `:` is no delimiter,
    CRLF ends a line, a header's padding is trimmed, and once a section is open an indented or unclosed `[name` is a
    header too."""
    text = (
        "; a comment\r\n[shop] trailing words\r\nDriver = MySQL\r\n# Server = commented\r\n"
        "; Port = 1\r\n  Server = h\r\nDatabase : colon\r\nUID=u=v\r\nPWD =  spaced  \r\n"
    )
    path = tmp_path / "odbc.ini"
    path.write_bytes(text.encode())
    conn = odbc_connection(str(path), "shop")
    assert (conn.host, conn.port, conn.schema, conn.login, conn.password) == ("h", None, None, "u=v", "spaced")
    for header in ("  [shop]", "\t[ shop ]", "[shop", "[SHOP  "):
        path.write_bytes(f"[other]\nDriver = Oracle\n{header}\nDriver = MySQL\nServer = h\n".encode())
        assert odbc_connection(str(path), "shop").host == "h", header
    path.write_bytes(b"[other]\n  ; [shop]\nDriver = MySQL\nServer = h\n")
    assert odbc_connection(str(path), "shop") is None, "an indented comment is a comment"
    path.write_bytes(b"[shop]\nDriver = MySQL\n  [other]\nServer = h\n")
    assert odbc_connection(str(path), "shop").host is None, "an indented header ends the section"


def test_a_file_whose_first_line_of_substance_is_no_header_names_the_file(tmp_path: Path) -> None:
    """unixODBC answers "DSN not found" for every name in such a file, so the provider names the file instead of
    reporting a missing data source: a key first, an indented header first, an unclosed `[x` is a header and is not."""
    path = tmp_path / "odbc.ini"
    for unreadable in (b"Driver = MySQL\n[shop]\nServer = h\n", b"; c\n\n  [shop]\nServer = h\n", b"stray\n[shop]\n"):
        path.write_bytes(unreadable)
        assert "is not a readable odbc.ini: line" in str(refusal(lambda: odbc_connection(str(path), "shop")))
    path.write_bytes(b"# c\n; d\n\n  [shop]\nServer = h\n")
    refused = refusal(lambda: odbc_connection(str(path), "shop"))
    assert refused.code == "RIVET_AIRFLOW_CONNECTION_UNSUPPORTED"
    assert str(refused).removeprefix(f"[{refused.code}] ") == (
        f"{path} is not a readable odbc.ini: line 4 is neither a comment nor inside a [section], "
        "and unixODBC finds no data source in such a file"
    )
    path.write_bytes(b"# c\n; d\n[shop]\nDriver = MySQL\nServer = h\n")
    assert odbc_connection(str(path), "shop").host == "h", "a `#` or `;` comment may come first"
    path.write_bytes(b"[a\\udcffb]\nDriver = MySQL\nServer = h\n")
    assert odbc_connection(str(path), "a\udcffb").host == "h", "a lone surrogate in the name reads as its escape"
    assert odbc_connection(str(path), "c\udcffd") is None
    # Tolerated by unixODBC: a line with no `=`, an empty key and `[]` inside or between sections.
    path.write_bytes(b"; c\n[]\nstray\n[shop]\nno equals\n= v\nDriver = MySQL\nServer = h\n[x]\nstray\n")
    assert odbc_connection(str(path), "shop").host == "h"
    path.write_bytes(b"[o]\n[shop\nDriver = MySQL\nServer = h\n")
    assert odbc_connection(str(path), "shop").host == "h", "an unclosed header after a section opens one"


def test_a_byte_outside_the_chosen_section_is_no_reason_to_refuse_the_file(tmp_path: Path) -> None:
    """/etc/odbc.ini is shared: another data source's latin-1 byte, a comment's, or a key's must not stop this one."""
    path = tmp_path / "odbc.ini"
    path.write_bytes(b"; caf\xe9\n[other]\nPassword = caf\xe9\n[shop]\nDriver = MySQL\nServer = h\n; \xff\n[last]\nUID = \xe9\n")
    assert odbc_connection(str(path), "shop").host == "h"
    path.write_bytes(b"[shop]\nDriver = MySQL\nServer = h\xe9\n")
    assert "are not UTF-8" in str(refusal(lambda: odbc_connection(str(path), "shop")))
    path.write_bytes("[shop]\nDriver = MySQL\nServer = h\nPassword = pässwörd\n".encode())
    assert odbc_connection(str(path), "shop").password == "pässwörd"


def test_an_oracle_servername_with_an_ipv6_literal_reads_as_host_port_and_service(tmp_path: Path) -> None:
    def oracle(server: str) -> tuple[Any, ...]:
        path = write(tmp_path, f"[ora]\nDriver = Oracle\nServerName = {server}\n")
        conn = odbc_connection(path, "ora")
        return conn.host, conn.port, conn.schema

    assert oracle("[2001:db8::1]:1521/ORCLPDB1") == ("[2001:db8::1]", 1521, "ORCLPDB1")
    assert oracle("//[2001:db8::1]/ORCLPDB1") == ("[2001:db8::1]", None, "ORCLPDB1")
    assert oracle("db.internal:1522/ORCL") == ("db.internal", 1522, "ORCL"), "a name and port as before"
    for bad in ("2001:db8::1:1521/ORCL", "[2001:db8::1/ORCL", "[]:1521/ORCL", "[a]]/ORCL"):
        ini = write(tmp_path, f"[ora]\nDriver = Oracle\nServerName = {bad}\n")
        text = str(refusal(lambda ini=ini: odbc_connection(ini, "ora")))
        assert "which is no number" in text or "tnsnames.ora alias" in text, (bad, text)


def test_a_sql_server_with_an_ipv6_literal_and_no_port_reaches_rivet_with_the_default_port(tmp_path: Path) -> None:
    path = write(
        tmp_path, "[ms]\nDriver = ODBC Driver 18 for SQL Server\nServer = [2001:db8::1]\nUID = sa\nPWD = pw\nDatabase = d\n"
    )
    conn = odbc_connection(path, "ms")
    assert connection_url(conn) == "sqlserver://sa:pw@[2001:db8::1]:1433/d"
    path = write(tmp_path, "[ms]\nDriver = msodbcsql18\nServer = tcp:[2001:db8::1],1990\nUID = sa\nDatabase = d\n")
    assert connection_url(odbc_connection(path, "ms")) == "sqlserver://sa@[2001:db8::1]:1990/d"


def test_a_bad_reference_names_the_keys_it_takes() -> None:
    with pytest.raises(ValueError) as exc:
        database_ref({"conn_id": "pg", "db": "d"})
    assert str(exc.value) == (
        "an env_from_connections dict has `conn_id` and optionally ['database', 'dsn', 'odbc_ini', 'scheme']; got ['conn_id', 'db']"
    )


def test_with_database_reads_a_connection_without_every_field() -> None:
    bare = types.SimpleNamespace(conn_id="s", conn_type="postgres", host="h")
    moved = with_database(bare, "d")
    assert (moved.port, moved.login, moved.password, moved.schema, moved.extra_dejson) == (None, None, None, "d", {})


def test_the_missing_source_refusal_word_for_word(odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lookup(monkeypatch, {})
    head = "[RIVET_AIRFLOW_CONNECTION_MISSING] connection `nope` is not defined in the metadata database or any secrets backend this worker reads"
    op = init_operator(tmp_path)
    r = refusal(lambda: op._database({"conn_id": "nope", "odbc_ini": odbc_ini, "dsn": "nada"}))
    assert str(r) == f"{head}, and {odbc_ini} has no data source [nada]; create it, or correct the id the task names"
    r = refusal(lambda: op._database({"conn_id": "nope"}))
    assert str(r) == f"{head}; create it, or correct the id the task names"


def test_an_unreadable_odbc_ini_is_refused_with_a_remedy_that_works_without_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup(monkeypatch, {})
    head = "[RIVET_AIRFLOW_CONNECTION_MISSING] connection `rivet_shop` is not defined in the metadata database or any secrets backend this worker reads"
    tail = "; create it, put a readable odbc.ini there, or correct the id the task names"
    op = init_operator(tmp_path)
    absent = str(tmp_path / "absent.ini")
    r = refusal(lambda: op._database({"conn_id": "rivet_shop", "odbc_ini": absent, "dsn": "shop"}))
    assert str(r) == f"{head}, and {absent} does not exist on this worker{tail}"
    r = refusal(lambda: op._database({"conn_id": "rivet_shop", "odbc_ini": str(tmp_path), "dsn": "shop"}))
    assert str(r) == f"{head}, and {tmp_path} cannot be read (Is a directory){tail}"


def test_a_data_source_password_is_masked_before_the_task_logs_anything(
    odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup(monkeypatch, {})
    masked: list[str] = []
    monkeypatch.setattr("airflow_provider_rivet.operators.base.mask_secret", masked.append)
    conn = init_operator(tmp_path)._database({"conn_id": "rivet_shop", "odbc_ini": odbc_ini, "dsn": "shop"})
    assert masked == [conn.password] and conn.password, "the file's password, which Airflow never loaded"
    masked.clear()
    lookup(
        monkeypatch,
        {
            "rivet_shop": types.SimpleNamespace(
                conn_type="postgres", login=None, password="pw", host="h", port=None, schema="d", extra_dejson={}
            )
        },
    )
    init_operator(tmp_path)._database({"conn_id": "rivet_shop", "odbc_ini": odbc_ini, "dsn": "shop"})
    assert masked == [], "an Airflow Connection is masked by Airflow when it loads"


def test_the_data_source_log_line_word_for_word(
    odbc_ini: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, logged: Any
) -> None:
    lookup(monkeypatch, {})
    init_operator(tmp_path)._database({"conn_id": "rivet_shop", "odbc_ini": odbc_ini, "dsn": "shop"})
    assert said(logged(), f"database `rivet_shop`: no such Connection, ODBC data source [shop] in {odbc_ini}")


@pytest.mark.parametrize("owned", ["--source", "--source-env", "--source-file", "-o", "--output", "--mode"])
def test_every_flag_the_operator_owns_is_refused(tmp_path: Path, owned: str) -> None:
    with pytest.raises(ValueError) as exc:
        init_operator(tmp_path, init_args=["--tls", "disable", owned, "x"])
    assert str(exc.value) == f"init_args may not set ['{owned}']: the operator sets the source, the output and the CDC mode"


def test_init_takes_cdc_or_batch(tmp_path: Path) -> None:
    with pytest.raises(ValueError) as exc:
        RivetInitOperator(task_id="i", mode="CDC", source_env="S", config="c", env_from_connections={"S": "s"})
    assert str(exc.value) == "`mode` is 'cdc' or 'batch'"
    assert (
        RivetInitOperator(task_id="i", mode="batch", source_env="S", config="c", env_from_connections={"S": "s"}).mode == "batch"
    )


def test_batch_init_asks_rivet_for_no_mode_and_runs_where_it_writes(init: Init) -> None:
    op = init_operator(init.tmp)
    op.mode = "batch"
    out = op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})
    work = str(init.tmp / "state" / "shop" / ".init")
    first, second = init.calls()
    assert "--mode" not in first["argv"] and first["cwd"] == work == second["cwd"]
    assert out == {
        "config": str(init.config),
        "written": True,
        "exports": [
            {"name": "shop_orders", "mode": "full", "tables": ["orders"]},
            {"name": "shop_cdc", "mode": "cdc", "tables": ["orders", "customers"]},
        ],
    }


def test_init_logs_rivet_s_lines_and_what_it_wrote_word_for_word(init: Init, logged: Any) -> None:
    init.run()
    text = logged()
    assert said(text, "wrote config, 100% %s of it")  # a line is logged as text, never as a format
    lines = [line.split(" [airflow.task")[0].rstrip() for line in text.splitlines()]  # Airflow 3 appends the logger
    assert any(line.endswith("export shop_orders (full): orders") for line in lines)
    assert any(line.endswith("export shop_cdc (cdc): orders, customers") for line in lines)
    assert said(text, f"{init.config} written; the next DAG parse replaces this task with the rivet tasks it describes")


def test_init_names_the_failing_command(init: Init) -> None:
    init.spec(check_exit=5)
    assert str(init.run()) == "`rivet check` exited 5; its output is above, and no config was written"


def test_init_makes_a_config_folder_two_levels_deep(init: Init) -> None:
    op = init_operator(init.tmp)
    op.config = str(init.tmp / "a" / "b" / "shop.yaml")
    assert op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})["written"] is True


def test_the_existing_config_log_line_word_for_word(init: Init, logged: Any) -> None:
    init.config.parent.mkdir()
    init.config.write_text("x: 1\n")
    init.run()
    assert said(
        logged(),
        f"{init.config} exists: the next DAG parse builds this DAG's rivet tasks from it. If this task keeps running "
        "instead, the scheduler does not see this file: put the config folder where both read it",
    )


def test_a_config_written_meanwhile_is_logged_and_its_places_are_not_another_source_s(
    init: Init, monkeypatch: pytest.MonkeyPatch, logged: Any
) -> None:
    real = RivetInitOperator._rivet

    def racing(self: RivetInitOperator, binary: str, argv: list[str], env: Any, cwd: Path) -> None:
        real(self, binary, argv, env, cwd)
        if argv[0] == "check":
            init.config.parent.mkdir(exist_ok=True)
            init.config.write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))  # the same places: the same source

    monkeypatch.setattr(RivetInitOperator, "_rivet", racing)
    assert init.run() == {"config": str(init.config), "written": False}
    text = logged()
    assert said(text, f"{init.config} was written meanwhile; it is kept")
    assert not said(text, f"{init.config} written; the next DAG parse replaces this task with the rivet tasks it describes")


def test_an_unreadable_neighbour_is_skipped_and_the_next_one_still_checked(init: Init) -> None:
    init.config.parent.mkdir()
    (init.config.parent / "a_broken.yaml").write_bytes(b"\xff\xfe")
    (init.config.parent / "billing.yaml").write_text(CDC_CONFIG.format(env="X"))
    out = init.run()
    assert str(out) == (
        f"the config `rivet init` wrote for shop.yaml writes to bigquery p.shop, as {init.config.parent / 'billing.yaml'} "
        "does; give each source its own place in init_args (`--gcs-bucket`/`--s3-bucket`, `--bigquery-dataset shop`, "
        "`--clickhouse-database shop`); no config was written"
    )


def test_places_read_every_warehouse_name_and_a_bucket_root() -> None:
    from airflow_provider_rivet.operators import places

    doc = {
        "load": {"target": "snowflake", "database": "DB", "schema": "S"},
        "exports": [{"destination": {"type": "s3", "bucket": "b"}}, {"destination": {"type": "local", "path": "/x"}}],
    }
    assert places(doc) == {"s3://b/", "snowflake DB.S"}


class Server(FakeServer):
    """A server that, as PostgreSQL, refuses CREATE DATABASE inside a transaction."""

    def connect(self, dsn: str) -> Any:
        self.dsn.append(dsn)
        conn = types.SimpleNamespace(close=lambda: None, autocommit=False)
        conn.cursor = lambda: Cursor(self, conn)
        return conn


class Cursor(FakeCursor):
    def __init__(self, server: FakeServer, conn: Any) -> None:
        super().__init__(server)
        self.conn = conn

    def execute(self, sql: str, args: tuple = ()) -> None:
        if sql.startswith("CREATE") and self.conn.autocommit is not True:
            raise RuntimeError("CREATE DATABASE cannot run inside a transaction block")
        super().execute(sql, args)


def state_refs(init: Init, database: str) -> dict:
    return {
        "RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(init.tmp / "odbc.ini")},
        "RIVET_STATE_URL": {"conn_id": "rivet_state", "database": database},
    }


def test_the_state_database_sql_word_for_word(init: Init, monkeypatch: pytest.MonkeyPatch, logged: Any) -> None:
    server = Server()
    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=server.connect))
    lookup(monkeypatch, {"rivet_state": connection("rivet_state", "postgres", schema="admin")})
    init.run(env_from_connections=state_refs(init, 'we"ird'))
    assert server.dsn == ["postgresql://u:pw@rivet_state.host/admin"]
    assert server.sql == [("SELECT 1 FROM pg_database WHERE datname = %s", ('we"ird',)), ('CREATE DATABASE "we""ird"', ())]
    assert said(logged(), 'state database `we"ird` created on rivet_state.host:5432 (Connection `rivet_state`)')


def test_without_psycopg2_the_state_database_is_refused(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg2", None)
    lookup(monkeypatch, {"rivet_state": connection("rivet_state", "postgres")})
    out = init.run(env_from_connections=state_refs(init, "rivet_state_shop"))
    assert str(out) == "[RIVET_AIRFLOW_STATE_DATABASE] creating state database `rivet_state_shop` needs psycopg2 on the worker"


@pytest.mark.parametrize("stage", ["connect", "create", "silent"])
def test_a_state_server_the_package_cannot_use_is_a_coded_refusal_with_the_password_masked(
    init: Init, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    """#150: a driver error at connect or at CREATE DATABASE is `STATE_DATABASE` with its text, and no password in it."""

    class Denied:
        def __enter__(self) -> Denied:
            return self

        def __exit__(self, *exc: Any) -> None:
            return None

        def execute(self, sql: str, args: tuple = ()) -> None:
            if sql.startswith("CREATE"):
                raise RuntimeError("permission denied to create database")

        def fetchone(self) -> None:
            return None

    def refuse(dsn: str) -> Any:
        if stage == "connect":
            raise RuntimeError(f"could not connect using {dsn}: connection refused")
        if stage == "silent":
            raise RuntimeError("")
        return types.SimpleNamespace(cursor=lambda: Denied(), close=lambda: None, autocommit=False)

    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=refuse))
    state = connection("rivet_state", "postgres")
    state.password = "a-long-state-secret"
    lookup(monkeypatch, {"rivet_state": state})
    out = init.run(env_from_connections=state_refs(init, "rivet_state_shop"))
    text = str(out)
    assert text.startswith(
        "[RIVET_AIRFLOW_STATE_DATABASE] creating state database `rivet_state_shop` on rivet_state.host failed: "
    )
    assert "a-long-state-secret" not in text, "the state server's password reached the refusal"
    expected = {
        "create": "RuntimeError: permission denied to create database",
        "connect": "RuntimeError: could not connect using ",
        "silent": "RuntimeError: RuntimeError",
    }[stage]
    assert text.split(" failed: ", 1)[1].startswith(expected)
    assert stage != "connect" or text.endswith(": connection refused")
    assert init.calls() == [], "no rivet process starts after a refused state database"


# --- the builder's decisions ---


def test_builder_refusals_word_for_word(tmp_path: Path) -> None:
    def message(**kwargs: Any) -> str:
        args = {"sources": ["shop"], "mode": "cdc", "config_dir": str(tmp_path), "state_root": "/s", "state_connection": "st"}
        with pytest.raises(ValueError) as exc:
            build_source_dags(**{**args, **kwargs})
        return str(exc.value)

    assert message(sources=["Shop", "ok"]) == "source names are distinct and of [a-z0-9_]: ['Shop']"
    assert message(sources=["a", "a"]) == "source names are distinct and of [a-z0-9_]: ['a']"
    assert message(sources="shop") == "`sources` is a list of names, not a string: write sources=['shop']"
    assert message(mode="CDC") == "`mode` is 'cdc' or 'batch'"
    for key in ("config", "state_dir"):
        assert message(operator_kwargs={key: "x"}) == f"operator_kwargs may not set ['{key}']: each source's DAG sets them"
    assert message(operator_kwargs={"trigger_rule": "all_done"}).startswith("operator_kwargs may not set `trigger_rule`")


def test_every_source_is_built_whichever_has_a_config(tmp_path: Path) -> None:
    (tmp_path / "zeta.yaml").write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    dags = build_source_dags(["alpha", "zeta"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="st")
    assert {d: [t.task_id for t in dag.tasks][:1] for d, dag in dags.items()} == {
        "rivet_alpha_cdc": ["init"],
        "rivet_zeta_cdc": ["run"],
    }
    assert sorted(dags["rivet_alpha_cdc"].tags) == ["cdc", "init", "rivet"]


def test_a_config_naming_no_url_env_gets_the_source_under_rivet_source_url(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace("  url_env: RIVET_SOURCE_URL\n", ""))
    assert set(build(tmp_path)["rivet_shop_cdc"].get_task("run").env_from_connections) == {"RIVET_SOURCE_URL", "RIVET_STATE_URL"}


def test_a_config_naming_a_secret_url_reads_no_source_connection(tmp_path: Path) -> None:
    # rivet reads the URL from Secret Manager (`url_secret`): the source Connection of the DAG is not read, so it is not required
    (tmp_path / "shop.yaml").write_text(
        CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace(
            "  url_env: RIVET_SOURCE_URL\n", "  url_secret: projects/p/secrets/shop-url\n"
        )
    )
    assert set(build(tmp_path)["rivet_shop_cdc"].get_task("run").env_from_connections) == {"RIVET_STATE_URL"}


def test_a_stream_naming_no_table_without_a_warehouse_only_runs(tmp_path: Path) -> None:
    assert tasks(tmp_path, cdc_config(load="", stream="")) == {"run", "watcher"}


def test_batch_loads_only_with_a_warehouse(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(BATCH_CONFIG.replace("load:\n  target: bigquery\n  project: p\n  dataset: shop\n", ""))
    assert {t.task_id for t in build(tmp_path, mode="batch")["rivet_shop_batch"].tasks} == {
        "apply.orders",
        "apply.customers",
        "watcher",
    }


GCS_DEST = "    destination: {type: gcs, bucket: b, prefix: shop/cdc/}\n"


def test_every_shared_place_is_named(init: Init) -> None:
    init.spec(yaml=CDC_CONFIG.format(env="RIVET_SOURCE_URL") + GCS_DEST)
    init.config.parent.mkdir()
    (init.config.parent / "billing.yaml").write_text(CDC_CONFIG.format(env="X") + GCS_DEST)
    assert "writes to bigquery p.shop, gs://b/shop/cdc/, as" in str(init.run())


def test_a_missing_binary_is_refused_with_the_payload_every_task_pushes(init: Init) -> None:
    ti = FakeTI(task_id="init")
    op = init_operator(init.tmp, rivet_bin="rivet-nowhere")
    with pytest.raises(AirflowFailException, match=r"^\[RIVET_AIRFLOW_BINARY_MISSING\] no rivet binary `rivet-nowhere`"):
        op.execute({"ti": ti, "run_id": "r"})
    assert ti.store[("init", "return_value")] == {
        "command": "init",
        "decision": "fail",
        "preflight_refusal": "RIVET_AIRFLOW_BINARY_MISSING",
        "units": [],
    }
    assert init.calls() == []


def test_the_packaged_binary_is_found_off_the_path(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("airflow_provider_rivet.preflight._packaged_rivet", lambda: str(init.tmp / "bin" / "rivet"))
    op = init_operator(init.tmp, rivet_bin="rivet", env_passthrough=())
    monkeypatch.setenv("PATH", "/nonexistent")
    assert op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})["written"] is True


def test_a_stop_before_a_step_starts_none_and_is_retried(init: Init) -> None:
    ti = FakeTI(task_id="init")
    op = init_operator(init.tmp)
    op.on_kill()
    with pytest.raises(Exception) as exc:
        op.execute({"ti": ti, "run_id": "r"})
    assert type(exc.value).__name__ == "AirflowException"
    assert ti.store[("init", "return_value")] == {"command": "init", "decision": "retry", "stopped_before": "init", "units": []}
    assert init.calls() == [] and not init.config.exists()


def test_a_stop_reaches_the_running_rivet(init: Init) -> None:
    import threading
    import time

    init.spec(sleep=60)
    op = init_operator(init.tmp)
    threading.Timer(1.0, op.on_kill).start()
    started = time.monotonic()
    with pytest.raises(AirflowFailException, match="`rivet init` was killed by signal 15"):
        op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})
    assert time.monotonic() - started < 20 and not init.config.exists()


def test_rivet_s_stderr_and_bytes_that_are_not_utf8_reach_the_log(init: Init, logged: Any) -> None:
    init.spec(raw=True, init_exit=5)
    init.run()
    text = logged()
    assert said(text, "caf\ufffd table") and said(text, "error: cannot connect")
    assert sorted(p.name for p in (init.tmp / "state" / "shop" / ".init").glob("*.log")) == ["init.log"]


def test_a_successful_init_leaves_no_log_or_draft_in_its_work_folder(init: Init) -> None:
    """Issue #151 review F6: `.init` kept `check.log` and `init.log` forever after a success."""
    assert init.run()["written"] is True
    assert list((init.tmp / "state" / "shop" / ".init").iterdir()) == []


def test_an_init_whose_config_was_written_meanwhile_leaves_no_log_either(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    real = RivetInitOperator._rivet

    def racing(self: RivetInitOperator, binary: str, argv: list[str], env: Any, cwd: Path) -> None:
        real(self, binary, argv, env, cwd)
        if argv[0] == "check":
            init.config.parent.mkdir(exist_ok=True)
            init.config.write_text("# written by another try\n")

    monkeypatch.setattr(RivetInitOperator, "_rivet", racing)
    assert init.run() == {"config": str(init.config), "written": False}
    assert list((init.tmp / "state" / "shop" / ".init").iterdir()) == []


def test_a_failed_check_keeps_both_logs_as_evidence(init: Init) -> None:
    init.spec(check_exit=5)
    assert isinstance(init.run(), AirflowFailException)
    assert sorted(p.name for p in (init.tmp / "state" / "shop" / ".init").iterdir()) == ["check.log", "init.log"]


def test_a_key_file_connection_gets_the_task_s_private_folder(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    gcp = connection("gcp", "google_cloud_platform", extra={"keyfile_dict": {"type": "service_account"}})
    lookup(monkeypatch, {"gcp": gcp})
    assert init.run(connections=["gcp"])["written"] is True


def test_a_stop_is_told_in_its_own_words_and_a_later_on_kill_finds_no_process(init: Init) -> None:
    op = init_operator(init.tmp)
    assert op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})["written"] is True
    op.on_kill()  # after the task: no process is held, nothing to signal
    init.config.unlink()
    with pytest.raises(Exception) as exc:
        op.execute({"ti": FakeTI(task_id="init"), "run_id": "r"})
    assert str(exc.value) == "the task was stopped before rivet init started; rivet init was not run"


def test_another_source_sharing_a_place_is_found_beside_a_config_written_meanwhile(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = RivetInitOperator._rivet

    def racing(self: RivetInitOperator, binary: str, argv: list[str], env: Any, cwd: Path) -> None:
        real(self, binary, argv, env, cwd)
        if argv[0] == "check":
            init.config.write_text("x: 1\n")  # this source's own, written by another try

    init.config.parent.mkdir()
    (init.config.parent / "zeta.yaml").write_text(CDC_CONFIG.format(env="X"))  # sorted after shop.yaml
    monkeypatch.setattr(RivetInitOperator, "_rivet", racing)
    assert "writes to bigquery p.shop, as" in str(init.run())


def test_resolve_database_takes_any_lookup(odbc_ini: str) -> None:
    from airflow_provider_rivet.connections import resolve_database

    found = {"shop": connection("shop", "mysql", schema="a")}
    assert resolve_database({"conn_id": "shop", "database": "b"}, found.get)[0].schema == "b"
    conn, dsn = resolve_database({"conn_id": "rivet_shop", "odbc_ini": odbc_ini, "dsn": "shop"}, {}.get)
    assert (conn.host, dsn) == ("db1.internal", "shop")
    assert resolve_database({"conn_id": "shop", "odbc_ini": odbc_ini}, found.get)[1] is None  # the Connection: no data source
    with pytest.raises(PreflightRefusal, match=r"connection `x` is not defined .*reads; create it"):
        resolve_database({"conn_id": "x"}, {}.get)


PER_TABLE_STREAMS = """\
source:
  type: mssql
  url_env: RIVET_SOURCE_URL
load:
  target: bigquery
  project: p
  dataset: shop
  layout: base_buffer
exports:
  - name: dbo_orders
    table: dbo.orders
    mode: cdc
  - name: dbo_users
    table: dbo.users
    mode: cdc
  - name: users_recipe
    table: dbo.users
    mode: full
"""


def test_a_stream_per_table_gets_a_group_per_stream(tmp_path: Path) -> None:
    """rivet init on SQL Server, Oracle, MongoDB and PostgreSQL outside `public`: one CDC export per table."""
    (tmp_path / "shop.yaml").write_text(PER_TABLE_STREAMS)
    dag = build(tmp_path)["rivet_shop_cdc"]
    assert {t.task_id for t in dag.tasks} == {
        "dbo_orders.run",
        "dbo_orders.load.dbo_orders",
        "dbo_orders.compact.dbo_orders",
        "dbo_users.run",
        "dbo_users.load.dbo_users",
        "dbo_users.compact.dbo_users",
        "watcher",
    }
    run, load = dag.get_task("dbo_users.run"), dag.get_task("dbo_users.load.dbo_users")
    # `rivet load --table` takes the warehouse name: init's `dbo.users` folded (rivet 0.32.2: RIVET_CLI_TABLE_UNKNOWN)
    assert (run.export, load.export, load.table) == ("dbo_users", "dbo_users", "dbo_users")
    assert load.upstream_task_ids == {"dbo_users.run"}
    assert dag.get_task("dbo_users.compact.dbo_users").upstream_task_ids == {"dbo_users.load.dbo_users"}
    assert run.trigger_rule == "all_success" and run.env_from_connections["RIVET_SOURCE_URL"]["conn_id"] == "shop"


@pytest.mark.parametrize(
    ("section", "expected"),
    [
        (
            "Driver = ODBC Driver 18 for SQL Server\nServer = tcp:ms1,14330\nDatabase = shop\nUID = sa\nPWD = p\n",
            ("mssql", "ms1", 14330, "shop", "sqlserver://sa:p@ms1:14330/shop"),
        ),
        (
            "Driver = /usr/lib/libtdsodbc.so\nServer = ms1\nPort = 1433\nDatabase = shop\nUID = u\nPWD = p\n",
            ("mssql", "ms1", 1433, "shop", "sqlserver://u:p@ms1:1433/shop"),
        ),
        (
            "Driver = Oracle 21 ODBC driver\nServerName = //ora1:1521/FREEPDB1\nUserID = rivet\nPassword = p\n",
            ("oracle", "ora1", 1521, "FREEPDB1", "oracle://rivet:p@ora1:1521/FREEPDB1"),
        ),
        (
            "Driver = /opt/oracle/libsqora.so.21.1\nServerName = ora1/ORCL\nUserID = rivet\nPassword = p\n",
            ("oracle", "ora1", None, "ORCL", "oracle://rivet:p@ora1/ORCL"),
        ),
    ],
    ids=["msodbc", "freetds", "oracle-ezconnect", "oracle-no-port"],
)
def test_sql_server_and_oracle_data_sources_read_as_connections(tmp_path: Path, section: str, expected: tuple) -> None:
    from airflow_provider_rivet.connections import connection_url

    conn = odbc_connection(write(tmp_path, f"[src]\n{section}"), "src")
    assert (conn.conn_type, conn.host, conn.port, conn.schema, connection_url(conn)) == expected


@pytest.mark.parametrize(
    ("section", "why"),
    [
        (
            "Driver = ODBC Driver 18 for SQL Server\nServer = ms1\nTrusted_Connection = yes\n",
            "signs in with Windows or Entra ID; rivet signs in with a SQL login: set UID and PWD",
        ),
        (
            "Driver = ODBC Driver 18 for SQL Server\nServer = ms1\nAuthentication = ActiveDirectoryPassword\n",
            "signs in with Windows or Entra ID; rivet signs in with a SQL login: set UID and PWD",
        ),
        (
            "Driver = ODBC Driver 18 for SQL Server\nServer = ms1\\SQLEXPRESS\n",
            "names the instance `ms1\\SQLEXPRESS`; give the instance's TCP port: Server = host,port",
        ),
        (
            "Driver = Oracle 21 ODBC driver\nServerName = PRODDB\n",
            "names `PRODDB`, a tnsnames.ora alias; write ServerName = host:port/service, or create an Airflow Connection",
        ),
        (
            "Driver = MongoDB ODBC 1.4.2 Unicode Driver\nServer = m1\n",
            "uses driver `MongoDB ODBC 1.4.2 Unicode Driver`; MongoDB's ODBC driver reads through the BI Connector's MySQL "
            "protocol, not the database rivet reads: create an Airflow Connection `src` instead",
        ),
        (
            "Driver = Snowflake\nServer = s\n",
            "uses driver `Snowflake`; rivet reads MySQL, PostgreSQL, SQL Server and Oracle data sources from odbc.ini: "
            "create an Airflow Connection `src` instead",
        ),
    ],
    ids=["trusted", "entra", "named-instance", "tns-alias", "mongodb", "other"],
)
def test_what_a_data_source_cannot_give_rivet_is_refused(tmp_path: Path, section: str, why: str) -> None:
    path = write(tmp_path, f"[src]\n{section}")
    r = refusal(lambda: odbc_connection(path, "src"))
    assert str(r) == f"[RIVET_AIRFLOW_CONNECTION_UNSUPPORTED] ODBC data source [src] in {path} {why}"


def test_a_batch_dag_may_choose_init_s_mode_but_not_cdc(tmp_path: Path) -> None:
    op = init_operator(tmp_path, mode="batch", init_args=["--mode", "incremental"])
    assert op.init_args == ["--mode", "incremental"]
    with pytest.raises(ValueError) as exc:
        init_operator(tmp_path, mode="batch", init_args=["--mode", "cdc"])
    assert str(exc.value) == "init_args may not ask for `--mode cdc` in a batch DAG: use mode='cdc'"
    with pytest.raises(ValueError, match=r"may not set \['--mode'\]"):
        init_operator(tmp_path, mode="cdc", init_args=["--mode", "incremental"])


@pytest.mark.parametrize("trusted", ["true", "Yes", "1"])
def test_every_spelling_of_windows_sign_in_is_refused(tmp_path: Path, trusted: str) -> None:
    path = write(tmp_path, f"[src]\nDriver = ODBC Driver 18 for SQL Server\nServer = ms1\nTrusted_Connection = {trusted}\n")
    assert "signs in with Windows or Entra ID" in str(refusal(lambda: odbc_connection(path, "src")))


def test_a_sql_server_data_source_without_a_server_has_no_host(tmp_path: Path) -> None:
    from airflow_provider_rivet.connections import connection_url

    conn = odbc_connection(write(tmp_path, "[src]\nDriver = ODBC Driver 18 for SQL Server\nUID = u\n"), "src")
    assert conn.host is None
    assert "has no host" in str(refusal(lambda: connection_url(conn)))


def test_an_oracle_data_source_without_a_server_name_is_refused(tmp_path: Path) -> None:
    path = write(tmp_path, "[src]\nDriver = Oracle 21 ODBC driver\nUserID = u\n")
    assert str(refusal(lambda: odbc_connection(path, "src"))) == (
        f"[RIVET_AIRFLOW_CONNECTION_UNSUPPORTED] ODBC data source [src] in {path} has no ServerName: write ServerName = "
        "host:port/service"
    )


def test_init_takes_only_its_own_parameters_and_the_builder_keeps_the_rest_for_the_rivet_tasks(tmp_path: Path) -> None:
    """RivetInitOperator is no RivetBaseOperator: a lock, extra_args or a crash budget would mean nothing to it."""
    from airflow_provider_rivet.dags import RUN_ONLY
    from airflow_provider_rivet.operators import RivetBaseOperator

    assert not issubclass(RivetInitOperator, RivetBaseOperator)
    assert {"lock_wait", "extra_args", "crashed_retries", "export", "table", "deployment"} <= RUN_ONLY
    assert not RUN_ONLY & {"env", "env_from_connections", "connections", "cloud_credentials", "rivet_bin", "config"}
    with pytest.raises(Exception, match="lock_wait"):
        init_operator(tmp_path, lock_wait=5)
    run_kwargs = {"lock_wait": 5, "extra_args": ["-p", "day=1"], "cloud_credentials": ["gcp"]}
    init = build(tmp_path, operator_kwargs=run_kwargs)["rivet_shop_cdc"].get_task("init")
    assert init.cloud_credentials == ("gcp",)
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    run = build(tmp_path, operator_kwargs=run_kwargs)["rivet_shop_cdc"].get_task("run")
    assert (run.lock_wait, run.extra_args) == (5, ["-p", "day=1"])


def test_a_config_or_state_dir_key_of_the_dag_kwargs_still_overrides_the_tasks_and_is_not_a_dag_argument(tmp_path: Path) -> None:
    """Pins the old behaviour: such a key reaches the tasks, never the DAG."""
    dags = build_source_dags(
        ["shop"],
        mode="cdc",
        config_dir=str(tmp_path),
        state_root="/st",
        state_connection="pg",
        config="/c/x.yaml",
        state_dir="/s/y",
    )
    task = dags["rivet_shop_cdc"].get_task("init")
    assert (task.config, task.state_dir) == ("/c/x.yaml", "/s/y")


def test_include_and_exclude_are_lists_of_names_and_reach_init_and_preflight_as_flags(tmp_path: Path) -> None:
    """The init DAG's `init` and `preflight` tasks get the same init_args and globs; the config DAG's preflight gets the globs."""
    for field in ("include", "exclude"):
        with pytest.raises(ValueError, match=f"`{field}` is a list of names"):
            build(tmp_path, **{field: "orders"})
    dag = build(tmp_path, preflight=True, include=["a*"], exclude=["b*"])["rivet_shop_cdc"]
    init, check = dag.get_task("init"), dag.get_task("preflight")
    assert init.init_args[-4:] == ["--include", "a*", "--exclude", "b*"]
    assert (init.source_env, check.source_env) == ("RIVET_SOURCE_URL", "RIVET_SOURCE_URL")
    assert check.init_args == init.init_args
    assert (check.config, check.state_dir) == (init.config, init.state_dir) == (str(tmp_path / "shop.yaml"), "/srv/state/shop")
    (tmp_path / "shop.yaml").write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    check = build(tmp_path, preflight=True, include=["a*"], exclude=["b*"])["rivet_shop_cdc"].get_task("preflight")
    assert (check.include, check.exclude) == (["a*"], ["b*"])
    assert (check.config, check.state_dir, check.source_env, check.init_args) == (
        str(tmp_path / "shop.yaml"),
        "/srv/state/shop",
        None,
        [],
    )


def test_a_batch_dag_built_from_a_config_gets_the_dag_arguments_of_its_source(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(BATCH_CONFIG)
    dag = build(tmp_path, mode="batch", tags=["x"])["rivet_shop_batch"]
    assert dag.is_paused_upon_creation is True
    assert "x" in dag.tags
def clickhouse_login_connection(monkeypatch: pytest.MonkeyPatch, login: str | None = "rivet") -> None:
    ch = connection("rivet_ch", "clickhouse")
    ch.login = login
    lookup(monkeypatch, {"rivet_ch": ch, "shop": connection("shop", "mysql")})


def test_init_gives_rivet_the_login_of_the_clickhouse_connection_instead_of_default(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    clickhouse_login_connection(monkeypatch)
    args = ["--clickhouse-url", "http://ch:8123", "--clickhouse-database", "shop", "--tls", "disable"]
    init.run(init_args=args, connections=["rivet_ch"])
    argv = init.calls()[0]["argv"]
    assert argv[-2:] == ["--clickhouse-user", "rivet"] and argv[-2 - len(args) : -2] == args


@pytest.mark.parametrize(
    ("args", "connections", "login"),
    [
        (["--clickhouse-url", "http://ch:8123", "--clickhouse-user", "mine"], ["rivet_ch"], "rivet"),
        (["--clickhouse-url=http://ch:8123", "--clickhouse-user=mine"], ["rivet_ch"], "rivet"),
        (["--tls", "disable"], ["rivet_ch"], "rivet"),
        (["--clickhouse-url", "http://ch:8123"], [], "rivet"),
        (["--clickhouse-url", "http://ch:8123"], ["rivet_ch"], None),
    ],
)
def test_init_adds_no_clickhouse_user_when_the_args_name_one_name_no_clickhouse_or_the_connection_has_no_login(
    init: Init, monkeypatch: pytest.MonkeyPatch, args: list[str], connections: list[str], login: str | None
) -> None:
    clickhouse_login_connection(monkeypatch, login)
    init.run(init_args=args, connections=connections)
    argv = init.calls()[0]["argv"]
    assert [a for a in argv if a.startswith("--clickhouse-user")] == [a for a in args if a.startswith("--clickhouse-user")]


def test_init_gives_rivet_the_clickhouse_login_when_the_url_is_written_with_an_equals_sign(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    clickhouse_login_connection(monkeypatch)
    init.run(init_args=["--clickhouse-url=http://ch:8123"], connections=["rivet_ch"])
    assert init.calls()[0]["argv"][-2:] == ["--clickhouse-user", "rivet"]


def test_init_says_in_the_task_log_which_connection_the_clickhouse_login_came_from(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    said: list[tuple[Any, ...]] = []

    class Log:
        def __getattr__(self, level: str) -> Any:
            return lambda *args: said.append(args)

    monkeypatch.setattr(RivetInitOperator, "log", Log())
    clickhouse_login_connection(monkeypatch, "ch_login_x")
    init.run(init_args=["--clickhouse-url", "http://ch:8123"], connections=["rivet_ch"])
    [line] = [args for args in said if "ch_login_x" in args]
    assert "rivet_ch" in line
