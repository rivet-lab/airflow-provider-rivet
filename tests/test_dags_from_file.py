"""build_dags_from_file: one DAG per source of a sources file; the drift check of a config against it; the init's
config-folder check; the state database a moved stream would open empty."""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from conftest import DagRig, FakeTI
from test_source_dags import CDC_CONFIG, Init, connection, lookup

from airflow_provider_rivet._compat import AirflowFailException, AirflowSkipException
from airflow_provider_rivet.codes import Code
from airflow_provider_rivet.dags import DRIFT_GATE_ID, DRIFT_ID, build_cdc_dag, build_dags_from_file, build_source_dags
from airflow_provider_rivet.operators import RivetCdcRunOperator, RivetSpecDriftOperator
from airflow_provider_rivet.preflight import PreflightRefusal
from airflow_provider_rivet.sources import SourcesFileError

ROOT = Path(__file__).resolve().parents[1]
STREAM = """\
source:
  type: mysql
  url_env: RIVET_SOURCE_URL
  tls: {{mode: disable}}
load:
  target: bigquery
  project: my-project
  dataset: rivet_{name}
  layout: base_buffer
exports:
  - name: {name}_cdc
    mode: cdc
    tables: [{tables}]
    cdc: {{checkpoint: ./cdc/{name}_cdc.ckpt}}
    destination: {{type: gcs, bucket: my-bucket, prefix: {name}/cdc/}}
"""
SOURCES_FILE = """\
version: 1
config_dir: rivet
state_root: /opt/airflow/rivet-state
state_connection: rivet_state_shop
source_connection: "rivet_{name}"
template: shop
defaults:
  bigquery_dataset: "rivet_{name}"
  schedule: "0 4-18/2 * * *"
  start_date: "2026-10-01"
  tls: disable
  cloud_credentials: [gcp]
sources:
  shop: {}
  billing: {}
  analytics:
    include: [pageviews, visitors]
"""


def dags_folder(tmp_path: Path, spec: str = SOURCES_FILE, **configs: str) -> Path:
    folder = tmp_path / "dags"
    (folder / "rivet").mkdir(parents=True)
    (folder / "rivet_sources.yaml").write_text(spec)
    for name, tables in configs.items():
        (folder / "rivet" / f"{name}.yaml").write_text(STREAM.format(name=name, tables=tables))
    (folder / "rivet_cdc.py").write_text(
        "from pathlib import Path\nfrom airflow_provider_rivet.dags import build_dags_from_file\n"
        'globals().update(build_dags_from_file(Path(__file__).with_name("rivet_sources.yaml")))\n'
    )
    return folder


def parse(folder: Path, file: str = "rivet_cdc.py") -> dict[str, Any]:
    spec = importlib.util.spec_from_file_location(f"dagfile_{abs(hash(folder))}", folder / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return {k: v for k, v in vars(module).items() if k.startswith("rivet_") and k.endswith(("_cdc", "_batch"))}


def test_the_one_line_dag_file_builds_a_dag_per_source_from_the_file_beside_it(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a, b", analytics="pageviews, visitors")
    dags = parse(folder)
    assert sorted(dags) == ["rivet_analytics_cdc", "rivet_billing_cdc", "rivet_shop_cdc"]
    assert sorted(t.task_id for t in dags["rivet_shop_cdc"].tasks) == [
        "compact.a",
        "compact.b",
        "load.a",
        "load.b",
        "preflight",
        "run",
        "watcher",
    ]
    preflight = dags["rivet_shop_cdc"].get_task("preflight")
    assert preflight.downstream_task_ids == {"run", "watcher"} and preflight.retries == 0
    init = dags["rivet_billing_cdc"].get_task("init")
    assert init.init_args == [
        "--tls",
        "disable",
        "--gcs-bucket",
        "my-bucket",
        "--bigquery-project",
        "my-project",
        "--bigquery-dataset",
        "rivet_billing",
    ]
    assert init.env_from_connections == {
        "RIVET_SOURCE_URL": {"conn_id": "rivet_billing", "odbc_ini": "/etc/odbc.ini", "dsn": "billing"},
        "RIVET_STATE_URL": {"conn_id": "rivet_state_shop", "database": "rivet_state_billing"},
    }
    assert init.cloud_credentials == ("gcp",) and init.state_dir == "/opt/airflow/rivet-state/billing"
    run = dags["rivet_shop_cdc"].get_task("run")
    assert run.env_from_connections["RIVET_STATE_URL"] == {
        "conn_id": "rivet_state_shop",
        "database": "rivet_state_shop",
    }
    assert run.config == str(folder / "rivet" / "shop.yaml")
    for dag in dags.values():
        assert getattr(dag, "is_paused_upon_creation", None) is True
        assert dag.start_date.year == 2026 and dag.start_date.month == 10
    assert DRIFT_ID not in dags["rivet_analytics_cdc"].task_ids


def test_a_config_that_captures_a_table_the_file_leaves_out_gets_the_drift_check(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a", analytics="pageviews, visitors, clicks")
    dag = parse(folder)["rivet_analytics_cdc"]
    check, gate = dag.get_task(DRIFT_ID), dag.get_task(DRIFT_GATE_ID)
    assert isinstance(check, RivetSpecDriftOperator) and check.retries == 0
    assert check.include == ["pageviews", "visitors"] and check.exclude == []
    assert check.init_args[-3:] == ["--include", "pageviews", "visitors"]
    assert check.env_from_connections["RIVET_SOURCE_URL"]["conn_id"] == "rivet_analytics"
    assert gate.trigger_rule == "none_skipped" and check.downstream_task_ids == {DRIFT_GATE_ID, "watcher"}
    assert gate.downstream_task_ids == {"run", "watcher"}
    assert dag.get_task("run").upstream_task_ids == {DRIFT_GATE_ID}


def test_a_source_s_schedule_catchup_and_tags_reach_its_dag(tmp_path: Path) -> None:
    spec = SOURCES_FILE.replace("  billing: {}\n", '  billing:\n    catchup: true\n    schedule: "@daily"\n    tags: [pilot]\n')
    dags = parse(dags_folder(tmp_path, spec, shop="a", billing="b", analytics="pageviews, visitors"))
    billing, shop = dags["rivet_billing_cdc"], dags["rivet_shop_cdc"]
    assert billing.catchup is True and shop.catchup is False
    schedule = {
        name: str(getattr(dag, "schedule", None) or dag.schedule_interval) for name, dag in (("billing", billing), ("shop", shop))
    }
    assert schedule == {"billing": "@daily", "shop": "0 4-18/2 * * *"}
    assert set(billing.tags) == {"rivet", "cdc", "pilot"} and "pilot" not in shop.tags


def test_a_sources_file_names_the_odbc_ini_its_dags_read(tmp_path: Path) -> None:
    spec = SOURCES_FILE.replace("state_connection:", "odbc_ini: /opt/odbc/x.ini\nstate_connection:", 1)
    init = parse(dags_folder(tmp_path, spec, shop="a"))["rivet_billing_cdc"].get_task("init")
    assert init.env_from_connections["RIVET_SOURCE_URL"]["odbc_ini"] == "/opt/odbc/x.ini"


def test_a_config_that_cannot_be_built_leaves_a_dag_whose_one_task_names_why(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a")
    (folder / "rivet" / "shop.yaml").write_text("source: [\n")
    task = parse(folder)["rivet_shop_cdc"].get_task("config")
    assert task.code and "shop" in task.refusal


def test_a_relative_sources_file_is_refused_naming_the_absolute_form(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"rivet_sources.yaml is relative; .*Path\(__file__\).with_name\('rivet_sources.yaml'\)"):
        build_dags_from_file("rivet_sources.yaml")


def test_a_source_with_no_config_waits_for_the_template_s_config(tmp_path: Path) -> None:
    dags = parse(dags_folder(tmp_path))
    dag = dags["rivet_shop_cdc"]
    assert sorted(dag.task_ids) == ["init", "preflight"] and dag.get_task("init").upstream_task_ids == {"preflight"}
    refused = dags["rivet_analytics_cdc"].get_task("config")
    assert refused.code == "RIVET_AIRFLOW_SOURCES_FILE_REFUSED"
    assert "template `shop`" in refused.refusal and "run the DAG of `shop` first" in refused.refusal
    assert getattr(dags["rivet_analytics_cdc"], "is_paused_upon_creation", None) is True


def test_a_file_this_reader_refuses_is_an_import_error_naming_the_line(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, spec=SOURCES_FILE.replace("tls: disable", "tls: off"))
    with pytest.raises(SourcesFileError, match=r"rivet_sources.yaml:11:8: `defaults.tls`: `off` is not one of"):
        parse(folder)


def test_the_example_dag_file_builds_every_source_of_the_example_yaml(tmp_path: Path) -> None:
    folder = tmp_path / "dags"
    (folder / "rivet").mkdir(parents=True)
    for name in ("rivet_sources.py", "rivet_sources.yaml"):
        shutil.copy(ROOT / "examples" / name, folder / name)
    (folder / "rivet" / "shop.yaml").write_text(STREAM.format(name="shop", tables="orders"))
    dags = parse(folder, "rivet_sources.py")
    assert sorted(dags) == ["rivet_analytics_cdc", "rivet_billing_cdc", "rivet_shop_cdc"]
    init = dags["rivet_billing_cdc"].get_task("init")
    assert init.init_args == [
        "--tls",
        "disable",
        "--gcs-bucket",
        "my-bucket",
        "--bigquery-project",
        "my-project",
        "--bigquery-dataset",
        "billing",
        "--exclude",
        "*_tmp",
        "audit_log",
    ]


def test_state_database_none_keeps_the_connection_s_own_database(tmp_path: Path) -> None:
    dag = build_source_dags(
        ["shop"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="rivet_state_shop", state_database=None
    )["rivet_shop_cdc"]
    assert dag.get_task("init").env_from_connections["RIVET_STATE_URL"] == {"conn_id": "rivet_state_shop"}


def test_globs_are_given_once(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"init_args set \['--include'\] beside `include`/`exclude`"):
        build_source_dags(
            ["shop"],
            mode="cdc",
            config_dir=str(tmp_path),
            state_root="/s",
            state_connection="s",
            include=["a"],
            init_args=["--include=b"],
        )


STATE_FAKE = """\
import json, os, sys
from pathlib import Path
here = Path(__file__).resolve().parent
argv = sys.argv[1:]
if argv[:2] != ["state", "runs"]:
    os.execv(sys.executable, [sys.executable, str(here / "rivet-shared"), *argv])
env = {k: os.environ.get(k) for k in ("RIVET_SOURCE_URL", "RIVET_STATE_URL")}
with open(here / "calls.jsonl", "a") as log:
    log.write(json.dumps({"argv": argv, "env": env, "cwd": os.getcwd()}) + "\\n")
spec = json.loads((here / "state.json").read_text()) if (here / "state.json").exists() else {}
sys.stderr.write("ledger read\\n")
if spec.get("stderr_bytes"):
    sys.stderr.flush()
    sys.stderr.buffer.write(b"bad \\xff byte\\n")
    sys.stderr.flush()
print(json.dumps(spec.get("runs", [])))
sys.exit(spec.get("state_exit", 0))
"""
OLD = CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace("tables: [orders, customers]", "tables: [orders, customers, payments]")


class Drift(Init):
    """The init fake, which also answers `rivet state runs`, and a config that captures `payments` beside the two
    tables the sources file includes. `STATE_FAKE` answers `state runs` from `state.json` and logs it as the shared
    fake logs a call; it hands every other call to the shared fake (tests/fake_rivet.py), renamed `rivet-shared`."""

    def __init__(self, tmp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        super().__init__(tmp, monkeypatch)
        shared = tmp / "bin" / "rivet"
        shared.rename(tmp / "bin" / "rivet-shared")
        shared.write_text(f"#!{sys.executable}\n{STATE_FAKE}")
        shared.chmod(0o755)
        self.config.parent.mkdir(parents=True)
        self.config.write_text(OLD)

    def spec(self, **spec: Any) -> None:
        """The init and check scenario, and what `rivet state runs` answers: `runs` (the ledger) and `state_exit`."""
        super().spec(**spec)
        state = {k: spec[k] for k in ("runs", "state_exit", "stderr_bytes") if k in spec}
        (self.tmp / "bin" / "state.json").write_text(json.dumps(state))

    def run(self, **kwargs: Any) -> Any:
        op = RivetSpecDriftOperator(
            task_id=DRIFT_ID,
            mode="cdc",
            source_env="RIVET_SOURCE_URL",
            include=["orders", "customers"],
            init_args=["--include", "orders", "customers"],
            config=str(self.config),
            rivet_bin=str(self.tmp / "bin" / "rivet"),
            env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(self.tmp / "odbc.ini")}},
            **{"state_dir": str(self.tmp / "state" / "shop"), **kwargs},
        )
        self.ti = FakeTI(task_id=DRIFT_ID)
        try:
            return op.execute({"ti": self.ti, "run_id": "r"})
        except Exception as exc:
            return exc

    def aside(self) -> list[Path]:
        return sorted((self.config.parent / ".replaced").glob("*.yaml"))


@pytest.fixture
def drifted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Drift:
    return Drift(tmp_path, monkeypatch)


def test_a_stream_that_has_not_started_is_written_again_and_the_run_skipped(drifted: Drift) -> None:
    out = drifted.run()
    assert isinstance(out, AirflowSkipException), out
    assert "written again by `rivet init`" in str(out) and "customers, orders" in str(out)
    assert str(out).endswith(
        "The rest of this run is skipped: the next parse builds the DAG of the new config, and its next run starts the stream"
    )
    assert drifted.config.read_text() == CDC_CONFIG.format(env="RIVET_SOURCE_URL")
    [aside] = drifted.aside()
    assert aside.read_text() == OLD and aside.name.startswith("shop.") and str(aside) in str(out)
    argv = [c["argv"] for c in drifted.calls()]
    assert argv[0] == ["state", "runs", "--config", str(drifted.config), "--json", "--last", "1"]
    assert argv[1][0] == "init" and argv[1][-3:] == ["--include", "orders", "customers"]
    assert argv[2][0] == "check"


@pytest.mark.parametrize(
    ("setup", "said"),
    [
        ("checkpoint", "the checkpoint"),
        ("runs", "rivet's run ledger has a run (r-1)"),
        ("state_exit", "rivet's run ledger could not be read (`rivet state runs`; its output is above)), so the config"),
    ],
)
def test_a_stream_that_has_started_is_not_written_and_the_task_names_each_place(drifted: Drift, setup: str, said: str) -> None:
    if setup == "checkpoint":
        (drifted.tmp / "state" / "shop" / "cdc").mkdir(parents=True)
        (drifted.tmp / "state" / "shop" / "cdc" / "shop_cdc.ckpt").write_text("pos")
    else:
        drifted.spec(**({"runs": [{"run_id": "r-1"}]} if setup == "runs" else {"state_exit": 2}))
    out = drifted.run()
    assert isinstance(out, AirflowFailException), out
    assert (
        f"the stream has started ({said}" in str(out)
        and "captures payments" in str(out)
        and "`tables:` of export `shop_cdc`" in str(out)
    )
    assert drifted.config.read_text() == OLD and not drifted.aside()
    assert [c["argv"][0] for c in drifted.calls()] == ["state"]


def test_a_checkpoint_beside_the_config_counts_when_the_task_has_no_state_folder(drifted: Drift) -> None:
    (drifted.config.parent / "cdc").mkdir()
    (drifted.config.parent / "cdc" / "shop_cdc.ckpt").write_text("pos")
    out = drifted.run(state_dir=None)
    assert isinstance(out, AirflowFailException), out
    assert f"the checkpoint {drifted.config.parent / 'cdc' / 'shop_cdc.ckpt'} exists" in str(out)


def test_a_stream_that_shows_two_signs_of_having_started_names_both(drifted: Drift) -> None:
    (drifted.tmp / "state" / "shop" / "cdc").mkdir(parents=True)
    checkpoint = drifted.tmp / "state" / "shop" / "cdc" / "shop_cdc.ckpt"
    checkpoint.write_text("pos")
    drifted.spec(runs=[{"run_id": "r-1"}])
    out = drifted.run()
    assert isinstance(out, AirflowFailException), out
    assert f"the stream has started (the checkpoint {checkpoint} exists; rivet's run ledger has a run (r-1)), so" in str(out)


def test_a_refusal_while_writing_again_is_published_and_the_old_config_comes_back(
    drifted: Drift, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise PreflightRefusal(Code.STATE_DATABASE, "no state database")

    monkeypatch.setattr(RivetSpecDriftOperator, "_write_config", refuse)
    out = drifted.run()
    assert isinstance(out, AirflowFailException) and "no state database" in str(out), out
    assert drifted.config.read_text() == OLD
    [payload] = [v for (task, key), v in drifted.ti.store.items() if task == DRIFT_ID]
    assert Code.STATE_DATABASE in json.dumps(payload)


class _Said:
    """A logger that keeps what it is told, by level."""

    def __init__(self) -> None:
        self.lines: list[tuple[str, str]] = []

    def __getattr__(self, level: str) -> Any:
        return lambda fmt, *args: self.lines.append((level, fmt % args if args else fmt))


def test_the_drift_and_the_ledger_read_are_logged_where_the_run_says_them(
    drifted: Drift, monkeypatch: pytest.MonkeyPatch
) -> None:
    said = _Said()
    monkeypatch.setattr(RivetSpecDriftOperator, "log", said, raising=False)
    drifted.spec(runs=[])
    assert isinstance(drifted.run(), AirflowSkipException)
    levels = {level for level, _ in said.lines}
    assert ("info", "ledger read") in said.lines and "warning" in levels
    [warning] = [text for level, text in said.lines if level == "warning"]
    assert warning.startswith(f"{drifted.config} captures payments")
    work = drifted.tmp / "state" / "shop" / ".init"
    assert (work / "state-runs.json").read_text().strip() == "[]" and "ledger read" in (work / "state-runs.log").read_text()


def test_a_failed_rewrite_puts_the_old_config_back(drifted: Drift) -> None:
    drifted.spec(init_exit=1)
    out = drifted.run()
    assert isinstance(out, AirflowFailException) and "no config was written" in str(out)
    assert drifted.config.read_text() == OLD


def test_a_config_that_matches_runs_nothing(drifted: Drift) -> None:
    drifted.config.write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    assert drifted.run() == {"config": str(drifted.config), "drift": False}
    assert drifted.calls() == []


def test_init_refuses_a_config_folder_it_cannot_write_before_anything_runs(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionError(13, "Permission denied")

    probed: list[Any] = []

    def denied_in(*args: Any, **kwargs: Any) -> Any:
        probed.append(kwargs.get("dir"))
        return denied()

    monkeypatch.setattr("airflow_provider_rivet.operators.tempfile.mkstemp", denied_in)
    out = init.run()
    assert probed == [init.config.parent]
    assert isinstance(out, AirflowFailException), out
    text = str(out)
    assert f"{init.config.parent} is not writable by this worker" in text and "Permission denied" in text
    assert "sudo chown -R" in text and "chmod -R g+w" in text and "777" not in text
    assert "(the official Airflow image runs as AIRFLOW_UID, 50000 by default, in group 0)" in text
    assert init.calls() == [] and not init.config.exists()


@pytest.fixture
def init(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Init:
    return Init(tmp_path, monkeypatch)


class Tables:
    """A PostgreSQL server whose every database has `count` tables."""

    def __init__(self, count: int | None) -> None:
        self.count, self.dsn = count, []

    def connect(self, dsn: str) -> Any:
        self.dsn.append(dsn)
        return types.SimpleNamespace(cursor=lambda: _Cursor(self.count), close=lambda: None)


COUNT_TABLES = "SELECT count(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')"


class _Cursor:
    def __init__(self, count: int | None) -> None:
        self.count = count

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str) -> None:
        assert sql == COUNT_TABLES

    def fetchone(self) -> tuple[int] | None:
        return None if self.count is None else (self.count,)


def cdc_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    own: str | None,
    count: int | None,
    checkpoint: bool,
    config_text: str | None = None,
    export: str = "shop_cdc",
) -> Any:
    tables = Tables(count)
    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=tables.connect, Error=Exception))
    lookup(monkeypatch, {"rivet_state_aa": connection("rivet_state_aa", "postgres", schema=own)})
    config = tmp_path / "cfg" / "shop.yaml"
    config.parent.mkdir()
    config.write_text(config_text or CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    state = tmp_path / "state" / "shop"
    (state / "cdc").mkdir(parents=True)
    if checkpoint:
        (state / "cdc" / "shop_cdc.ckpt").write_text("mysql-bin.000042:4")
    op = RivetCdcRunOperator(
        task_id="run",
        config=str(config),
        export=export,
        state_dir=str(state),
        env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state_aa", "database": "rivet_state_shop"}},
    )
    try:
        op._refuse_empty_state_of_a_started_stream()
    except PreflightRefusal as refusal:
        return refusal, tables
    return None, tables


def test_an_empty_state_database_beside_a_started_stream_s_checkpoint_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    refusal, tables = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None and refusal.code == "RIVET_AIRFLOW_STATE_DATABASE_MISMATCH"
    text = str(refusal)
    assert "`rivet_state_shop`" in text and "names the database `rivet_state_aa`" in text
    assert "state_database: connection" in text and "pg_dump rivet_state_aa | psql rivet_state_shop" in text
    assert tables.dsn == ["postgresql://u:pw@rivet_state_aa.host/rivet_state_shop"]


@pytest.mark.parametrize(
    ("own", "count", "checkpoint"),
    [
        ("rivet_state_aa", 7, True),
        ("rivet_state_aa", 0, False),
        ("rivet_state_shop", 0, True),
        (None, 0, True),
    ],
)
def test_a_state_database_with_tables_a_first_run_or_the_connection_s_own_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, own: str | None, count: int, checkpoint: bool
) -> None:
    assert cdc_run(tmp_path, monkeypatch, own, count, checkpoint)[0] is None


def test_without_psycopg2_the_state_database_is_not_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refusal, _ = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None
    monkeypatch.setitem(sys.modules, "psycopg2", None)
    op = RivetCdcRunOperator(
        task_id="run",
        config=str(tmp_path / "cfg" / "shop.yaml"),
        export="shop_cdc",
        state_dir=str(tmp_path / "state" / "shop"),
        env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state_aa", "database": "rivet_state_shop"}},
    )
    op._refuse_empty_state_of_a_started_stream()


DRIFT_DAG = """\
import os
from airflow_provider_rivet.dags import _with_drift_check, build_cdc_dag
kwargs = {kwargs!r}
kwargs['operator_kwargs']['env'] = {{'RIVET_PG_URL': os.environ['RIVET_PG_URL']}}
dag = build_cdc_dag({dag_id!r}, **kwargs)
_with_drift_check(dag, 'cdc', (['orders'], [], []), {{
    'config': kwargs['config'], 'state_dir': kwargs['state_dir'],
    'operator_kwargs': {{'env_from_connections': {{'RIVET_SOURCE_URL': 'x'}}}},
}})
"""


def drift_run(rig: DagRig, monkeypatch: pytest.MonkeyPatch, dag_id: str, outcome: type[Exception]) -> tuple[str, dict]:
    def execute(self: Any, context: Any, **kwargs: Any) -> None:
        (rig.home / "drift_ran").write_text("skip" if outcome is AirflowSkipException else "fail")
        raise outcome("drift")

    monkeypatch.setattr(RivetSpecDriftOperator, "execute", execute)
    rig.config.write_text("source:\n  type: postgres\n  url_env: RIVET_PG_URL\nexports:\n  - {name: orders_cdc, mode: cdc}\n")
    kwargs = {
        "config": str(rig.config),
        "state_dir": str(rig.state_dir),
        "export": "orders_cdc",
        "tables": ["orders"],
        "default_args": {"retries": 0},
        "operator_kwargs": {"rivet_bin": str(rig.bin / "rivet"), "deployment": "local"},
    }
    return rig.run_source(dag_id, DRIFT_DAG.format(kwargs=kwargs, dag_id=dag_id))


def test_a_rewritten_config_skips_the_rest_of_the_run(dag_rig: DagRig, monkeypatch: pytest.MonkeyPatch) -> None:
    state, tasks = drift_run(dag_rig, monkeypatch, "drift_rewritten", AirflowSkipException)
    assert tasks == {t: "skipped" for t in tasks} and state == "success", tasks
    assert dag_rig.ran() == []


def test_a_drift_that_cannot_be_fixed_fails_the_run_and_the_stream_goes_on(
    dag_rig: DagRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    state, tasks = drift_run(dag_rig, monkeypatch, "drift_started", AirflowFailException)
    assert tasks[DRIFT_ID] == "failed" and tasks[DRIFT_GATE_ID] == "success"
    assert (dag_rig.home / "drift_ran").read_text() == "fail"
    assert (tasks["run"], tasks["load.orders"]) == ("success", "success")
    assert tasks["watcher"] == "failed" and state == "failed"


def test_build_cdc_dag_and_the_source_builder_keep_one_task_id_per_table(tmp_path: Path) -> None:
    config = tmp_path / "shop.yaml"
    config.write_text(STREAM.format(name="shop", tables="orders, customers"))
    before = build_cdc_dag("rivet_shop_cdc", config=str(config), export="shop_cdc", tables=["orders", "customers"])
    after = build_source_dags(["shop"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="s")
    assert sorted(before.task_ids) == sorted(after["rivet_shop_cdc"].task_ids)


def _said_by(monkeypatch: pytest.MonkeyPatch) -> _Said:
    said = _Said()
    monkeypatch.setattr(RivetSpecDriftOperator, "log", said, raising=False)
    return said


def test_a_config_that_matches_says_so_in_the_task_log(drifted: Drift, monkeypatch: pytest.MonkeyPatch) -> None:
    said = _said_by(monkeypatch)
    drifted.config.write_text(CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
    drifted.run()
    assert said.lines == [("info", f"{drifted.config} matches the include and exclude of the sources file")]


def test_a_config_rivet_cannot_read_fails_the_task_and_publishes_why(drifted: Drift) -> None:
    drifted.config.write_text("exports: [unclosed")
    out = drifted.run()
    assert isinstance(out, AirflowFailException) and "cannot read config" in str(out), out
    assert [task for task, _ in drifted.ti.store] == [DRIFT_ID]


def test_a_config_folder_this_worker_cannot_write_fails_the_task_and_publishes_why(
    drifted: Drift, monkeypatch: pytest.MonkeyPatch
) -> None:
    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr("airflow_provider_rivet.operators.tempfile.mkstemp", denied)
    out = drifted.run()
    assert isinstance(out, AirflowFailException) and "is not writable by this worker" in str(out), out
    assert [task for task, _ in drifted.ti.store] == [DRIFT_ID]
    assert drifted.calls() == []


def test_a_refusal_before_the_rewrite_is_published(drifted: Drift, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(self: Any, secrets: Path) -> Any:
        raise PreflightRefusal(Code.STATE_DATABASE, "no state database")

    monkeypatch.setattr(RivetSpecDriftOperator, "_prepared", refuse)
    out = drifted.run()
    assert isinstance(out, AirflowFailException) and "no state database" in str(out), out
    assert [task for task, _ in drifted.ti.store] == [DRIFT_ID]
    assert drifted.config.read_text() == OLD


def test_the_environment_is_built_with_the_private_folder_of_the_run(drifted: Drift, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    built = RivetSpecDriftOperator._environment

    def spy(self: Any, secrets: Any) -> Any:
        seen.append(secrets)
        return built(self, secrets)

    monkeypatch.setattr(RivetSpecDriftOperator, "_environment", spy)
    drifted.run()
    assert len(seen) == 1 and isinstance(seen[0], Path) and seen[0].name.startswith("rivet-airflow-secrets-")


def test_a_stream_that_has_started_is_refused_in_these_words(drifted: Drift) -> None:
    drifted.spec(runs=[{"run_id": "r-1"}])
    out = str(drifted.run())
    assert out.startswith(f"{drifted.config} captures payments")
    assert out.endswith(
        "), so the config is not written again: edit it at the places named (the DAG follows at the next parse; "
        "`rivet check` it first), or give the sources file the tables the config captures. "
        "The stream's other tasks run as before"
    )
    assert ". The include and exclude of the sources file are applied by `rivet init`, and the stream has started (" in out


def test_the_drift_is_logged_as_the_warning_it_is(drifted: Drift, monkeypatch: pytest.MonkeyPatch) -> None:
    said = _said_by(monkeypatch)
    drifted.run()
    [warning] = [text for level, text in said.lines if level == "warning"]
    assert warning.startswith(f"{drifted.config} captures payments") and "%s" not in warning


def test_a_config_written_again_with_no_table_says_so(drifted: Drift) -> None:
    drifted.spec(yaml=CDC_CONFIG.format(env="RIVET_SOURCE_URL").split("exports:")[0] + "exports: []\n")
    out = str(drifted.run())
    assert out.startswith(
        f"{drifted.config} written again by `rivet init` with the include and exclude of the sources file (no table); "
    )
    assert "; the old config is " in out and out.count("(no table)") == 1


def test_the_old_config_is_kept_aside_under_the_utc_time_of_the_rewrite(drifted: Drift, monkeypatch: pytest.MonkeyPatch) -> None:
    import re
    import time
    from datetime import UTC, datetime

    monkeypatch.setenv("TZ", "Pacific/Kiritimati")
    time.tzset()
    try:
        (drifted.config.parent / ".replaced").mkdir()
        before = datetime.now(UTC).replace(microsecond=0)
        assert isinstance(drifted.run(), AirflowSkipException)
    finally:
        monkeypatch.undo()
        time.tzset()
    [aside] = drifted.aside()
    stamp = re.fullmatch(r"shop\.(\d{8}T\d{6})Z\.yaml", aside.name)
    assert stamp is not None
    kept = datetime.strptime(stamp.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
    assert 0 <= (kept - before).total_seconds() < 120


def test_a_ledger_that_is_not_a_list_is_a_ledger_that_could_not_be_read(drifted: Drift) -> None:
    drifted.spec(runs={"run_id": "r-1"})
    out = str(drifted.run())
    assert "rivet's run ledger could not be read" in out and "a run (" not in out


def test_a_ledger_run_that_is_no_mapping_is_named_as_it_is(drifted: Drift) -> None:
    drifted.spec(runs=["r-7", "r-8"])
    assert "rivet's run ledger has a run (r-7)" in str(drifted.run())


def test_the_ledger_is_read_in_the_init_folder_with_the_process_held_and_its_log_decoded_leniently(
    drifted: Drift, monkeypatch: pytest.MonkeyPatch
) -> None:
    held: list[Any] = []
    hold = RivetSpecDriftOperator._hold

    def spy(self: Any, proc: Any) -> None:
        held.append(proc.proc.args[1:3])
        hold(self, proc)

    monkeypatch.setattr(RivetSpecDriftOperator, "_hold", spy)
    said = _said_by(monkeypatch)
    work = drifted.tmp / "state" / "shop" / ".init"
    work.mkdir(parents=True)
    drifted.spec(runs=[], stderr_bytes=True)
    assert isinstance(drifted.run(), AirflowSkipException)
    assert ("info", "bad \ufffd byte") in said.lines
    [state, *_] = drifted.calls()
    assert state["cwd"] == str(work) and ["state", "runs"] in held


def test_the_old_config_folder_may_already_hold_what_the_rewrite_needs(drifted: Drift) -> None:
    (drifted.config.parent / ".replaced").mkdir()
    assert isinstance(drifted.run(), AirflowSkipException)


def test_init_names_the_probe_it_leaves_in_the_config_folder_and_the_mode_of_the_folder(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    init.config.parent.mkdir()
    init.config.parent.chmod(0o750)
    asked: list[Any] = []

    def denied(*args: Any, **kwargs: Any) -> Any:
        asked.append(kwargs.get("prefix"))
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr("airflow_provider_rivet.operators.tempfile.mkstemp", denied)
    text = str(init.run())
    assert asked == [".rivet-airflow-probe-"]
    assert f"(uid {os.getuid()}, gid {os.getgid()}: Permission denied), so `rivet init` could not write" in text
    assert (
        f", mode 750. On the host, give the worker's user or its group write access, e.g. `sudo chown -R {os.getuid()}:0 " in text
    )


def test_an_error_with_no_text_of_its_own_is_named_by_its_args(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(*args: Any, **kwargs: Any) -> Any:
        raise OSError("the volume is gone")

    monkeypatch.setattr("airflow_provider_rivet.operators.tempfile.mkstemp", denied)
    assert ": the volume is gone), so `rivet init` could not write" in str(init.run())


def test_without_psycopg2_the_state_database_is_named_in_the_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    monkeypatch.setitem(sys.modules, "psycopg2", None)
    op = RivetCdcRunOperator(
        task_id="run",
        config=str(tmp_path / "cfg" / "shop.yaml"),
        export="shop_cdc",
        state_dir=str(tmp_path / "state" / "shop"),
        env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state_aa", "database": "rivet_state_shop"}},
    )
    said = _Said()
    monkeypatch.setattr(RivetCdcRunOperator, "log", said, raising=False)
    op._refuse_empty_state_of_a_started_stream()
    assert said.lines == [
        ("warning", "psycopg2 is not installed: the state database `rivet_state_shop` was not checked for tables")
    ]


def test_a_server_that_answers_no_row_leaves_the_state_database_unrefused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=None, checkpoint=True)[0] is None


@pytest.mark.parametrize("export", ["shop_orders", "no_such_export"])
def test_an_export_with_no_cdc_checkpoint_or_none_at_all_is_not_checked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, export: str
) -> None:
    assert cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True, export=export)[0] is None


def test_a_checkpoint_path_in_the_config_may_be_absolute(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    absolute = tmp_path / "elsewhere.ckpt"
    absolute.write_text("mysql-bin.000042:4")
    text = CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace("./cdc/shop_cdc.ckpt", str(absolute))
    refusal, _ = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=False, config_text=text)
    assert refusal is not None and f"checkpoint {absolute} exists" in str(refusal)


def test_the_cdc_environment_is_built_from_the_secrets_folder_given(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow_provider_rivet.operators import RivetBaseOperator

    seen: list[Any] = []

    def build(self: Any, secrets: Any) -> dict[str, str]:
        seen.append(secrets)
        return {"A": "b"}

    monkeypatch.setattr(RivetBaseOperator, "_environment", build)
    monkeypatch.setattr(RivetCdcRunOperator, "_refuse_empty_state_of_a_started_stream", lambda self: None)
    op = RivetCdcRunOperator(task_id="run", config=str(tmp_path / "c.yaml"), export="shop_cdc")
    assert op._environment(tmp_path) == {"A": "b"} and seen == [tmp_path]


STATE_OF = {
    "analytics": {"conn_id": "rivet_state_shop", "database": "rivet_state_analytics"},
    "shop": {"conn_id": "rivet_state_shop", "database": "rivet_state_shop"},
}


def test_the_drift_check_reads_the_source_and_the_state_as_the_init_does_whatever_the_config_names(tmp_path: Path) -> None:
    spec = SOURCES_FILE.replace(
        "    include: [pageviews, visitors]\n", "    include: [pageviews, visitors]\n    exclude: [visitors_tmp]\n"
    )
    folder = dags_folder(tmp_path, spec, shop="a", analytics="pageviews, visitors, clicks")
    config = folder / "rivet" / "analytics.yaml"
    config.write_text(config.read_text().replace("url_env: RIVET_SOURCE_URL", "url_env: MY_URL"))
    dag = parse(folder)["rivet_analytics_cdc"]
    check = dag.get_task(DRIFT_ID)
    source = {"conn_id": "rivet_analytics", "odbc_ini": "/etc/odbc.ini", "dsn": "analytics"}
    assert check.env_from_connections == {"RIVET_SOURCE_URL": source, "RIVET_STATE_URL": STATE_OF["analytics"]}
    assert dag.get_task("run").env_from_connections == {"MY_URL": source, "RIVET_STATE_URL": STATE_OF["analytics"]}
    assert check.cloud_credentials == ("gcp",)
    assert (check.config, check.state_dir) == (str(config), "/opt/airflow/rivet-state/analytics")
    assert check.include == ["pageviews", "visitors"] and check.exclude == ["visitors_tmp"]


def test_a_source_s_variables_and_state_database_reach_its_tasks(tmp_path: Path) -> None:
    spec = SOURCES_FILE.replace(
        "  cloud_credentials: [gcp]\n", '  cloud_credentials: [gcp]\n  env_from_variables: {RIVET_X: "rivet_{name}_x"}\n'
    ).replace("  billing: {}\n", "  billing:\n    state_database: custom_db\n")
    dags = parse(dags_folder(tmp_path, spec, shop="a", analytics="pageviews, visitors"))
    init = dags["rivet_billing_cdc"].get_task("init")
    assert init.env_from_variables == {"RIVET_X": "rivet_billing_x"}
    assert init.env_from_connections["RIVET_STATE_URL"] == {"conn_id": "rivet_state_shop", "database": "custom_db"}
    assert dags["rivet_shop_cdc"].get_task("run").env_from_variables == {"RIVET_X": "rivet_shop_x"}


def test_the_operator_kwargs_of_the_file_builder_reach_every_task(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a", analytics="pageviews, visitors")
    dags = build_dags_from_file(folder / "rivet_sources.yaml", operator_kwargs={"pool": "rivet-pool"})
    assert dags["rivet_shop_cdc"].get_task("run").pool == "rivet-pool"
    assert dags["rivet_billing_cdc"].get_task("init").pool == "rivet-pool"


def test_a_source_that_cannot_be_built_names_the_file_and_the_error_in_these_words(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path)
    refused = parse(folder)["rivet_analytics_cdc"].get_task("config")
    assert refused.refusal.startswith(
        f"[RIVET_AIRFLOW_SOURCES_FILE_REFUSED] source `analytics` of {folder / 'rivet_sources.yaml'}: ValueError: "
    )


@pytest.mark.parametrize("field", ["include", "exclude"])
def test_a_glob_list_written_as_a_string_is_refused_naming_its_field(tmp_path: Path, field: str) -> None:
    with pytest.raises(ValueError, match=rf"`{field}` is a list of names, not a string: write {field}=\['a'\]"):
        build_source_dags(["shop"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="s", **{field: "a"})


def test_globs_given_as_separate_arguments_are_given_twice_too(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"init_args set \['--include'\] beside `include`/`exclude`"):
        build_source_dags(
            ["shop"],
            mode="cdc",
            config_dir=str(tmp_path),
            state_root="/s",
            state_connection="s",
            include=["a"],
            init_args=["--include", "b"],
        )
