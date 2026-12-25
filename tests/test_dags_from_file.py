"""build_dags_from_file: one DAG per source of a sources file; the init's
config-folder check; the state database a moved stream would open empty."""

from __future__ import annotations

import importlib.util
import re
import shutil
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from test_source_dags import CDC_CONFIG, Init, connection, lookup

from airflow_provider_rivet._compat import AirflowFailException
from airflow_provider_rivet.dags import build_cdc_dag, build_dags_from_file, build_source_dags
from airflow_provider_rivet.operators import RivetCdcRunOperator
from airflow_provider_rivet.preflight import PreflightRefusal
from airflow_provider_rivet.sources import SourcesFileError

BILLING_INIT_FLAGS = ["--tls", "disable", "--gcs-bucket", "my-bucket", "--bigquery-project", "my-project"]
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
    assert init.init_args == [*BILLING_INIT_FLAGS, "--bigquery-dataset", "rivet_billing"]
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
    assert run.stream_stderr is True
    for dag in dags.values():
        assert getattr(dag, "is_paused_upon_creation", None) is True
        assert (dag.start_date.year, dag.start_date.month, dag.start_date.day) == (2026, 10, 1)
        assert (getattr(dag, "schedule", None) or getattr(dag, "schedule_interval", None)) == "0 4-18/2 * * *"
    own = "  extra:\n    tags: [x]\n    preflight: false\n    stream_stderr: false\n"
    other = dags_folder(tmp_path / "own", SOURCES_FILE + own, shop="a", extra="a")
    extra = build_dags_from_file(other / "rivet_sources.yaml", operator_kwargs={"rivet_bin": "/x"})["rivet_extra_cdc"]
    assert sorted(extra.tags) == ["cdc", "rivet", "x"] and "preflight" not in extra.task_ids
    assert (extra.get_task("run").stream_stderr, extra.get_task("run").rivet_bin) == (False, "/x")


def test_preflight_carries_the_include_and_exclude_it_compares_the_config_with(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a", analytics="pageviews, visitors, clicks")
    check = parse(folder)["rivet_analytics_cdc"].get_task("preflight")
    assert (check.include, check.exclude) == (["pageviews", "visitors"], [])
    assert check.downstream_task_ids == {"run", "watcher"}
    spec = SOURCES_FILE.replace("    include: [pageviews, visitors]", "    exclude: [clicks]")
    check = parse(dags_folder(tmp_path / "x", spec, shop="a", analytics="pageviews"))["rivet_analytics_cdc"].get_task("preflight")
    assert (check.include, check.exclude) == ([], ["clicks"])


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
    with pytest.raises(ValueError, match=r"rivet_sources.yaml is relative"):
        build_dags_from_file("rivet_sources.yaml")


def test_a_source_with_no_config_waits_for_the_template_s_config(tmp_path: Path) -> None:
    dags = parse(dags_folder(tmp_path))
    dag = dags["rivet_shop_cdc"]
    assert sorted(dag.task_ids) == ["init", "preflight"] and dag.get_task("init").upstream_task_ids == {"preflight"}
    refused = dags["rivet_analytics_cdc"].get_task("config")
    assert refused.code == "RIVET_AIRFLOW_SOURCES_FILE_REFUSED"
    assert "template `shop`" in refused.refusal and "run the DAG of `shop` first" in refused.refusal
    assert getattr(dags["rivet_analytics_cdc"], "is_paused_upon_creation", None) is True
    built = parse(dags_folder(tmp_path / "own", billing="a"))
    assert "run" in built["rivet_billing_cdc"].task_ids and "config" in built["rivet_analytics_cdc"].task_ids


def test_a_bigquery_project_without_a_dataset_is_refused_only_while_the_config_is_still_to_write(tmp_path: Path) -> None:
    spec = SOURCES_FILE.replace('  bigquery_dataset: "rivet_{name}"\n', "  bigquery_project: p\n", 1)
    folder = dags_folder(tmp_path, spec, shop="a")
    dags = parse(folder)
    refused = dags["rivet_billing_cdc"].get_task("config")
    assert "billing" in refused.refusal and "bigquery_dataset" in refused.refusal
    assert "run" in dags["rivet_shop_cdc"].task_ids and "config" not in dags["rivet_shop_cdc"].task_ids
    with_dataset = dags_folder(tmp_path / "ok", spec.replace("bigquery_project: p", "bigquery_dataset: d"), shop="a")
    assert "init" in parse(with_dataset)["rivet_billing_cdc"].task_ids


def test_a_source_that_cannot_be_built_is_one_refused_task_and_the_others_build(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a", analytics="pageviews")
    (folder / "rivet" / "billing.yaml").mkdir()
    dags = parse(folder)
    refused = dags["rivet_billing_cdc"].get_task("config")
    assert (refused.code, sorted(dags["rivet_billing_cdc"].task_ids)) == ("RIVET_AIRFLOW_SOURCES_FILE_REFUSED", ["config"])
    assert f"source `billing` of {folder / 'rivet_sources.yaml'}: IsADirectoryError: " in refused.refusal
    assert "run" in dags["rivet_shop_cdc"].task_ids and "run" in dags["rivet_analytics_cdc"].task_ids


def test_a_schedule_airflow_cannot_read_is_one_refused_task_naming_the_source_and_the_line_and_the_others_build(
    tmp_path: Path,
) -> None:
    spec = SOURCES_FILE.replace("\nsources:\n", "\nsources:\n  late:\n    schedule: every day\n", 1)
    dags = parse(dags_folder(tmp_path, spec, shop="a", analytics="pageviews"))
    refused = dags["rivet_late_cdc"].get_task("config")
    assert refused.code == "RIVET_AIRFLOW_SOURCES_FILE_REFUSED"
    assert (
        "late" in refused.refusal
        and "every day" in refused.refusal
        and re.search(r"rivet_sources\.yaml:\d+:\d+", refused.refusal)
    )
    assert "run" in dags["rivet_shop_cdc"].task_ids and "run" in dags["rivet_analytics_cdc"].task_ids


def test_a_batch_sources_file_builds_batch_dags(tmp_path: Path) -> None:
    dags = parse(dags_folder(tmp_path, "mode: batch\n" + SOURCES_FILE, shop="a"))
    assert sorted(dags) == ["rivet_analytics_batch", "rivet_billing_batch", "rivet_shop_batch"]
    assert dags["rivet_billing_batch"].get_task("init").mode == "batch"


def test_a_file_this_reader_refuses_is_an_import_error_naming_the_line(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, spec=SOURCES_FILE.replace("tls: disable", "tls: off"))
    with pytest.raises(SourcesFileError, match=r"yaml:11:8: `defaults.tls`: `off`"):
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
    assert init.init_args == [*BILLING_INIT_FLAGS, "--bigquery-dataset", "billing", "--exclude", "*_tmp", "audit_log"]


def test_state_database_none_keeps_the_connection_s_own_database(tmp_path: Path) -> None:
    dag = build_source_dags(
        ["shop"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="rivet_state_shop", state_database=None
    )["rivet_shop_cdc"]
    assert dag.get_task("init").env_from_connections["RIVET_STATE_URL"] == {"conn_id": "rivet_state_shop"}


def test_globs_are_given_once(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"\['--include'\] beside `include`"):
        build_source_dags(
            ["shop"],
            mode="cdc",
            config_dir=str(tmp_path),
            state_root="/s",
            state_connection="s",
            include=["a"],
            init_args=["--include=b"],
        )


def test_init_refuses_a_config_folder_it_cannot_write_before_anything_runs(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionError(13, "Permission denied")

    probed: list[Any] = []

    def denied_in(*args: Any, **kwargs: Any) -> Any:
        probed.append(kwargs.get("dir"))
        return denied()

    monkeypatch.setattr("airflow_provider_rivet.operators.base.tempfile.mkstemp", denied_in)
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

    def __init__(self, count: int, ran: int = 0) -> None:
        self.count, self.ran, self.dsn = count, ran, []

    def connect(self, dsn: str) -> Any:
        self.dsn.append(dsn)
        return types.SimpleNamespace(cursor=lambda: _Cursor(self.count, self.ran), close=lambda: None)


class _Cursor:
    def __init__(self, count: int, ran: int = 0) -> None:
        self.count, self.ran, self.found = count, ran, count

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str, params: tuple[str]) -> None:
        assert sql == (
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') AND table_name LIKE %s"
        )
        self.found = self.ran if params == ("export_state",) else self.count

    def fetchone(self) -> tuple[int]:
        return (self.found,)


def cdc_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    own: str | None,
    count: int,
    checkpoint: bool,
    slot: bool = False,
    ran: int = 1,
) -> Any:
    tables = Tables(count, ran)
    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=tables.connect, Error=Exception))
    lookup(monkeypatch, {"rivet_state_aa": connection("rivet_state_aa", "postgres", schema=own)})
    config = tmp_path / "cfg" / "shop.yaml"
    config.parent.mkdir()
    text = CDC_CONFIG.format(env="RIVET_SOURCE_URL")
    config.write_text(re.sub(r"\n *checkpoint:[^\n]*", "", text) if slot else text)
    state = tmp_path / "state" / "shop"
    (state / "cdc").mkdir(parents=True)
    if checkpoint:
        (state / "cdc" / "shop_cdc.ckpt").write_text("mysql-bin.000042:4")
    return refusal_of(cdc_operator(config, state)), tables


def cdc_operator(config: Path, state: Path) -> RivetCdcRunOperator:
    """The CDC run operator of `shop_cdc` naming the stream's own state database."""
    return RivetCdcRunOperator(
        task_id="run",
        config=str(config),
        export="shop_cdc",
        state_dir=str(state),
        env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state_aa", "database": "rivet_state_shop"}},
    )


def refusal_of(op: RivetCdcRunOperator) -> PreflightRefusal | None:
    """The refusal the operator's state-database check raises, or None when it lets the task run."""
    try:
        op._refuse_empty_state_of_a_started_stream()
    except PreflightRefusal as refusal:
        return refusal
    return None


def test_an_empty_state_database_beside_a_started_stream_s_checkpoint_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    refusal, tables = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None and refusal.code == "RIVET_AIRFLOW_STATE_DATABASE_MISMATCH"
    text = str(refusal)
    assert "`rivet_state_shop`" in text and "names the database `rivet_state_aa`" in text
    assert "has no table, while the stream's checkpoint " in text and "shop_cdc.ckpt exists: the stream ran on" in text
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


def test_an_empty_state_database_beside_a_slot_stream_that_ran_on_the_connection_s_own_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    refusal, tables = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=False, slot=True)
    assert refusal is not None and "own database `rivet_state_aa` holds rivet's state (`export_state`)" in str(refusal)
    assert tables.dsn == [
        "postgresql://u:pw@rivet_state_aa.host/rivet_state_aa",
        "postgresql://u:pw@rivet_state_aa.host/rivet_state_shop",
    ]
    (tmp_path / "fresh").mkdir()
    fresh = cdc_run(tmp_path / "fresh", monkeypatch, own="rivet_state_aa", count=0, checkpoint=False, slot=True, ran=0)
    assert fresh[0] is None


def test_a_checkpoint_the_worker_cannot_stat_is_a_coded_refusal_not_a_raw_os_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkpoint = tmp_path / "state" / "shop" / "cdc" / "shop_cdc.ckpt"
    real = Path.stat

    def denied(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == checkpoint:
            raise PermissionError(13, "Permission denied", str(self))
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", denied)
    refusal, _ = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None and refusal.code == "RIVET_AIRFLOW_STATE_UNREADABLE"
    assert f"cannot tell whether {checkpoint} exists: [Errno 13] Permission denied" in str(refusal)


def test_a_checkpoint_that_is_a_directory_or_empty_is_no_evidence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refusal, _ = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None
    checkpoint = tmp_path / "state" / "shop" / "cdc" / "shop_cdc.ckpt"
    checkpoint.write_text("")
    op = cdc_operator(tmp_path / "cfg" / "shop.yaml", tmp_path / "state" / "shop")
    assert refusal_of(op) is None
    checkpoint.unlink()
    checkpoint.mkdir()
    assert refusal_of(op) is None


def test_without_psycopg2_the_state_database_is_not_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refusal, _ = cdc_run(tmp_path, monkeypatch, own="rivet_state_aa", count=0, checkpoint=True)
    assert refusal is not None
    monkeypatch.setitem(sys.modules, "psycopg2", None)
    op = cdc_operator(tmp_path / "cfg" / "shop.yaml", tmp_path / "state" / "shop")
    assert refusal_of(op) is None


def test_build_cdc_dag_and_the_source_builder_keep_one_task_id_per_table(tmp_path: Path) -> None:
    config = tmp_path / "shop.yaml"
    config.write_text(STREAM.format(name="shop", tables="orders, customers"))
    before = build_cdc_dag("rivet_shop_cdc", config=str(config), export="shop_cdc", tables=["orders", "customers"])
    after = build_source_dags(["shop"], mode="cdc", config_dir=str(tmp_path), state_root="/s", state_connection="s")
    assert sorted(before.task_ids) == sorted(after["rivet_shop_cdc"].task_ids)


def test_a_source_s_env_from_variables_and_stream_stderr_reach_its_tasks(tmp_path: Path) -> None:
    own = "  extra:\n    env_from_variables: {RIVET_SOURCE_URL: 'shop_{name}_url'}\n"
    folder = dags_folder(tmp_path, SOURCES_FILE + own, shop="a", extra="a")
    dags = build_dags_from_file(folder / "rivet_sources.yaml", operator_kwargs={"stream_stderr": False})
    assert dags["rivet_extra_cdc"].get_task("run").env_from_variables == {"RIVET_SOURCE_URL": "shop_extra_url"}
    assert dags["rivet_shop_cdc"].get_task("run").env_from_variables == {}
    assert dags["rivet_shop_cdc"].get_task("run").stream_stderr is False


def test_a_source_that_includes_tables_ends_in_a_drift_task_unless_its_drift_is_warn(tmp_path: Path) -> None:
    extra = "  loud:\n    include: [pageviews]\n  quiet:\n    include: [pageviews]\n    drift: warn\n"
    folder = dags_folder(tmp_path, SOURCES_FILE + extra, shop="a", loud="a", quiet="a")
    dags = build_dags_from_file(folder / "rivet_sources.yaml", operator_kwargs={"rivet_bin": "/x"})
    assert "drift" in dags["rivet_loud_cdc"].task_ids
    assert "drift" not in dags["rivet_quiet_cdc"].task_ids
    with pytest.raises(SourcesFileError, match="drift"):
        build_dags_from_file(
            dags_folder(tmp_path / "bad", SOURCES_FILE + "  odd:\n    drift: red\n", shop="a", odd="a") / "rivet_sources.yaml"
        )


def test_a_source_s_own_state_database_reaches_its_run_task(tmp_path: Path) -> None:
    own = "  extra:\n    state_database: custom_db\n  nodb:\n    state_database: connection\n"
    folder = dags_folder(tmp_path, SOURCES_FILE + own, shop="a", extra="a", nodb="a")
    dags = build_dags_from_file(folder / "rivet_sources.yaml")
    assert dags["rivet_extra_cdc"].get_task("run").env_from_connections["RIVET_STATE_URL"]["database"] == "custom_db"
    assert "database" not in dags["rivet_nodb_cdc"].get_task("run").env_from_connections["RIVET_STATE_URL"]


def test_a_source_with_assets_gets_an_asset_task_per_table_and_a_prefix_string_names_them(tmp_path: Path) -> None:
    own = "  plain:\n    assets: false\n  asset:\n    assets: true\n  prefixed:\n    assets: 'bigquery://eu'\n"
    folder = dags_folder(tmp_path, SOURCES_FILE + own, shop="a", plain="a", asset="a, b", prefixed="a")
    dags = build_dags_from_file(folder / "rivet_sources.yaml")
    assert not [t for t in dags["rivet_shop_cdc"].task_ids if t.startswith("assets.")]
    assert not [t for t in dags["rivet_plain_cdc"].task_ids if t.startswith("assets.")]
    assert [o.uri for o in dags["rivet_asset_cdc"].get_task("assets.b").outlets] == ["rivet://bigquery/my-project/rivet_asset/b"]
    assert dags["rivet_asset_cdc"].get_task("assets.a").upstream_task_ids == {"load.a", "compact.a"}
    assert [o.uri for o in dags["rivet_prefixed_cdc"].get_task("assets.a").outlets] == [
        "bigquery://eu/my-project/rivet_prefixed/a"
    ]


def test_a_source_with_assets_that_has_no_config_yet_is_built_with_its_init_task_alone(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, SOURCES_FILE + "  fresh:\n    assets: true\n", shop="a")
    dags = build_dags_from_file(folder / "rivet_sources.yaml")
    assert not [t for t in dags["rivet_fresh_cdc"].task_ids if t.startswith("assets.")]
    assert "init" in dags["rivet_fresh_cdc"].task_ids
