"""The assets a DAG's loads update: the URI of each table, the task that raises the event, and when it does not."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest
from conftest import DagRig
from rivet_shapes import load_row, load_summary
from test_dag_runs import CDC_CONFIG, FAILED, OK, REFUSED, SKIPPED

from airflow_provider_rivet._compat import AirflowSkipException, Asset
from airflow_provider_rivet.dags import add_assets, asset_uri, build_config_dag
from airflow_provider_rivet.operators import RivetAssetOperator
from airflow_provider_rivet.operators.asset_task import landed_rows, units_of

BUILD = (
    "from airflow_provider_rivet.dags import add_assets, build_cdc_dag\n"
    "dag = build_cdc_dag('{dag_id}', config={config!r}, state_dir={state!r}, export='orders_cdc', tables=['orders'], compact=False,\n"
    "    default_args={{'retries': 0}}, operator_kwargs={{'rivet_bin': {rivet!r}, 'deployment': 'local'}})\n"
    "add_assets(dag)\n"
    "if hasattr(dag, 'sync_to_db'):  # Airflow 2.10 records an event only for a dataset a parsed DAG has registered\n"
    "    dag.sync_to_db()\n"
)


def events(uri: str) -> list[dict]:
    """The `extra` of every event the asset of this URI has, oldest first."""
    from airflow.utils.session import create_session

    try:
        from airflow.models.asset import AssetEvent as Event
        from airflow.models.asset import AssetModel as Model

        link = Event.asset_id == Model.id
    except ImportError:
        from airflow.models.dataset import DatasetEvent as Event
        from airflow.models.dataset import DatasetModel as Model

        link = Event.dataset_id == Model.id
    with create_session() as session:
        return [e.extra for e in session.query(Event).join(Model, link).filter(Model.uri == uri).order_by(Event.id)]


def run(rig: DagRig, dag_id: str) -> tuple[str, dict[str, str]]:
    """Run a CDC DAG of one table with its assets over the rig's config."""
    rig.config.write_text(CDC_CONFIG.replace("clickhouse}", "clickhouse, database: analytics}"))
    source = BUILD.format(dag_id=dag_id, config=str(rig.config), state=str(rig.state_dir), rivet=str(rig.bin / "rivet"))
    return rig.run_source(dag_id, source)


URI = "rivet://clickhouse/analytics/orders"


def test_the_uri_names_the_target_the_container_the_load_block_gives_and_the_table() -> None:
    assert asset_uri({"target": "clickhouse", "database": "analytics"}, "orders") == URI
    assert asset_uri({"target": "bigquery", "project": "p", "dataset": "d"}, "orders") == "rivet://bigquery/p/d/orders"
    assert asset_uri({"target": "snowflake", "database": "db", "schema": "s"}, "t") == "rivet://snowflake/db/s/t"
    assert asset_uri({"target": "clickhouse", "database": "a b"}, "t") == "rivet://clickhouse/a%20b/t"


def test_a_prefix_replaces_the_scheme_and_the_target() -> None:
    assert asset_uri({"target": "clickhouse", "database": "analytics"}, "orders", "clickhouse://prod:8123/") == (
        "clickhouse://prod:8123/analytics/orders"
    )


def test_each_loaded_table_gets_a_task_after_its_load_and_compaction_and_the_watcher_waits_for_it(tmp_path: Path) -> None:
    config = tmp_path / "erp.yaml"
    config.write_text(
        "source: {type: sqlserver, url_env: RIVET_SOURCE_URL}\n"
        "exports:\n"
        "  - {name: orders_cdc, tables: [dbo.orders, dbo.lines], mode: cdc}\n"
        "load: {target: bigquery, project: p, dataset: d, layout: base_buffer}\n"
    )
    dag = build_config_dag("c", config=str(config))
    uris = add_assets(dag)
    assert uris == ["rivet://bigquery/p/d/dbo_orders", "rivet://bigquery/p/d/dbo_lines"]
    task = dag.get_task("assets.dbo_orders")
    assert isinstance(task, RivetAssetOperator)
    assert task.upstream_task_ids == {"load.dbo_orders", "compact.dbo_orders"}
    assert [o.uri for o in task.outlets] == [uris[0]]
    assert task.trigger_rule == "none_failed"
    assert {"assets.dbo_orders", "assets.dbo_lines"} <= dag.get_task("watcher").upstream_task_ids


def test_a_batch_export_is_loaded_into_the_table_it_names_else_its_own_name(tmp_path: Path) -> None:
    config = tmp_path / "b.yaml"
    config.write_text(
        "source: {type: postgres, url_env: X}\nload: {target: clickhouse, database: d}\n"
        "exports:\n  - {name: a, table: public.users, mode: full}\n  - {name: b, query: SELECT 1, mode: full}\n"
    )
    dag = build_config_dag("b", config=str(config))
    assert add_assets(dag) == ["rivet://clickhouse/d/public_users", "rivet://clickhouse/d/b"]
    assert dag.get_task("assets.public_users").upstream_task_ids == {"load.a"}


def test_a_dag_with_no_load_gets_no_asset_task(tmp_path: Path) -> None:
    config = tmp_path / "n.yaml"
    config.write_text("source: {type: postgres, url_env: X}\nexports:\n  - {name: a, query: SELECT 1, mode: full}\n")
    dag = build_config_dag("n", config=str(config))
    assert add_assets(dag) == [] and not [t for t in dag.task_ids if t.startswith("assets.")]


def test_a_load_that_put_rows_in_the_table_updates_the_asset_once_with_the_rows(dag_rig: DagRig) -> None:
    dag_rig.scenario(**{**dag_rig.spec, "load": {"summary": load_summary([load_row("orders_cdc", "orders", rows=7)])}})
    state, tasks = run(dag_rig, "assets_loaded")
    assert state == OK and tasks["assets.orders"] == OK
    assert events(URI) == [{"export": "orders_cdc", "table": "orders", "rows": 7}]


def test_a_load_with_nothing_new_leaves_the_asset_alone(dag_rig: DagRig) -> None:
    summary = load_summary([load_row("orders_cdc", "orders", status="skipped", skip_reason="up_to_date")])
    dag_rig.scenario(**{**dag_rig.spec, "load": {"summary": summary}})
    before = len(events(URI))
    state, tasks = run(dag_rig, "assets_up_to_date")
    assert state == OK and tasks["load.orders"] == OK and tasks["assets.orders"] == SKIPPED
    assert len(events(URI)) == before


@pytest.mark.parametrize("failing", ["run:orders_cdc", "load:orders_cdc"])
def test_a_failed_or_refused_run_leaves_the_asset_alone(dag_rig: DagRig, failing: str) -> None:
    dag_rig.scenario(**{**dag_rig.spec, failing: REFUSED})
    before = len(events(URI))
    state, tasks = run(dag_rig, f"assets_failed_{failing.split(':')[0]}")
    assert state == FAILED and tasks["assets.orders"] == "upstream_failed"
    assert len(events(URI)) == before


def unit(status: str, table: str | None = "orders", rows: int | None = 5) -> dict:
    """One unit of an XCom payload."""
    return {"export": "e", "table": table, "status": status, "rows": rows}


def test_a_loaded_or_compacted_unit_of_the_table_counts_and_adds_its_loaded_rows() -> None:
    assert landed_rows([unit("loaded", rows=5)], "orders") == 5
    assert landed_rows([unit("loaded", rows=5), unit("compacted", rows=9)], "orders") == 5
    assert landed_rows([unit("compacted", rows=9)], "orders") == 0


@pytest.mark.parametrize(
    "units",
    [
        [],
        [unit("skipped")],
        [unit("failed")],
        [unit("success")],
        [unit("loaded", rows=0)],
        [unit("loaded", table="users")],
        [unit("skipped"), unit("compacted", table="users")],
    ],
)
def test_a_unit_that_moved_nothing_or_belongs_to_another_table_is_no_new_data(units: list[dict]) -> None:
    assert landed_rows(units, "orders") is None


def test_a_unit_that_names_no_table_or_no_rows_counts_for_the_table_and_adds_none() -> None:
    assert landed_rows([unit("loaded", table=None, rows=3)], "orders") == 3
    assert landed_rows([unit("loaded", rows=None)], "orders") == 0


def test_the_units_of_one_payload_a_list_of_them_or_none_are_read() -> None:
    one, two = {"units": [unit("loaded")]}, {"units": [unit("compacted"), "junk"]}
    assert len(units_of(one)) == 1
    assert len(units_of([one, two, None])) == 2
    assert units_of(None) == [] and units_of({"command": "load"}) == []


def test_a_name_that_needs_escaping_is_percent_escaped_whole_and_an_empty_or_missing_part_is_left_out() -> None:
    assert asset_uri({"target": "clickhouse", "database": "a/b"}, "t u") == "rivet://clickhouse/a%2Fb/t%20u"
    assert asset_uri({"target": "bigquery", "project": "p", "dataset": ""}, "t") == "rivet://bigquery/p/t"
    assert asset_uri({"target": "bigquery", "project": None, "dataset": "d"}, "t") == "rivet://bigquery/d/t"
    assert asset_uri({"target": "bigquery", "dataset": "d"}, "t") == "rivet://bigquery/d/t"
    assert asset_uri({"target": "postgres", "database": "x"}, "t") == "rivet://postgres/t"
    assert asset_uri({"target": "my target"}, "t") == "rivet://my%20target/t"
    assert asset_uri({"target": "a/b"}, "t") == "rivet://a%2Fb/t"
    assert asset_uri({}, "t") == "rivet://None/t"
    assert asset_uri({"target": "clickhouse"}, "t", "") == "rivet://clickhouse/t"
    assert asset_uri({"target": "clickhouse"}, "t", "x://h//") == "x://h/t"
    assert asset_uri({"target": "clickhouse"}, "t", "x://hX/") == "x://hX/t"


def test_two_exports_of_one_table_get_a_task_each_named_after_both_and_a_compaction_is_waited_for(tmp_path: Path) -> None:
    config = tmp_path / "s.yaml"
    config.write_text(
        "source: {type: postgres, url_env: X}\nload: {target: bigquery, project: p, dataset: d, layout: base_buffer}\n"
        "exports:\n  - {name: a, table: t, mode: incremental}\n  - {name: b, table: t, mode: incremental}\n"
        "  - {name: c, table: u, mode: full}\n"
    )
    dag = build_config_dag("s", config=str(config))
    assert add_assets(dag) == ["rivet://bigquery/p/d/t", "rivet://bigquery/p/d/t", "rivet://bigquery/p/d/u"]
    assert dag.get_task("assets.a.t").upstream_task_ids == {"load.a", "compact.a"}
    assert dag.get_task("assets.b.t").upstream_task_ids == {"load.b", "compact.b"}
    assert dag.get_task("assets.u").upstream_task_ids == {"load.c"}
    assert dag.get_task("assets.u").export == "c" and dag.get_task("assets.u").table == "u"


def test_an_export_the_config_does_not_have_has_no_table_and_no_asset_task(tmp_path: Path) -> None:
    from airflow_provider_rivet.dags import build_batch_dag

    config = tmp_path / "m.yaml"
    config.write_text(
        "source: {type: postgres, url_env: X}\nload: {target: clickhouse}\nexports:\n  - {name: a, query: SELECT 1}\n"
    )
    dag = build_batch_dag("m", config=str(config), exports=["ghost"])
    assert add_assets(dag) == [] and not [t for t in dag.task_ids if t.startswith("assets.")]


class Ti:
    """The task instance an asset task reads: the XCom payloads of its upstream tasks by id."""

    def __init__(self, payloads: dict[str, Any]) -> None:
        self.payloads, self.asked = payloads, []

    def xcom_pull(self, task_ids: Any = None, key: str = "unset") -> Any:
        self.asked.append((task_ids, key))
        return [self.payloads[t] for t in task_ids if t in self.payloads]


class Events(dict):
    """`context["outlet_events"]`: an event per asset, whose `extra` the task sets."""

    def __missing__(self, key: Any) -> Any:
        self[key] = SimpleNamespace(extra=None)
        return self[key]


def asset_task(**kwargs: Any) -> RivetAssetOperator:
    """The task for table `orders` after a load and a compaction."""
    task = RivetAssetOperator(task_id="assets.orders", export="e", table="orders", outlets=[Asset(URI)], **kwargs)
    task.upstream_task_ids.update({"load.orders", "compact.orders"})
    return task


def test_the_asset_task_reads_its_upstream_payloads_sorted_by_the_default_key_and_sets_the_events_extra() -> None:
    payload = {"units": [{"table": "orders", "status": "loaded", "rows": 4}]}
    ti, events = Ti({"load.orders": payload}), Events()
    task = asset_task()
    with mock.patch.object(RivetAssetOperator, "log", new_callable=mock.PropertyMock) as log:
        result = task.execute({"ti": ti, "outlet_events": events})
    assert ti.asked == [(["compact.orders", "load.orders"], "return_value")]
    assert result == {"export": "e", "table": "orders", "rows": 4}
    assert events[task.outlets[0]].extra == result
    assert log.return_value.info.call_args.args[1:] == (result,)


def test_the_asset_task_skips_naming_the_table_and_sets_no_extra_when_nothing_landed() -> None:
    ti, events = Ti({"load.orders": {"units": [{"table": "orders", "status": "skipped", "rows": 0}]}}), Events()
    with pytest.raises(AirflowSkipException, match="orders.*no new data"):
        asset_task().execute({"ti": ti, "outlet_events": events})
    assert not events
