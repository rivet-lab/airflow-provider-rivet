"""examples/rivet_smoke.py and dev/smoke.py: the canonical smoke DAGs over three tables, batch and CDC."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def load(name: str, path: Path):
    """Import a file of the repo that is no package module."""
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def example(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("RIVET_EXAMPLE_STATE_DIR", str(tmp_path))
    monkeypatch.delenv("RIVET_EXAMPLE_LOAD", raising=False)
    return load("rivet_smoke", ROOT / "examples" / "rivet_smoke.py")


def test_the_batch_dag_extracts_each_of_the_three_tables_into_its_own_state_folder(example, tmp_path: Path) -> None:
    dag = example.rivet_smoke_batch
    assert {t.task_id for t in dag.tasks} >= {f"apply.{t}" for t in example.TABLES}
    assert dag.get_task("apply.users").state_dir == f"{tmp_path}/batch"


def test_the_cdc_dag_drains_one_stream_of_the_three_tables_into_its_own_state_folder(example, tmp_path: Path) -> None:
    dag = example.rivet_smoke_cdc
    run = dag.get_task("run")
    assert (run.export, run.state_dir) == ("smoke_cdc", f"{tmp_path}/cdc")


def test_load_and_compact_are_added_only_when_asked(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, example) -> None:
    assert not [t for t in example.rivet_smoke_cdc.tasks if t.task_id.startswith(("load.", "compact."))]
    monkeypatch.setenv("RIVET_EXAMPLE_LOAD", "1")
    loaded = load("rivet_smoke_load", ROOT / "examples" / "rivet_smoke.py")
    assert {f"load.{t}" for t in loaded.TABLES} <= {t.task_id for t in loaded.rivet_smoke_cdc.tasks}


def test_a_table_without_parquet_is_named_missing(tmp_path: Path) -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    (tmp_path / "batch" / "users").mkdir(parents=True)
    (tmp_path / "batch" / "users" / "part.parquet").write_bytes(b"x")
    (tmp_path / "cdc" / "smoke_cdc" / "orders").mkdir(parents=True)
    (tmp_path / "cdc" / "smoke_cdc" / "orders" / "part.parquet").write_bytes(b"x")
    assert smoke.parquet_missing(tmp_path, "rivet_smoke_batch", ["users", "orders"]) == ["orders"]
    assert smoke.parquet_missing(tmp_path, "rivet_smoke_cdc", ["users", "orders"]) == ["users"]


def test_the_batch_check_uses_the_config_queries_and_the_cdc_check_reads_each_whole_table() -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    batch = smoke.source_queries("rivet_smoke_batch", ["users", "orders", "events"])
    assert set(batch) == {"users", "orders", "events"} and batch["events"].endswith("FROM events")
    assert smoke.source_queries("rivet_smoke_cdc", ["users"]) == {"users": "SELECT * FROM users"}


def test_the_rendered_configs_hold_no_placeholder_and_the_example_reads_them(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    monkeypatch.setenv("RIVET_SMOKE_MINIO_ENDPOINT", "http://127.0.0.1:9100")
    monkeypatch.setenv("RIVET_CLICKHOUSE_URL", "http://127.0.0.1:28123")
    for kind in ("BATCH", "CDC"):
        monkeypatch.setenv(f"RIVET_EXAMPLE_SMOKE_{kind}_CONFIG", "restored")
    smoke.render_configs(tmp_path, "ab12")
    for kind in ("batch", "cdc"):
        text = (tmp_path / "configs" / f"smoke_{kind}_ch.yaml").read_text()
        assert "${" not in text and 'endpoint: "http://127.0.0.1:9100"' in text and "ab12/" in text
        assert os.environ[f"RIVET_EXAMPLE_SMOKE_{kind.upper()}_CONFIG"] == str(tmp_path / "configs" / f"smoke_{kind}_ch.yaml")


def test_the_fingerprint_comes_from_the_verify_export_of_the_rivet_checkout_in_rivet_src(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    home = tmp_path / "dev" / "correctness"
    home.mkdir(parents=True)
    (home / "verify_export.py").write_text("MARK = 'from the checkout'\n")
    monkeypatch.setenv("RIVET_SRC", str(tmp_path))
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    assert smoke.load_verify_export().MARK == "from the checkout"


@pytest.fixture
def engines():
    return load("smoke_engines", ROOT / "dev" / "smoke_engines.py")


def test_an_engine_list_names_known_engines_once_each(engines) -> None:
    assert engines.parse_engines("postgres, mysql") == ["postgres", "mysql"]
    for bad in ("", "db2", "mysql,mysql"):
        with pytest.raises(SystemExit, match="--engines takes a comma list"):
            engines.parse_engines(bad)


def test_a_source_url_is_the_variable_of_the_engine_else_the_stand_default(engines, monkeypatch: pytest.MonkeyPatch) -> None:
    mysql = engines.ENGINES["mysql"]
    monkeypatch.delenv("RIVET_SMOKE_MYSQL_CDC_URL", raising=False)
    assert engines.source_url(mysql, "cdc").endswith("127.0.0.1:3307/rivet")
    monkeypatch.setenv("RIVET_SMOKE_MYSQL_CDC_URL", "mysql://u:p@db:3999/x")
    assert engines.source_url(mysql, "cdc") == "mysql://u:p@db:3999/x"
    with pytest.raises(SystemExit, match="oracle has no cdc source"):
        engines.source_url(engines.ENGINES["oracle"], "cdc")


@pytest.mark.parametrize("name", ["mysql", "mssql", "oracle", "mongo"])
def test_a_batch_config_has_an_export_per_table_in_the_engines_own_shape(engines, name: str) -> None:
    spec = engines.ENGINES[name]
    dest = {t: {"type": "local", "path": f"./{t}/"} for t in engines.TABLES}
    config = yaml.safe_load(engines.render_config(spec, "batch", dest, None, engines.TABLES))
    assert config["source"]["url_env"] == "RIVET_SMOKE_BATCH_URL" and config["source"]["type"] == spec.source_type
    assert [e["name"] for e in config["exports"]] == engines.TABLES
    first, second = config["exports"][0], config["exports"][1]
    if spec.collections:
        assert (first["table"], first["mode"]) == ("users", "full") and "query" not in first and "tls" not in config["source"]
    else:
        assert first["query"] == f"SELECT {', '.join(engines.columns_of(spec, 'users'))} FROM users"
        assert (second["mode"], second["cursor_column"].lower()) == ("incremental", "updated_at")


def test_a_cdc_config_is_one_snapshot_stream_with_the_keys_of_its_engine(engines) -> None:
    dest = {"smoke_cdc": {"type": "local", "path": "./smoke_cdc/"}}
    streams = {}
    for name in ("mysql", "mssql", "mongo"):
        spec = engines.ENGINES[name]
        config = yaml.safe_load(engines.render_config(spec, "cdc", dest, None, list(spec.cdc_tables)))
        (export,) = config["exports"]
        assert export["mode"] == "cdc" and export["cdc"]["initial"] == "snapshot" and export["cdc"]["until_current"] is True
        streams[name] = export
    assert streams["mysql"]["tables"] == engines.TABLES and streams["mysql"]["cdc"]["server_id"] == 9921
    assert (streams["mssql"]["table"], streams["mssql"]["cdc"]["capture_instance"]) == (
        "users",
        "dbo_users",
    ) and "tables" not in streams["mssql"]
    assert "slot" not in streams["mongo"]["cdc"]


def test_a_load_block_reaches_the_config_as_given(engines) -> None:
    load = {"target": "clickhouse", "database": "smoke_batch"}
    dest = {t: {"type": "s3"} for t in engines.TABLES}
    config = yaml.safe_load(engines.render_config(engines.ENGINES["mysql"], "batch", dest, load, engines.TABLES))
    assert config["load"] == load


@pytest.mark.parametrize(
    ("name", "quoted", "length", "number"),
    [
        ("mssql", "[id]", "LEN(", "DECIMAL(38,6)"),
        ("oracle", "COUNT(id)", "LENGTH(", "NUMBER(38,6)"),
        ("mysql", "`id`", "LENGTH(", "DECIMAL(38,6)"),
        ("postgres", '"id"', "LENGTH(", "NUMERIC"),
    ],
)
def test_the_fingerprint_expressions_follow_the_dialect_and_the_aliases_of_verify_export(
    engines, name: str, quoted: str, length: str, number: str
) -> None:
    exprs = dict(engines.exprs_for(engines.ENGINES[name], [("id", "INTEGER"), ("name", "VARCHAR"), ("at", "TIMESTAMP")], "id"))
    assert list(exprs) == ["rows", "distinct_id", "nn_id", "sum_id", "nn_name", "len_name", "nn_at"]
    assert quoted in exprs["nn_id"] + exprs["distinct_id"] and length in exprs["len_name"] and number in exprs["sum_id"]


def test_a_native_fingerprint_maps_the_cells_the_source_returns_onto_the_aliases(
    engines, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []

    def fake(engine, url, sql):
        seen.append(sql)
        return ["noise", "3|3|3|6|3|"]

    monkeypatch.setattr(engines, "run_native", fake)
    got = engines.native_fingerprint(
        engines.ENGINES["mssql"], "u", "SELECT id, name FROM users", [("id", "INTEGER"), ("name", "VARCHAR")], "id"
    )
    assert list(got) == ["rows", "distinct_id", "nn_id", "sum_id", "nn_name", "len_name"]
    assert (got["rows"], got["sum_id"], got["nn_name"], got["len_name"]) == (3.0, 6.0, 3.0, None)
    assert "FROM (SELECT id, name FROM users) smoke_src" in seen[0]
    monkeypatch.setattr(engines, "run_native", lambda *a: ["1|2"])
    with pytest.raises(SystemExit, match="fingerprint cells"):
        engines.native_fingerprint(engines.ENGINES["mssql"], "u", "q", [("id", "INTEGER"), ("name", "VARCHAR")], "id")


def test_two_fingerprint_cells_are_the_same_number_to_a_billionth(engines) -> None:
    assert engines.close(1.0, 1.0 + 1e-12) and not engines.close(1.0, 1.001)
    assert engines.close(None, None) and not engines.close(None, 0.0)


def test_a_one_table_sql_server_stream_has_no_folder_per_table(tmp_path: Path) -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    assert smoke.output_of("rivet_smoke_cdc", "users", "mssql") == "smoke_cdc"
    assert smoke.output_of("rivet_smoke_cdc", "users") == "smoke_cdc/users"
    (tmp_path / "cdc" / "smoke_cdc" / "snapshot").mkdir(parents=True)
    (tmp_path / "cdc" / "smoke_cdc" / "snapshot" / "p.parquet").write_bytes(b"x")
    assert smoke.parquet_missing(tmp_path, "rivet_smoke_cdc", ["users"], "mssql") == []
    assert smoke.parquet_missing(tmp_path, "rivet_smoke_cdc", ["users"]) == ["users"]


def test_an_oracle_config_names_its_columns_in_upper_case_and_the_other_engines_in_lower_case(engines) -> None:
    dest = {t: {"type": "local", "path": f"./{t}/"} for t in engines.TABLES}
    oracle = yaml.safe_load(engines.render_config(engines.ENGINES["oracle"], "batch", dest, None, engines.TABLES))
    assert oracle["exports"][0]["query"].startswith("SELECT ID, NAME")
    assert oracle["exports"][1]["cursor_column"] == "UPDATED_AT"
    assert engines.columns_of(engines.ENGINES["mysql"], "events") == ["id", "user_id", "event_type", "created_at"]


def test_a_numeric_sum_is_taken_in_decimal_so_the_order_of_the_rows_cannot_move_it() -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    out = dict(smoke.exact_sums([("rows", "count(*)"), ("sum_balance", 'round(sum(try_cast("balance" AS DOUBLE)), 6)')]))
    assert out["rows"] == "count(*)" and out["sum_balance"].startswith("CAST(sum(")


def test_mongo_is_fingerprinted_on_its_id_and_the_fields_read_out_of_the_json_document(engines) -> None:
    exprs = dict(engines.mongo_exprs("orders"))
    assert list(exprs) == [
        "rows",
        "distinct__id",
        "nn__id",
        "nn_document",
        "nn_user_id",
        "sum_user_id",
        "nn_quantity",
        "sum_quantity",
        "nn_price",
        "sum_price",
        "nn_product",
        "len_product",
    ]
    assert exprs["sum_price"].startswith("sum(try_cast(")
    assert exprs["len_product"] == "sum(length(json_extract_string(document, '$.product')))"


def test_a_failure_while_comparing_is_a_fail_line_and_not_an_abort(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")

    def boom(*args, **kwargs):
        raise RuntimeError("source went away")

    monkeypatch.setattr(smoke, "run_engine", boom)
    assert smoke.main(["--engines", "mysql"]) == 1
    assert "smoke mysql: FAIL (RuntimeError: source went away)" in capsys.readouterr().out


def test_a_rivet_too_old_to_load_a_mongodb_stream_is_refused_with_the_version_that_can(engines, tmp_path: Path) -> None:
    old = tmp_path / "rivet-old"
    old.write_text("#!/bin/sh\necho 'rivet 0.32.2 (abc1234)'\n")
    old.chmod(0o755)
    assert engines.rivet_version(str(old)) == (0, 32, 2)
    with pytest.raises(SystemExit, match=r"needs rivet 0\.34\.0"):
        engines.require_rivet(engines.ENGINES["mongo"], str(old))
    engines.require_rivet(engines.ENGINES["mysql"], str(old))


def test_the_verdict_names_only_the_checks_that_ran() -> None:
    smoke = load("smoke", ROOT / "dev" / "smoke.py")
    failed = smoke.verdict_text("failed", [], {})
    assert "failed" in failed and "not compared" in failed and "Parquet" not in failed and "fingerprint differs" not in failed
    missing = smoke.verdict_text("success", ["orders"], {})
    assert "orders" in missing and "not compared" in missing and "fingerprint differs" not in missing
    differs = smoke.verdict_text("success", [], {"users": [("count", 3, 2)]})
    assert "fingerprint differs" in differs and "users" in differs and "not compared" not in differs
    clean = smoke.verdict_text("success", [], {})
    assert "every table" in clean and "differs" not in clean and "no Parquet" not in clean
