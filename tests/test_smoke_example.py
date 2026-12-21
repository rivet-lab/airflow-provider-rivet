"""examples/rivet_smoke.py and dev/smoke.py: the canonical smoke DAGs over three tables, batch and CDC."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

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
