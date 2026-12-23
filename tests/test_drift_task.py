"""The `drift` task: the run loads the config, then ends red when the config differs from the sources file's include and exclude."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from airflow_provider_rivet._compat import AirflowFailException
from airflow_provider_rivet.dags import Preflight, build_source_dags
from airflow_provider_rivet.operators import RivetDriftOperator
from tests.test_source_dags import BATCH_CONFIG, CDC_CONFIG


def build(tmp_path: Path, mode: str, config: str, **kwargs: Any) -> Any:
    (tmp_path / "shop.yaml").write_text(config)
    dags = build_source_dags(
        ["shop"], mode=mode, config_dir=str(tmp_path), state_root="/st", state_connection="pg", **{"preflight": True, **kwargs}
    )
    return dags[f"rivet_shop_{mode}"]


@pytest.mark.parametrize(("mode", "config"), [("cdc", CDC_CONFIG.format(env="RIVET_SOURCE_URL")), ("batch", BATCH_CONFIG)])
def test_a_dag_with_an_include_ends_in_a_drift_task_that_waits_for_the_run_and_never_for_the_watcher(
    tmp_path: Path, mode: str, config: str
) -> None:
    dag = build(tmp_path, mode, config, include=["orders"], exclude=["audit*"])
    task = dag.get_task("drift")
    ends = {t.task_id for t in dag.tasks if t.task_id != "watcher" and not t.downstream_task_ids - {"watcher"}}
    assert ends == {"drift"}
    run = {t.task_id for t in dag.tasks} - {"drift", "watcher"}
    assert task.get_flat_relative_ids(upstream=True) == run
    assert "watcher" not in task.upstream_task_ids
    assert not task.downstream_task_ids
    assert task.trigger_rule == "none_failed"
    assert (task.include, task.exclude, task.config, task.mode) == (["orders"], ["audit*"], str(tmp_path / "shop.yaml"), mode)


@pytest.mark.parametrize(("mode", "config"), [("cdc", CDC_CONFIG.format(env="RIVET_SOURCE_URL")), ("batch", BATCH_CONFIG)])
def test_no_include_or_exclude_or_drift_warn_leaves_the_dag_as_it_was(tmp_path: Path, mode: str, config: str) -> None:
    assert "drift" not in build(tmp_path, mode, config).task_ids
    assert "drift" not in build(tmp_path, mode, config, include=["orders"], preflight=Preflight(drift="warn")).task_ids
    with pytest.raises(ValueError, match="drift"):
        build(tmp_path, mode, config, preflight=Preflight(drift="red"))


@pytest.mark.parametrize(
    ("mode", "config", "include", "exclude", "named"),
    [
        ("cdc", CDC_CONFIG.format(env="X"), ["orders"], [], "customers"),
        ("cdc", CDC_CONFIG.format(env="X"), [], ["customers"], "customers"),
        ("batch", BATCH_CONFIG, ["orders", "refunds"], [], "refunds"),
        ("batch", BATCH_CONFIG, [], ["orders"], "orders"),
    ],
)
def test_a_config_that_differs_fails_the_task_naming_the_table_and_advising_nothing_that_loses_the_checkpoint(
    tmp_path: Path, mode: str, config: str, include: list[str], exclude: list[str], named: str
) -> None:
    (tmp_path / "shop.yaml").write_text(config)
    task = RivetDriftOperator(task_id="drift", mode=mode, config=str(tmp_path / "shop.yaml"), include=include, exclude=exclude)
    with pytest.raises(AirflowFailException, match=named) as failure:
        task.execute({})
    assert str(tmp_path / "shop.yaml") in str(failure.value)


@pytest.mark.parametrize(
    ("mode", "config", "include", "exclude"),
    [
        ("cdc", CDC_CONFIG.format(env="X"), ["orders", "customers"], []),
        ("cdc", CDC_CONFIG.format(env="X"), ["*"], ["audit*"]),
        ("batch", BATCH_CONFIG, ["orders", "customers"], []),
        ("batch", BATCH_CONFIG, [], ["audit*"]),
    ],
)
def test_a_config_that_matches_the_file_passes(
    tmp_path: Path, mode: str, config: str, include: list[str], exclude: list[str]
) -> None:
    (tmp_path / "shop.yaml").write_text(config)
    task = RivetDriftOperator(task_id="drift", mode=mode, config=str(tmp_path / "shop.yaml"), include=include, exclude=exclude)
    assert task.execute({}) is None


def test_a_table_rivet_init_skipped_is_not_a_table_the_config_lacks(tmp_path: Path) -> None:
    (tmp_path / "shop.yaml").write_text(BATCH_CONFIG + "# SKIPPED refunds: no primary key\n")
    task = RivetDriftOperator(
        task_id="drift", mode="batch", config=str(tmp_path / "shop.yaml"), include=["orders", "customers", "refunds"]
    )
    assert task.execute({}) is None
