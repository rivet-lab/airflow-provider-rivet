"""How a sources file's DAGs get their `preflight` task and the stderr setting."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from airflow_provider_rivet.dags import SOURCE_ENV, build_dags_from_file
from tests.test_dags_from_file import SOURCES_FILE, dags_folder, parse


def built(tmp_path: Path, extra: str = "", **kwargs: Any) -> dict[str, Any]:
    folder = dags_folder(tmp_path, SOURCES_FILE.replace("defaults:\n", f"defaults:\n{extra}"), shop="a, b", billing="c")
    return {k: v for k, v in build_dags_from_file(folder / "rivet_sources.yaml", **kwargs).items()}


def test_the_default_of_a_source_is_a_preflight_task_and_the_file_can_turn_it_off(tmp_path: Path) -> None:
    assert "preflight" in built(tmp_path)["rivet_shop_cdc"].task_ids
    assert "preflight" not in built(tmp_path / "off", "  preflight: false\n")["rivet_shop_cdc"].task_ids


def test_the_preflight_task_before_init_gets_the_source_s_own_config_state_folder_and_init_arguments(tmp_path: Path) -> None:
    dag = parse(dags_folder(tmp_path))["rivet_shop_cdc"]
    check, init = dag.get_task("preflight"), dag.get_task("init")
    assert check.mode == "cdc" and check.source_env == SOURCE_ENV and init.source_env == SOURCE_ENV
    assert check.config == str(tmp_path / "dags" / "rivet" / "shop.yaml")
    assert check.state_dir == "/opt/airflow/rivet-state/shop"
    assert check.init_args == init.init_args and check.init_args


def test_the_preflight_task_of_a_written_config_takes_its_config_and_state_folder_and_no_source_env(tmp_path: Path) -> None:
    check = built(tmp_path)["rivet_shop_cdc"].get_task("preflight")
    assert check.source_env is None and check.config == str(tmp_path / "dags" / "rivet" / "shop.yaml")
    assert check.state_dir == "/opt/airflow/rivet-state/shop" and check.mode == "cdc"


def test_the_preflight_task_of_a_written_config_reads_the_source_and_the_state_with_their_connections(tmp_path: Path) -> None:
    check = built(tmp_path)["rivet_shop_cdc"].get_task("preflight")
    assert sorted(check.env_from_connections) == [SOURCE_ENV, "RIVET_STATE_URL"]


def test_the_operator_arguments_reach_the_preflight_task_without_a_retry(tmp_path: Path) -> None:
    check = built(tmp_path, operator_kwargs={"rivet_bin": "/opt/rivet", "retries": 3})["rivet_shop_cdc"].get_task("preflight")
    assert check.rivet_bin == "/opt/rivet" and check.retries == 0


@pytest.mark.parametrize(
    ("kwargs", "extra", "expected"),
    [
        ({}, "", True),
        ({"operator_kwargs": {"stream_stderr": False}}, "", False),
        ({"operator_kwargs": {"stream_stderr": False}}, "  stream_stderr: true\n", True),
        ({}, "  stream_stderr: false\n", False),
    ],
)
def test_stderr_is_streamed_unless_the_file_or_the_caller_says_not_and_the_file_wins(
    tmp_path: Path, kwargs: dict[str, Any], extra: str, expected: bool
) -> None:
    assert built(tmp_path, extra, **kwargs)["rivet_shop_cdc"].get_task("run").stream_stderr is expected
