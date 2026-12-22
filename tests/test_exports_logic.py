"""The MySQL replica id a config's first CDC export names, and what stands in for it."""

from __future__ import annotations

from airflow_provider_rivet.exports import server_id_of


def test_the_replica_id_is_the_one_the_first_cdc_export_names() -> None:
    config = {"exports": [{"name": "a", "mode": "cdc", "cdc": {"server_id": 4242}}]}
    assert server_id_of(config, 7) == 4242


def test_a_cdc_export_without_a_replica_id_gets_the_default() -> None:
    config = {"exports": [{"name": "a", "mode": "cdc", "cdc": {"checkpoint": "a.json"}}]}
    assert server_id_of(config, 7) == 7


def test_a_config_without_a_cdc_export_has_no_replica_id() -> None:
    config = {"exports": [{"name": "a", "mode": "full"}]}
    assert server_id_of(config, 7) is None


def test_an_engine_is_found_by_its_name_and_an_unknown_name_has_none() -> None:
    from airflow_provider_rivet.checks.engines import ENGINES, by_name

    assert by_name(ENGINES[0].name) is ENGINES[0]
    assert by_name("no-such-engine") is None


def test_path_exists_refuses_with_the_code_it_is_given_when_the_path_cannot_be_searched() -> None:
    import errno

    import pytest

    from airflow_provider_rivet.codes import Code
    from airflow_provider_rivet.fsutil import path_exists
    from airflow_provider_rivet.preflight import PreflightRefusal

    class Locked:
        def stat(self) -> None:
            raise OSError(errno.EACCES, "Permission denied")

        def __str__(self) -> str:
            return "/locked/x"

    with pytest.raises(PreflightRefusal, match="cannot tell whether /locked/x exists") as refused:
        path_exists(Locked(), Code.STATE_DIR_DIFFERS)  # type: ignore[arg-type]
    assert refused.value.code == Code.STATE_DIR_DIFFERS
