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
