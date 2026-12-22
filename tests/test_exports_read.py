"""What the reader of an export takes from a config: the staging place, the stream's replica id, its checkpoints."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from airflow_provider_rivet.exports import checkpoints, server_id_of, staging_of

GCS = {"type": "gcs", "bucket": "my-bucket", "prefix": "shop/cdc/"}
BIGQUERY = {"target": "bigquery", "project": "my-project", "dataset": "rivet_shop"}


@pytest.mark.parametrize(
    ("config", "staging"),
    [
        ({}, {}),
        ({"exports": [{"destination": GCS}]}, {"bucket": "my-bucket", "prefix": "shop/cdc/"}),
        ({"exports": [{"destination": {"type": "gcs", "bucket": "b"}}]}, {"bucket": "b", "prefix": ""}),
        ({"exports": [{"destination": {"type": "gcs", "bucket": 2024, "prefix": None}}]}, {"bucket": "2024", "prefix": ""}),
        (
            {"exports": [{"destination": {"type": "s3", "bucket": "aws"}}, {"destination": GCS}]},
            {"bucket": "my-bucket", "prefix": "shop/cdc/"},
        ),
        (
            {"exports": [{"destination": {"type": "gcs"}}, {"destination": {"type": "gcs", "bucket": "b", "prefix": "p/"}}]},
            {"bucket": "b", "prefix": "p/"},
        ),
        ({"exports": [{"destination": {"type": "local", "bucket": "x"}}, {}]}, {}),
        (
            {"exports": [{"destination": GCS}, {"destination": {"type": "gcs", "bucket": "second", "prefix": "q/"}}]},
            {"bucket": "my-bucket", "prefix": "shop/cdc/"},
        ),
        ({"load": BIGQUERY}, {"project": "my-project", "dataset": "rivet_shop"}),
        ({"load": {"target": "bigquery", "project": "p"}}, {"project": "p"}),
        ({"load": {"target": "bigquery", "dataset": "d"}}, {"dataset": "d"}),
        ({"load": {"target": "clickhouse", "project": "p", "dataset": "d"}}, {}),
        ({"load": "bigquery"}, {}),
        (
            {"exports": [{"destination": GCS}], "load": BIGQUERY},
            {"bucket": "my-bucket", "prefix": "shop/cdc/", "project": "my-project", "dataset": "rivet_shop"},
        ),
        ({"exports": [{"destination": "gs://x"}, {"destination": GCS}]}, {"bucket": "my-bucket", "prefix": "shop/cdc/"}),
    ],
)
def test_the_staging_place_is_the_first_gcs_destination_and_the_bigquery_load(
    config: dict[str, Any], staging: dict[str, str]
) -> None:
    found = staging_of(config)
    assert found == staging and list(found) == list(staging)


def test_the_staging_keys_come_in_the_order_the_planner_reads_them() -> None:
    config = {"exports": [{"destination": GCS}], "load": BIGQUERY}
    assert list(staging_of(config)) == ["bucket", "prefix", "project", "dataset"]


def cdc(**cdc_block: Any) -> dict[str, Any]:
    return {"mode": "cdc", "cdc": cdc_block}


@pytest.mark.parametrize(
    ("config", "wanted"),
    [
        ({}, None),
        ({"exports": [{"mode": "full"}]}, None),
        ({"exports": [cdc(server_id=77)]}, 77),
        ({"exports": [cdc(server_id="78")]}, 78),
        ({"exports": [cdc()]}, 4271),
        ({"exports": [cdc(server_id="")]}, 4271),
        ({"exports": [cdc(server_id=0)]}, 0),
        ({"exports": [{"mode": "cdc"}]}, 4271),
        ({"exports": [{"mode": "cdc", "cdc": "x"}]}, 4271),
        ({"exports": [{"mode": "full"}, cdc(server_id=5), cdc(server_id=6)]}, 5),
        ({"exports": [{"name": "a"}, cdc(server_id=9)]}, 9),
    ],
)
def test_the_replica_id_is_the_first_cdc_export_s_or_the_default(config: dict[str, Any], wanted: int | None) -> None:
    assert server_id_of(config, 4271) == wanted


def test_the_default_replica_id_is_the_one_given() -> None:
    assert server_id_of({"exports": [{"mode": "cdc"}]}, 1) == 1


def test_a_checkpoint_is_read_by_export_name_and_relative_to_the_base(tmp_path: Path) -> None:
    config = {
        "exports": [
            {"name": "a", "cdc": {"checkpoint": "./cdc/a.ckpt"}},
            {"name": "b", "cdc": {"checkpoint": str(tmp_path / "abs.ckpt")}},
            {"name": "c", "cdc": {"checkpoint": ""}},
            {"name": "d", "cdc": "x"},
            {"name": "e"},
            {"name": 2024, "cdc": {"checkpoint": "n.ckpt"}},
        ]
    }
    assert checkpoints(config, tmp_path / "state") == {
        "a": tmp_path / "state" / "cdc" / "a.ckpt",
        "b": tmp_path / "abs.ckpt",
        "2024": tmp_path / "state" / "n.ckpt",
    }
