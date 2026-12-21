"""Canonical smoke DAGs: one batch DAG and one CDC DAG over the same three tables of the rivet repo's stand.

Set on the worker before the scheduler parses this file:
  RIVET_EXAMPLE_STATE_DIR  an existing directory on a host volume; state, checkpoints, plans and Parquet land under it
  RIVET_PG_URL             the batch source, e.g. postgresql://rivet:rivet@127.0.0.1:5432/rivet
  RIVET_PG_CDC_URL         the CDC source (wal_level=logical), e.g. postgresql://rivet:rivet@127.0.0.1:5434/rivet
  RIVET_BIN                optional path of the rivet binary (default: `rivet` on PATH)
  RIVET_EXAMPLE_LOAD=1     optional: the `*_ch.yaml` configs (S3 on the stand's MinIO) with a load into the stand's ClickHouse;
                           also set RIVET_SMOKE_RUN, RIVET_SMOKE_MINIO_ENDPOINT, RIVET_CLICKHOUSE_URL, RIVET_CLICKHOUSE_PASSWORD, RIVET_TEST_MINIO_AK, RIVET_TEST_MINIO_SK
"""

from __future__ import annotations

import os
from pathlib import Path

from airflow_provider_rivet.dags import build_batch_dag, build_cdc_dag

HERE = Path(__file__).resolve().parent
TABLES = ["users", "orders", "events"]
STATE_DIR = os.environ.get("RIVET_EXAMPLE_STATE_DIR")
LOAD = os.environ.get("RIVET_EXAMPLE_LOAD") == "1"
RIVET_BIN = os.environ.get("RIVET_BIN", "rivet")
SUFFIX = "_ch" if LOAD else ""
LOAD_ENV = (
    ["RIVET_SMOKE_RUN", "RIVET_CLICKHOUSE_URL", "RIVET_CLICKHOUSE_PASSWORD", "RIVET_TEST_MINIO_AK", "RIVET_TEST_MINIO_SK"]
    if LOAD
    else []
)

rivet_smoke_batch = build_batch_dag(
    "rivet_smoke_batch",
    config=os.environ.get("RIVET_EXAMPLE_SMOKE_BATCH_CONFIG", str(HERE / "configs" / f"smoke_batch{SUFFIX}.yaml")),
    state_dir=STATE_DIR and f"{STATE_DIR}/batch",
    exports=TABLES,
    load=LOAD,
    operator_kwargs={"rivet_bin": RIVET_BIN, "env_passthrough": ["RIVET_PG_URL", *LOAD_ENV]},
)

rivet_smoke_cdc = build_cdc_dag(
    "rivet_smoke_cdc",
    config=os.environ.get("RIVET_EXAMPLE_SMOKE_CDC_CONFIG", str(HERE / "configs" / f"smoke_cdc{SUFFIX}.yaml")),
    export="smoke_cdc",
    tables=TABLES,
    state_dir=STATE_DIR and f"{STATE_DIR}/cdc",
    load=LOAD,
    compact=not LOAD,
    operator_kwargs={"rivet_bin": RIVET_BIN, "env_passthrough": ["RIVET_PG_CDC_URL", *LOAD_ENV]},
)
