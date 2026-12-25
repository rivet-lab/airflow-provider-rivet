"""The Kubernetes live check: one batch DAG and one CDC DAG, each built from its config, tasks in ephemeral pods."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from airflow_provider_rivet.dags import build_config_dag

CONFIG_DIR = Path(__file__).resolve().parent / "rivet"

for name in ("pg_batch", "pg_cdc"):
    dag = build_config_dag(
        f"rivet_k8s_{name}",
        config=str(CONFIG_DIR / f"{name}.yaml"),
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        operator_kwargs={
            "env_from_connections": {"RIVET_SOURCE_URL": "rivet_source", "RIVET_STATE_URL": f"rivet_state_{name}"},
            "connections": ["rivet_s3"],
        },
    )
    globals()[dag.dag_id] = dag
