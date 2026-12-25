"""The Kubernetes live check: batch, CDC and a large load with a warehouse, each built from its config."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow_provider_rivet.dags import build_config_dag

CONFIG_DIR = Path(__file__).resolve().parent / "rivet"
PVC = {"pg_cdc_pvc": {"deployment": "local"}, "pg_cdc_eph": {"deployment": "local"}, "pg_cdc_ch": {"deployment": "local"}}
STATE_DIR = {"pg_cdc_pvc": "/rivet-state", "pg_cdc_eph": "/tmp", "pg_cdc_ch": "/tmp"}
WAREHOUSE = {"pg_big": ["rivet_s3", "rivet_clickhouse"], "pg_cdc_ch": ["rivet_s3", "rivet_clickhouse"]}

for name in ("pg_batch", "pg_cdc", "pg_cdc_pvc", "pg_cdc_eph", "pg_cdc_ch", "pg_big"):
    dag = build_config_dag(
        f"rivet_k8s_{name}",
        config=str(CONFIG_DIR / f"{name}.yaml"),
        state_dir=STATE_DIR.get(name),
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        default_args={"retry_delay": timedelta(seconds=10)},
        operator_kwargs={
            **PVC.get(name, {}),
            "env_from_connections": {"RIVET_SOURCE_URL": "rivet_source", "RIVET_STATE_URL": f"rivet_state_{name}"},
            "connections": WAREHOUSE.get(name, ["rivet_s3"]),
        },
    )
    globals()[dag.dag_id] = dag
