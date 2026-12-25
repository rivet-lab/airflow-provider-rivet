"""A hand-written batch DAG on PostgreSQL state: the database is named in the task and nobody creates it."""

from pathlib import Path

from airflow_provider_rivet.dags import build_batch_dag

STATE = {"conn_id": "rivet_state", "database": "rivet_state_check"}
check = build_batch_dag(
    "check",
    config=str(Path(__file__).with_name("check.yaml")),
    state_dir="/opt/airflow/rivet-state/check",
    exports=["customers"],
    load=False,
    operator_kwargs={"env_from_connections": {"RIVET_SOURCE_URL": "rivet_src", "RIVET_STATE_URL": STATE}},
)
