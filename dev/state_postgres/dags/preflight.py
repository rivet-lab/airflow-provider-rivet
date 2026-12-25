"""The preflight of a DAG whose config exists and whose state database does not: it passes, a task creates the database."""

from pathlib import Path

from airflow import DAG

from airflow_provider_rivet.operators import RivetPreflightOperator

STATE = {"conn_id": "rivet_state", "database": "rivet_state_pre"}
with DAG("pre", schedule=None) as pre:
    RivetPreflightOperator(
        task_id="preflight",
        mode="batch",
        config=str(Path(__file__).with_name("check.yaml")),
        state_dir="/opt/airflow/rivet-state/pre",
        env_from_connections={"RIVET_SOURCE_URL": "rivet_src", "RIVET_STATE_URL": STATE},
    )
