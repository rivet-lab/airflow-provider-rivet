"""DAG builders: TaskGroups are the picture, dependencies run per table, and a watcher fails the run on any failure."""

from __future__ import annotations

from .assets import add_assets, asset_uri
from .batch import build_batch_dag, read_plan_layout
from .cdc import build_cdc_dag
from .common import RUN_ONLY, task_name
from .config import build_config_dag
from .from_file import build_dags_from_file
from .source_dags import Preflight, build_source_dags

__all__ = [
    "add_assets",
    "asset_uri",
    "Preflight",
    "RUN_ONLY",
    "build_batch_dag",
    "build_cdc_dag",
    "build_config_dag",
    "build_dags_from_file",
    "build_source_dags",
    "read_plan_layout",
    "task_name",
]
