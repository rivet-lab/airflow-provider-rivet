"""Airflow operators: thin adapters over `invocation.invoke`; none of them builds argv."""

from __future__ import annotations

from .asset_task import RivetAssetOperator
from .base import XCOM_KEY, RivetTask, airflow_connection, get_connection
from .config_files import config_present, places
from .drift_task import RivetDriftOperator
from .init import RivetInitOperator
from .markers import RivetRunWatcher, RivetWaveBarrier
from .preflight_task import RivetPreflightOperator
from .run import (
    RivetApplyOperator,
    RivetBaseOperator,
    RivetCdcRunOperator,
    RivetCompactOperator,
    RivetLoadOperator,
    RivetPlanOperator,
    RivetRunOperator,
)

__all__ = [
    "RivetTask",
    "XCOM_KEY",
    "RivetApplyOperator",
    "RivetAssetOperator",
    "RivetBaseOperator",
    "RivetCdcRunOperator",
    "RivetCompactOperator",
    "RivetDriftOperator",
    "RivetInitOperator",
    "RivetLoadOperator",
    "RivetPlanOperator",
    "RivetPreflightOperator",
    "RivetRunOperator",
    "RivetRunWatcher",
    "RivetWaveBarrier",
    "airflow_connection",
    "config_present",
    "get_connection",
    "places",
]
