"""Airflow operators: thin adapters over `invocation.invoke`; none of them builds argv."""

from __future__ import annotations

from .base import XCOM_KEY, _RivetTask, airflow_connection, airflow_variable, get_connection
from .config_files import URL_SCHEMES, config_present, make_shared_folder, places
from .drift_task import RivetDriftOperator
from .init import RivetInitOperator
from .markers import RivetConfigRefused, RivetRunWatcher, RivetWaveBarrier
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
from .source import MODES, _InitFailed, check_mode, check_writable

__all__ = [
    "_InitFailed",
    "_RivetTask",
    "MODES",
    "URL_SCHEMES",
    "XCOM_KEY",
    "RivetApplyOperator",
    "RivetBaseOperator",
    "RivetCdcRunOperator",
    "RivetCompactOperator",
    "RivetConfigRefused",
    "RivetDriftOperator",
    "RivetInitOperator",
    "RivetLoadOperator",
    "RivetPlanOperator",
    "RivetPreflightOperator",
    "RivetRunOperator",
    "RivetRunWatcher",
    "RivetWaveBarrier",
    "airflow_connection",
    "airflow_variable",
    "check_mode",
    "check_writable",
    "config_present",
    "get_connection",
    "make_shared_folder",
    "places",
]
