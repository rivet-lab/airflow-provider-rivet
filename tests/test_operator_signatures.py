"""The arguments RivetBaseOperator spells out for RivetTask stay the same ones, and Airflow's default_args reach both."""

from __future__ import annotations

import inspect
from datetime import datetime

import pytest

from airflow_provider_rivet._compat import DAG
from airflow_provider_rivet.operators import RivetRunOperator
from airflow_provider_rivet.operators.base import RivetTask, TaskSettings
from airflow_provider_rivet.operators.run import RivetBaseOperator


def named(cls: type) -> dict[str, inspect.Parameter]:
    """The named parameters of a class's own `__init__`."""
    return {n: p for n, p in inspect.signature(cls.__init__).parameters.items() if p.kind is p.KEYWORD_ONLY}


def test_the_arguments_of_the_base_task_are_spelled_out_alike_by_the_run_operators() -> None:
    base, run = named(RivetTask), named(RivetBaseOperator)
    assert set(base) <= set(run)
    assert {n: (p.default, p.annotation) for n, p in base.items()} == {n: (run[n].default, run[n].annotation) for n in base}


def test_the_settings_object_holds_exactly_the_arguments_of_the_base_task() -> None:
    assert set(inspect.signature(TaskSettings).parameters) == set(named(RivetTask))


def test_a_default_arg_reaches_an_argument_of_the_base_task_and_one_of_the_run_operator() -> None:
    with DAG("d", start_date=datetime(2024, 1, 1), schedule=None, default_args={"rivet_bin": "other-rivet", "lock_wait": 5}):
        task = RivetRunOperator(task_id="t", config="c.yaml", export="orders")
    assert (task.rivet_bin, task.lock_wait) == ("other-rivet", 5)


def test_a_task_refuses_a_cloud_it_does_not_know_and_a_variable_set_twice() -> None:
    with pytest.raises(ValueError, match="cloud_credentials names"):
        RivetRunOperator(task_id="t", config="c.yaml", export="orders", cloud_credentials=["nowhere"])
    with pytest.raises(ValueError, match=r"both set \['A'\]"):
        RivetRunOperator(task_id="t", config="c.yaml", export="orders", env={"A": "1"}, env_from_variables={"A": "k"})
