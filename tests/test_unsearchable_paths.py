"""A path the worker cannot `stat` after the preflight (a folder it may not search) is a coded refusal or a named ledger
error, never a raw `PermissionError`, and reads the same on every Python (3.14's `Path.exists` swallows EACCES) (#150)."""

from __future__ import annotations

import errno
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from airflow.exceptions import AirflowFailException
from conftest import Rig, says
from test_preflight import with_query_file

from airflow_provider_rivet.invocation import crashed_retry_allowed
from airflow_provider_rivet.operators import RivetPlanOperator, RivetRunOperator

LAYOUT_CAMPAIGN = {
    "waves": [{"wave": 1, "exports": ["orders", "users"]}],
    "ordered_exports": [{"export_name": "orders", "cost_class": "low"}, {"export_name": "users", "cost_class": "low"}],
}


def deny(monkeypatch: pytest.MonkeyPatch, path: Path, code: int = errno.EACCES) -> None:
    """Make this process's `stat` of `path` fail with `code`, as it does under a folder the worker may not search; the
    fake rivet, another process, still reads it."""
    real: Callable[..., Any] = Path.stat

    def stat(self: Path, *args: Any, **kwargs: Any) -> Any:
        if self == path:
            raise OSError(code, "Permission denied" if code == errno.EACCES else "Input/output error", str(self))
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)


def test_a_query_file_the_worker_cannot_stat_is_a_coded_refusal_with_the_permission_remedy(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    (rig.config_dir / "sql").mkdir()
    query = rig.config_dir / "sql" / "orders.sql"
    query.write_text("SELECT 1")
    with_query_file(rig)
    deny(monkeypatch, query)
    exc, ti = rig.run(rig.operator(RivetRunOperator, export="orders"))
    assert isinstance(exc, AirflowFailException) and not rig.calls()
    assert ti.store[("task", "return_value")]["preflight_refusal"] == "RIVET_AIRFLOW_QUERY_FILE"
    text = rig.events("rivet.refused")[-1]["text"]
    assert f"cannot tell whether {query} exists: [Errno {errno.EACCES}] Permission denied" in text
    assert "give the worker's user search permission on every directory" in text


def test_a_query_file_stat_that_fails_otherwise_names_its_errno_without_the_permission_remedy(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    (rig.config_dir / "sql").mkdir()
    query = rig.config_dir / "sql" / "orders.sql"
    query.write_text("SELECT 1")
    with_query_file(rig)
    deny(monkeypatch, query, errno.EIO)
    exc, ti = rig.run(rig.operator(RivetRunOperator, export="orders"))
    assert isinstance(exc, AirflowFailException)
    assert ti.store[("task", "return_value")]["preflight_refusal"] == "RIVET_AIRFLOW_QUERY_FILE"
    text = rig.events("rivet.refused")[-1]["text"]
    assert f"[Errno {errno.EIO}] {os.strerror(errno.EIO)}; see " in text and "search permission" not in text


def test_a_query_file_that_is_a_directory_is_not_a_file_beside_the_config(rig: Rig) -> None:
    (rig.config_dir / "sql" / "orders.sql").mkdir(parents=True)
    with_query_file(rig)
    exc, ti = rig.run(rig.operator(RivetRunOperator, export="orders"))
    assert isinstance(exc, AirflowFailException) and not rig.calls()
    assert ti.store[("task", "return_value")]["preflight_refusal"] == "RIVET_AIRFLOW_QUERY_FILE"
    assert "is not a file beside the config" in rig.events("rivet.refused")[-1]["text"]


def test_a_plan_file_the_worker_cannot_stat_is_a_coded_refusal_and_is_left_as_it_was(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = rig.tmp / "pg.plan.json"
    target.write_text('["old"]')
    layout = [{"export_name": n, "prioritization": {"campaign": LAYOUT_CAMPAIGN}} for n in ("orders", "users")]
    rig.scenario(plan_list=layout)
    deny(monkeypatch, target)
    exc, ti = rig.run(rig.operator(RivetPlanOperator, plan_file=str(target)))
    assert isinstance(exc, AirflowFailException)
    assert [c["argv"][0] for c in rig.calls()] == ["plan"]
    assert ti.store[("task", "return_value")]["preflight_refusal"] == "RIVET_AIRFLOW_PLAN_FILE"
    assert f"cannot tell whether {target} exists: [Errno {errno.EACCES}]" in rig.events("rivet.refused")[-1]["text"]
    assert json.loads(target.read_text()) == ["old"]
    assert sorted(p.name for p in target.parent.glob(f"{target.name}.*.tmp")) == []


def test_a_crash_ledger_the_worker_cannot_stat_grants_no_retry_and_names_the_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = tmp_path / "crashed" / "ledger"
    ledger.parent.mkdir()
    ledger.write_text("[[1, 3]]")
    deny(monkeypatch, ledger)
    allowed, why = crashed_retry_allowed(ledger, 2, 3, 5)
    assert allowed is False
    assert says(why, f"crashed ledger {ledger}", "(PreflightRefusal)", "no crash retry")
    assert ledger.read_text() == "[[1, 3]]"


def test_a_plan_file_folder_the_worker_cannot_write_is_a_coded_refusal_and_the_cleanup_hides_nothing(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = rig.tmp / "plans" / "pg.plan.json"
    target.parent.mkdir()
    real_open, real_unlink = os.open, Path.unlink

    def no_open(path: Any, *args: Any, **kwargs: Any) -> int:
        if str(path).startswith(str(target.parent)):
            raise PermissionError(errno.EACCES, "Permission denied", str(path))
        return real_open(path, *args, **kwargs)

    def no_unlink(self: Path, *args: Any, **kwargs: Any) -> None:
        if self.parent == target.parent:
            raise PermissionError(errno.EACCES, "Permission denied", str(self))
        real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(os, "open", no_open)
    monkeypatch.setattr(Path, "unlink", no_unlink)
    exc, ti = rig.run(rig.operator(RivetPlanOperator, plan_file=str(target)))
    assert isinstance(exc, AirflowFailException) and not rig.calls()
    assert ti.store[("task", "return_value")]["preflight_refusal"] == "RIVET_AIRFLOW_PLAN_FILE"
    text = rig.events("rivet.refused")[-1]["text"]
    assert f"cannot write {target.parent}" in text and "[Errno 13] Permission denied" in text
    assert f"give the worker's user write and search permission on {target.parent}" in text
    assert any("could not remove" in e.get("text", "") for e in rig.events("rivet.warning"))
