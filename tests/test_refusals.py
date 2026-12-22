"""Failures before rivet starts are coded refusals: not retried, and the refusal is in XCom (D05, D08, C1-a)."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest
from airflow.exceptions import AirflowFailException, AirflowNotFoundException
from conftest import FakeTI, Rig

from airflow_provider_rivet import capabilities
from airflow_provider_rivet.capabilities import MIN_RIVET_VERSION
from airflow_provider_rivet.operators import (
    RivetApplyOperator,
    RivetCdcRunOperator,
    RivetCompactOperator,
    RivetLoadOperator,
    RivetPlanOperator,
    RivetRunOperator,
)
from airflow_provider_rivet.preflight import PreflightRefusal, read_config


def refusal(rig: Rig, op: Any) -> tuple[str, str]:
    """Run an operator that must be refused before any rivet process; (the XCom refusal code, the exception text)."""
    ti = FakeTI(task_id=op.task_id)
    exc, ti = rig.run(op, ti)
    assert isinstance(exc, AirflowFailException), f"retried or raw: {type(exc).__name__}: {exc}"
    assert not rig.calls(), "a refused task must not start rivet"
    payload = ti.store.get((ti.task_id, "return_value"))
    assert payload is not None, "the refusal must be published to XCom before the task fails"
    assert payload["decision"] == "fail" and payload["units"] == []
    return payload["preflight_refusal"], str(exc)


def missing_connection(conn_id: str) -> Any:
    """`BaseHook.get_connection` for an id the metadata database and every secrets backend lack."""
    raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"env_from_connections": {"RIVET_PG_URL": "no_such_conn"}}, id="env_from_connections"),
        pytest.param({"env_from_connections": {"RIVET_PG_URL": ("no_such_conn", "postgresql")}}, id="env_with_scheme"),
        pytest.param({"connections": ["no_such_conn"]}, id="connections"),
    ],
)
def test_d05_a_connection_id_that_does_not_exist_is_refused_without_retry(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, kwargs: dict
) -> None:
    """D05: a missing Connection is a configuration error; it was an `AirflowNotFoundException`, retried, with no XCom."""
    monkeypatch.setattr("airflow_provider_rivet.operators.base.BaseHook.get_connection", missing_connection)
    code, text = refusal(rig, rig.operator(RivetRunOperator, export="orders", env={}, **kwargs))
    assert code == "RIVET_AIRFLOW_CONNECTION_MISSING"
    assert "no_such_conn" in text


BAD_CONFIGS = {
    "non_utf8": b"source:\n  type: postgres\nexports:\n  - name: caf\xe9\n    mode: full\n",
    "deep_nesting": b"exports: " + b"[" * 5000,
    "integer_past_the_digit_limit": b"exports:\n  - name: orders\n    page_size: " + b"9" * 5000 + b"\n",
    "exports_a_number": b"exports: 5\n",
    "exports_a_mapping": b"exports:\n  orders:\n    mode: full\n",
    "export_entry_not_a_mapping": b"exports:\n  - orders\n",
    "name_a_list": b"exports:\n  - name: [orders]\n    mode: full\n",
    "name_a_mapping": b"exports:\n  - name: {orders: 1}\n    mode: full\n",
}


@pytest.mark.parametrize("text", BAD_CONFIGS.values(), ids=BAD_CONFIGS.keys())
def test_d08_an_unreadable_or_wrongly_shaped_config_is_refused_without_retry(rig: Rig, text: bytes) -> None:
    """D08: `read_config` caught only OSError and YAMLError, so these crashed with a traceback and were retried."""
    rig.config.write_bytes(text)
    code, _ = refusal(rig, rig.operator(RivetRunOperator))
    assert code == "RIVET_AIRFLOW_CONFIG_UNREADABLE"


@pytest.mark.parametrize("text", BAD_CONFIGS.values(), ids=BAD_CONFIGS.keys())
def test_d08_the_connection_reader_and_the_preflight_read_one_config_the_same_way(rig: Rig, text: bytes) -> None:
    """D08: `_config_doc` swallowed what `read_config` refused (or crashed on), so the two readers disagreed."""
    rig.config.write_bytes(text)
    op = rig.operator(RivetRunOperator, connections=["gcs"])
    with pytest.raises(PreflightRefusal) as connections:
        op._config_doc()
    with pytest.raises(PreflightRefusal) as preflight:
        read_config(str(rig.config))
    assert connections.value.code == preflight.value.code == "RIVET_AIRFLOW_CONFIG_UNREADABLE"


def test_d08_a_version_probe_that_times_out_is_refused_without_retry(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """D08: `rivet --version` timing out raised `TimeoutExpired`, which the preflight did not catch."""
    monkeypatch.setattr(capabilities, "PROBE_TIMEOUT", 0.5, raising=False)
    rig.scenario(probe_broken={"--version": "hang"})
    code, text = refusal(rig, rig.operator(RivetRunOperator, export="orders"))
    assert code == "RIVET_AIRFLOW_BINARY_BROKEN"
    assert "--version" in text


def test_a_binary_that_is_there_but_fails_its_version_probe_is_broken_not_missing(rig: Rig, tmp_path: Path) -> None:
    """#150: a binary on the PATH whose `--version` exits non-zero is RIVET_AIRFLOW_BINARY_BROKEN, with its own remedy."""
    broken = tmp_path / "rivet-broken"
    broken.write_text(f"#!{sys.executable}\nimport sys\nsys.exit(3)\n")
    broken.chmod(0o755)
    op = rig.operator(RivetRunOperator, export="orders")
    op.rivet_bin = str(broken)
    code, text = refusal(rig, op)
    assert code == "RIVET_AIRFLOW_BINARY_BROKEN"
    need = ".".join(map(str, MIN_RIVET_VERSION))
    assert "is installed but does not answer its probes" in text
    assert f"reinstall rivet {need} or newer, or point `rivet_bin` at a binary that runs `--version`" in text
    assert "install rivet" not in text.replace("reinstall rivet", "")


# ---- `-p` is a flag of rivet run / plan / check only (0.32.2): the others refuse it as clap does ----

PARAM_SPELLINGS = [["-p", "day=2026-10-20"], ["-pday=2026-10-20"], ["--param", "day=2026-10-20"], ["--param=day=2026-10-20"]]


@pytest.mark.parametrize("extra_args", PARAM_SPELLINGS, ids=lambda a: a[0])
@pytest.mark.parametrize("cls", [RivetLoadOperator, RivetCompactOperator, RivetApplyOperator], ids=lambda c: c.__name__)
def test_a_param_given_to_a_task_whose_rivet_subcommand_has_no_p_is_refused_before_rivet_starts(
    rig: Rig, cls: Any, extra_args: list[str]
) -> None:
    """`rivet load -p ...` ends `unexpected argument '-p' found` (exit 2) after a lock and a copy of the config:
    the operator names the subcommands that take it and starts nothing."""
    code, text = refusal(rig, rig.operator(cls, export="orders", extra_args=extra_args))
    assert code == "RIVET_AIRFLOW_PARAM_NOT_ACCEPTED"
    assert "run, plan and check" in text and "env=" in text
    # the remedy names the operators that do take it, spelled as the classes are, and the `${name}` it is about
    assert "RivetRunOperator, RivetCdcRunOperator and RivetPlanOperator" in text and "`${name}`" in text


@pytest.mark.parametrize("extra_args", PARAM_SPELLINGS, ids=lambda a: a[0])
@pytest.mark.parametrize("cls", [RivetRunOperator, RivetCdcRunOperator, RivetPlanOperator], ids=lambda c: c.__name__)
def test_a_param_given_to_run_cdc_run_and_plan_still_reaches_rivet(rig: Rig, cls: Any, extra_args: list[str]) -> None:
    extra = {"plan_file": str(rig.tmp / "pg.plan.json")} if cls is RivetPlanOperator else {"export": "orders"}
    rig.scenario(plan_list=[{"export_name": "orders"}])
    rig.run(rig.operator(cls, extra_args=extra_args, **extra))
    [argv] = [c["argv"] for c in rig.calls() if c["argv"][0] in ("run", "plan")]
    assert any(argv[i : i + len(extra_args)] == extra_args for i in range(len(argv))), argv
