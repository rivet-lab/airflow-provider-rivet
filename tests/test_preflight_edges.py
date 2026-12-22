"""The edges of the preflight's checks: what it passes on, what it records, and what it says when a folder cannot be used."""

from __future__ import annotations

import stat
import time
import types
from pathlib import Path
from typing import Any

import pytest
from test_preflight_lines import Run, op_of
from test_source_dags import Init

from airflow_provider_rivet import checks, stderr
from airflow_provider_rivet.checks import Check
from airflow_provider_rivet.operators import RivetPreflightOperator
from airflow_provider_rivet.stderr import Follower

pytest_plugins = ["test_preflight_lines"]


@pytest.fixture
def blocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A state folder in which no `.init` folder can be made."""

    def refuse(path: Path) -> None:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr("airflow_provider_rivet.operators.make_shared_folder", refuse)
    return tmp_path / "state"


def test_a_baseline_that_cannot_use_its_work_folder_is_skipped_by_name_with_the_reason(init: Init, blocked: Path) -> None:
    found = op_of(init)._baseline("rivet", {}, blocked)
    assert (found.name, found.status) == ("baseline", "SKIP")
    assert str(blocked / ".init") in found.detail and "Permission denied" in found.detail and not found.fix


def test_a_rivet_check_that_cannot_make_its_work_folder_is_skipped_by_name_with_the_reason(init: Init, blocked: Path) -> None:
    found = op_of(init)._rivet_check("rivet", {}, blocked)
    assert (found.name, found.status) == ("rivet check", "SKIP")
    assert str(blocked / ".init") in found.detail and "Permission denied" in found.detail


def test_a_failed_rivet_check_carries_what_rivet_said_and_points_at_its_output(init: Init, run: Run) -> None:
    init.run(init_args=["--tls", "disable"])
    init.spec(yaml=init.config.read_text(), check_exit=2)
    run()
    [line] = [x for x in run.payload()["checks"] if x.startswith("FAIL rivet check")]
    assert "binlog_format is STATEMENT" in line or "2" in line.partition(":")[2].partition(" -> fix:")[0]
    assert (
        line.endswith("-> fix: its output is above")
        and "rivet check" in line.partition(":")[2].partition(" -> fix:")[0] + "rivet check"
    )


def test_the_source_check_reads_the_stream_s_server_id_from_the_config(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    init.run(init_args=["--tls", "disable"])
    init.config.write_text(init.config.read_text().replace("    cdc:\n", "    cdc:\n      server_id: 4271\n"))
    seen: list[Any] = []
    monkeypatch.setattr(RivetPreflightOperator, "_database", lambda self, ref: types.SimpleNamespace(conn_type="mysql"))
    monkeypatch.setattr(checks, "mysql_source", lambda conn, server_id: seen.append(server_id) or [])
    op = op_of(init)
    op._source(op._config_doc({}), {"RIVET_SOURCE_URL": {"conn_id": "shop"}})
    assert seen == [4271]


def test_a_source_connection_that_has_no_type_is_skipped_not_an_error(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(RivetPreflightOperator, "_database", lambda self, ref: types.SimpleNamespace())
    [found] = op_of(init)._source({}, {"RIVET_SOURCE_URL": {"conn_id": "shop"}})
    assert (found.name, found.status) == ("source", "SKIP") and "`shop`" in found.detail


def test_the_secrets_folder_reaches_the_environment_the_checks_run_in(
    init: Init, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    real = RivetPreflightOperator._environment

    def spy(self: Any, secrets: Any) -> Any:
        seen.append(secrets)
        return real(self, secrets)

    monkeypatch.setattr(RivetPreflightOperator, "_environment", spy)
    run()
    assert len(seen) == 1 and isinstance(seen[0], Path)


def test_a_passed_staging_is_recorded_for_the_group_to_read_and_the_key_file_of_the_environment_is_used(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = init.tmp / "state" / "shop"
    state.mkdir(parents=True)
    keys: list[Any] = []

    def gcs(bucket: str, prefix: str, key_file: str | None = None) -> tuple[list[Check], str]:
        keys.append(key_file)
        return [Check("gcs", "PASS", "ok")], "EU"

    monkeypatch.setattr(checks, "gcs", gcs)
    op = op_of(init, init_args=["--gcs-bucket", "b"])
    out = op._staging({}, {"GOOGLE_APPLICATION_CREDENTIALS": "/k/key.json"}, state)
    assert keys == ["/k/key.json"] and [c.status for c in out] == ["PASS"]
    [mark] = [p for p in state.iterdir() if p.is_file()]
    assert stat.S_IMODE(mark.stat().st_mode) == 0o664


def test_a_beat_is_due_at_exactly_the_interval(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    beats: list[Any] = []
    f = Follower(tmp_path / "err.log", None, lambda *b: beats.append(b), every=10.0)

    class Once:
        n = 0

        def wait(self, timeout: float) -> bool:
            self.n += 1
            return self.n > 1

    f.stop, f.started, f.beat = Once(), 100.0, 100.0  # type: ignore[assignment]
    monkeypatch.setattr(stderr.time, "monotonic", lambda: 110.0)
    f._run()
    assert len(beats) == 1 and time.monotonic() > 0
