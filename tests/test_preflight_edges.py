"""The edges of the preflight's checks: what it passes on, what it records, and what it says when a folder cannot be used."""

from __future__ import annotations

import stat
import time
import types
from pathlib import Path
from typing import Any

import pytest
from test_first_run import Caps
from test_preflight_lines import Run, op_of
from test_source_dags import Init

from airflow_provider_rivet import checks, stderr
from airflow_provider_rivet.checks import Check
from airflow_provider_rivet.operators import RivetPreflightOperator, _InitFailed, _refusal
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
    assert str(blocked / ".init") in found.detail and "Permission denied" in found.detail and "Errno" not in found.detail


def test_a_rivet_check_that_cannot_make_its_work_folder_is_skipped_by_name_with_the_reason(init: Init, blocked: Path) -> None:
    found = op_of(init)._rivet_check("rivet", {}, blocked)
    assert (found.name, found.status) == ("rivet check", "SKIP")
    assert str(blocked / ".init") in found.detail and "Permission denied" in found.detail and "Errno" not in found.detail


def test_a_failed_rivet_check_is_a_fail_by_name_carrying_what_failed_and_a_fix(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    def failing(self: Any, *args: Any, **kwargs: Any) -> None:
        raise _InitFailed("rivet check exited 2 at line 41", _refusal())

    monkeypatch.setattr(RivetPreflightOperator, "_rivet", failing)
    found = op_of(init)._rivet_check("rivet", {}, init.tmp / "state")
    assert (found.name, found.status) == ("rivet check", "FAIL")
    assert "line 41" in found.detail and found.fix and "Errno" not in found.detail


def test_rivet_check_runs_in_the_work_folder_of_the_state_folder_and_leaves_the_outcome_to_the_check(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []

    def spy(self: Any, binary: str, argv: list[str], env: Any, work: Path, **kwargs: Any) -> None:
        seen.append((binary, argv, work, kwargs))

    monkeypatch.setattr(RivetPreflightOperator, "_rivet", spy)
    found = op_of(init)._rivet_check("rivet", {}, init.tmp / "state")
    assert found.status == "PASS" and seen == [
        ("rivet", ["check", "--config", str(init.config)], init.tmp / "state" / ".init", {"outcome": ""})
    ]


def test_the_checks_read_the_config_with_the_environment_they_are_given(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    init.config.parent.mkdir(parents=True, exist_ok=True)
    init.config.write_text(
        "source: {type: mysql, url_env: RIVET_SOURCE_URL}\n"
        "exports:\n  - {name: a, table: t, mode: full, destination: {type: gcs, bucket: '${BUCKET}'}}\n"
    )
    seen: list[Any] = []
    monkeypatch.setattr(RivetPreflightOperator, "_binary", lambda self, env: (None, []))
    monkeypatch.setattr(checks, "gcs", lambda bucket, prefix, key_file=None: (seen.append(bucket) or [], "EU"))
    op = RivetPreflightOperator(task_id="p", mode="batch", config=str(init.config), state_dir=str(init.tmp / "state"))
    op._checks({"BUCKET": "from-env"})
    assert seen == ["from-env"]


def test_the_places_the_environment_tells_of_are_read_with_the_variables_of_the_task(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(RivetPreflightOperator, "_variables", lambda self: {"V": "1"})
    monkeypatch.setattr(RivetPreflightOperator, "_written_places_doc", lambda self, variables: seen.append(variables) or {})
    op_of(init)._environment(init.tmp)
    assert seen == [{"V": "1"}]


def test_the_binary_is_probed_at_the_path_that_was_resolved(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr("airflow_provider_rivet.operators.probe", lambda path: seen.append(path) or Caps("0.33.0 (abc)", True))
    found, _ = op_of(init, rivet_bin=str(init.tmp / "bin" / "rivet"))._binary({})
    assert found is not None and seen == [found]


def test_a_refusal_met_while_the_environment_is_built_is_published_on_the_task_instance(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    from conftest import FakeTI

    from airflow_provider_rivet.preflight import Code, PreflightRefusal
    from airflow_provider_rivet.tasklog import TaskLog

    def refusing(self: Any, secrets: Any) -> dict[str, str]:
        raise PreflightRefusal(Code.CONFIG_UNRESOLVED, "no value for X")

    monkeypatch.setattr(RivetPreflightOperator, "_environment", refusing)
    ti = FakeTI(task_id="preflight")
    op = op_of(init)
    op._tasklog = TaskLog("preflight", None, None, lambda level, text: None)
    with pytest.raises(Exception, match="no value for X"):
        op._run_with_secrets(ti, "r", "preflight", init.tmp)
    assert len(ti.store) == 1


def test_the_stage_of_a_config_is_read_from_the_config_and_its_checks_are_all_kept(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = init.tmp / "state" / "shop"
    state.mkdir(parents=True)
    seen: list[Any] = []
    monkeypatch.setattr(
        checks, "gcs", lambda bucket, prefix, key_file=None: (seen.append(bucket) or [Check("gcs", "PASS", "ok")], "EU")
    )
    monkeypatch.setattr(checks, "bigquery", lambda project, dataset, location, key_file=None: [Check("bq", "PASS", "ok")])
    doc = {
        "exports": [{"name": "a", "destination": {"type": "gcs", "bucket": "cfg-bucket"}}],
        "load": {"target": "bigquery", "project": "p", "dataset": "d"},
    }
    out = op_of(init)._staging(doc, {}, state)
    assert seen == ["cfg-bucket"] and [c.name for c in out] == ["gcs", "bq"]


def test_a_discover_log_with_bytes_that_are_not_text_is_still_read(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    def spawn(argv: Any, out: Any, log: Any, env: Any, cwd: Any, hold: Any) -> int:
        log.flush()
        with open(log.name, "ab") as raw:
            raw.write(b"bad \xff byte\n")
        return 1

    lines: list[str] = []
    said = type("Said", (), {"info": lambda self, fmt, *a: lines.append(fmt % a)})()
    monkeypatch.setattr(RivetPreflightOperator, "log", said, raising=False)
    monkeypatch.setattr("airflow_provider_rivet.operators.spawn", spawn)
    found = op_of(init)._baseline("rivet", {}, init.tmp / "state")
    assert found.status == "WARN" and len(lines) == 1 and "bad" in lines[0]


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
    monkeypatch.setattr(RivetPreflightOperator, "_database", lambda self, ref: types.SimpleNamespace(conn_type=None))
    [found] = op_of(init)._source({}, {"RIVET_SOURCE_URL": {"conn_id": "shop"}})
    assert (found.name, found.status) == ("source", "SKIP") and "`shop`" in found.detail and "XXXX" not in found.detail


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


def test_a_run_task_beats_every_minute_by_default() -> None:
    from airflow_provider_rivet.operators import RivetRunOperator

    assert RivetRunOperator(task_id="r", config="c.yaml", export="e", rivet_bin="rivet").progress_every == 60


def test_the_config_is_read_with_the_variables_the_caller_passes(init: Init) -> None:
    init.config.parent.mkdir(parents=True, exist_ok=True)
    init.config.write_text("source: {type: mysql, url_env: '${SRC}'}\nexports:\n  - {name: a, table: t, mode: full}\n")
    assert op_of(init)._config_doc({"SRC": "RIVET_X"})["source"]["url_env"] == "RIVET_X"


def test_a_stop_met_while_the_checks_run_is_published_on_the_task_instance(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    from conftest import FakeTI

    from airflow_provider_rivet.invocation import Stopped
    from airflow_provider_rivet.tasklog import TaskLog

    def stopped(self: Any, env: Any) -> list[Check]:
        raise Stopped("init")

    monkeypatch.setattr(RivetPreflightOperator, "_checks", stopped)
    ti = FakeTI(task_id="preflight")
    op = op_of(init)
    op._tasklog = TaskLog("preflight", None, None, lambda level, text: None)
    with pytest.raises(Exception, match="init"):
        op._run_with_secrets(ti, "r", "preflight", init.tmp)
    assert len(ti.store) == 1


holds: list[Any] = []


def _spawning(monkeypatch: pytest.MonkeyPatch, log_lines: int, code: int) -> list[str]:
    """Make the discover run write `log_lines` stderr lines and exit `code`; the names of the files it was given are returned."""
    names: list[str] = []
    holds.clear()

    def spawn(argv: Any, out: Any, log: Any, env: Any, cwd: Any, hold: Any) -> int:
        names.extend([Path(out.name).name, Path(log.name).name, cwd])
        holds.append(hold)
        log.write("".join(f"line {i}\n" for i in range(log_lines)))
        return code

    monkeypatch.setattr("airflow_provider_rivet.operators.spawn", spawn)
    return names


def test_the_discover_run_writes_its_document_and_its_log_into_the_work_folder(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    names = _spawning(monkeypatch, 1, 1)
    op_of(init)._baseline("rivet", {}, init.tmp / "state")
    assert names == ["discover.json", "discover.log", str(init.tmp / "state" / ".init")]


def test_a_failed_discover_logs_the_last_twenty_lines_of_its_stderr(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    _spawning(monkeypatch, 30, 1)
    lines: list[str] = []
    said = type("Said", (), {"info": lambda self, fmt, *a: lines.append(fmt % a)})()
    monkeypatch.setattr(RivetPreflightOperator, "log", said, raising=False)
    found = op_of(init)._baseline("rivet", {}, init.tmp / "state")
    assert found.status == "WARN" and lines == [f"line {i}" for i in range(10, 30)]


def test_the_bigquery_check_gets_the_location_the_bucket_has(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    state = init.tmp / "state" / "shop"
    state.mkdir(parents=True)
    seen: list[Any] = []
    monkeypatch.setattr(checks, "gcs", lambda bucket, prefix, key_file=None: ([Check("gcs", "PASS", "ok")], "EU"))
    monkeypatch.setattr(checks, "bigquery", lambda project, dataset, location, key_file=None: seen.append(location) or [])
    op_of(init, init_args=["--gcs-bucket", "b", "--bigquery-project", "p", "--bigquery-dataset", "d"])._staging({}, {}, state)
    assert seen == ["EU"]


def test_a_baseline_asked_to_stop_names_the_step_it_did_not_start(init: Init) -> None:
    from airflow_provider_rivet.invocation import Stopped

    op = op_of(init)
    op._stop_requested = True
    with pytest.raises(Stopped, match="init") as stopped:
        op._baseline("rivet", {}, init.tmp / "state")
    assert stopped.value.step == "init"


def test_a_config_that_names_no_bucket_is_skipped_by_name_with_the_reason(init: Init) -> None:
    [found] = op_of(init)._staging({}, {}, init.tmp / "state")
    assert (found.name, found.status) == ("bucket", "SKIP") and found.detail and not found.fix


def test_the_bigquery_check_waits_for_both_a_project_and_a_dataset(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(checks, "gcs", lambda bucket, prefix, key_file=None: ([], "EU"))
    monkeypatch.setattr(checks, "bigquery", lambda *args, **kwargs: seen.append(args) or [])
    op_of(init, init_args=["--gcs-bucket", "b", "--bigquery-project", "p"])._staging({}, {}, init.tmp / "state")
    op_of(init, init_args=["--gcs-bucket", "b", "--bigquery-dataset", "d"])._staging({}, {}, init.tmp / "state")
    assert seen == []


def test_the_bigquery_check_is_given_the_key_file_of_the_environment(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    keys: list[Any] = []
    monkeypatch.setattr(checks, "gcs", lambda bucket, prefix, key_file=None: ([], "EU"))
    monkeypatch.setattr(checks, "bigquery", lambda project, dataset, location, key_file=None: keys.append(key_file) or [])
    op = op_of(init, init_args=["--gcs-bucket", "b", "--bigquery-project", "p", "--bigquery-dataset", "d"])
    op._staging({}, {"GOOGLE_APPLICATION_CREDENTIALS": "/k.json"}, init.tmp / "state")
    assert keys == ["/k.json"]


def test_the_discover_run_is_given_the_hold_of_the_task(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    _spawning(monkeypatch, 1, 1)
    op = op_of(init)
    op._baseline("rivet", {}, init.tmp / "state")
    assert holds == [op._hold]


def test_a_discover_that_failed_is_a_warning_whatever_it_wrote(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    def spawn(argv: Any, out: Any, log: Any, env: Any, cwd: Any, hold: Any) -> int:
        out.write('{"tables": []}')
        return 3

    monkeypatch.setattr("airflow_provider_rivet.operators.spawn", spawn)
    found = op_of(init)._baseline("rivet", {}, init.tmp / "state")
    assert (found.name, found.status) == ("baseline", "WARN") and "3" in found.detail and found.fix


def test_the_checks_stage_the_places_the_config_names(init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
    init.config.parent.mkdir(parents=True, exist_ok=True)
    init.config.write_text(
        "source: {type: mysql, url_env: RIVET_SOURCE_URL}\n"
        "exports:\n  - {name: a, table: t, mode: full, destination: {type: gcs, bucket: cfg-b}}\n"
    )
    seen: list[Any] = []
    monkeypatch.setattr(RivetPreflightOperator, "_binary", lambda self, env: (None, []))
    monkeypatch.setattr(checks, "gcs", lambda bucket, prefix, key_file=None: (seen.append(bucket) or [], "EU"))
    op = RivetPreflightOperator(task_id="p", mode="batch", config=str(init.config), state_dir=str(init.tmp / "state"))
    op._checks({})
    assert seen == ["cfg-b"]


def test_a_stream_with_a_checkpoint_skips_the_staging_checks_by_name_with_the_reason(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    init.run(init_args=["--tls", "disable"])
    state = init.tmp / "state" / "shop"
    (state / "cdc").mkdir(parents=True)
    (state / "cdc" / "shop_cdc.ckpt").write_text("x")
    monkeypatch.setattr(RivetPreflightOperator, "_binary", lambda self, env: (None, []))
    monkeypatch.setattr(RivetPreflightOperator, "_source", lambda self, doc, refs: [])
    found = [c for c in op_of(init)._checks({}) if c.name == "bucket and dataset"]
    assert [(c.status, bool(c.detail)) for c in found] == [("SKIP", True)]


def test_a_new_shared_folder_is_group_writable_and_gets_no_other_permission_from_it(tmp_path: Path) -> None:
    import os

    from airflow_provider_rivet.operators import make_shared_folder

    before = os.umask(0o077)
    try:
        make_shared_folder(tmp_path / "a" / "b")
    finally:
        os.umask(before)
    assert [stat.S_IMODE((tmp_path / "a" / name).stat().st_mode) for name in ("", "b")] == [0o720, 0o720]
