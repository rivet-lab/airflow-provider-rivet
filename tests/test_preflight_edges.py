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

from airflow_provider_rivet.fsutil import path_exists
from airflow_provider_rivet.preflight import (
    SETUP_GUIDE,
    Preflight,
    PreflightRefusal,
    _packaged_rivet,
    check_nothing_left_beside_config,
    check_state_dir,
    ensure_marker,
    read_config_source,
    resolve_binary,
    run_preflight,
)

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


def test_an_unresolved_checkpoint_is_refused_naming_the_key_and_its_value(rig: Rig) -> None:
    # check_nothing_left_beside_config 43-45, 49-51
    cfg = with_exports(rig, "exports:\n  - name: s\n    mode: cdc\n    cdc:\n      checkpoint: ${CK}/s.ckpt\n")
    assert refusal(pre, rig, export="s", cdc=True) == (
        f"[RIVET_AIRFLOW_CONFIG_UNRESOLVED] cdc.checkpoint `${{CK}}/s.ckpt` of config {cfg} holds a `${{...}}` that "
        "neither a `-p` param nor the task's env sets; rivet refuses an unresolved placeholder: pass the variable "
        "through `env`, `env_passthrough` or `-p`"
    )


def test_both_pod_refusals_say_why_the_pod_cannot_hold_it(rig: Rig) -> None:
    # run_preflight 101, 106-110 (SQLite on a pod), 117-121 (CDC on a pod)
    assert refusal(pre, rig, deployment="pod") == (
        "[RIVET_AIRFLOW_STATE_SQLITE_ON_POD] this worker is an ephemeral pod and RIVET_STATE_URL is not a postgres URL; "
        "SQLite state would be lost with the pod and every later task would start from an empty state"
    )
    pg = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    assert refusal(pre, rig, deployment="pod", env=pg, export="orders_cdc") == (
        "[RIVET_AIRFLOW_CDC_ON_POD] CDC is refused on an ephemeral pod: the stream's checkpoint is a file and would "
        "live on the pod's disk; this holds until rivet stores the checkpoint in the state database"
    )


def test_a_task_beside_another_state_directory_is_refused_with_both_markers_cut_to_eight(rig: Rig) -> None:
    # run_preflight 136, 142, 143
    mine = ensure_marker(rig.state_dir)
    assert refusal(pre, rig, upstream_markers=("f" * 32,)) == (
        f"[RIVET_AIRFLOW_STATE_DIR_DIFFERS] an upstream task of this DAG run used another state directory than "
        f"{rig.state_dir} on this worker (marker ffffffff against {mine[:8]}); every task must see the same path; "
        f"see {SETUP_GUIDE}"
    )


def test_a_checkpoint_left_beside_the_config_is_refused_naming_the_stream_and_both_paths(rig: Rig) -> None:
    # check_nothing_left_beside_config 67-69, 71
    origin = rig.config.resolve().parent
    (origin / "s.ckpt").write_text("lsn")
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "s.ckpt"}}]}
    assert refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None) == (
        f"[RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG] the checkpoint of `s` is at {origin / 's.ckpt'}, and under Airflow "
        "the relative `cdc.checkpoint` resolves in the state directory: a stream that starts without its checkpoint "
        "re-anchors and skips the changes in between. Stop the stream, then move the file to "
        f"{rig.state_dir / 's.ckpt'}; see {SETUP_GUIDE}"
    )


def unsearchable(path: Path) -> Path:
    """A directory the worker's user may not search, so any path under it cannot be statted."""
    path.mkdir()
    path.chmod(0)
    assert not os.access(path, os.X_OK), "the test runs as a user that is denied nothing"
    return path


@pytest.mark.parametrize("side", ["config", "state_dir"])
def test_a_checkpoint_path_the_worker_cannot_search_is_a_coded_refusal_naming_the_path(rig: Rig, side: str) -> None:
    """#150: `cdc.checkpoint` under an unreadable directory is `STATE_UNREADABLE`, not a raw PermissionError."""
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "ck/s.ckpt"}}]}
    locked = origin / "ck" if side == "config" else rig.state_dir / "ck"
    if side == "state_dir":
        (origin / "ck").mkdir()
        (origin / "ck" / "s.ckpt").write_text("lsn")
    try:
        unsearchable(locked)
        text = refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None)
    finally:
        locked.chmod(0o700)
    assert text == (
        f"[RIVET_AIRFLOW_STATE_UNREADABLE] cannot tell whether {locked / 's.ckpt'} exists: [Errno 13] Permission denied; "
        f"give the worker's user search permission on every directory of {locked / 's.ckpt'}, then run again; see {SETUP_GUIDE}"
    )


def test_a_checkpoint_that_is_absent_or_present_in_a_readable_directory_is_unchanged(rig: Rig) -> None:
    """Unchanged neighbour of #150: readable paths, present or absent, behave as on main."""
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "ck/s.ckpt"}}]}
    check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    (origin / "ck").mkdir()
    (origin / "ck" / "s.ckpt").write_text("lsn")
    assert refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None).startswith(
        "[RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG]"
    )


def test_a_checkpoint_path_that_is_a_symlink_loop_or_under_a_file_reads_as_absent_as_before(rig: Rig) -> None:
    """Unchanged neighbour of #150: the errors that mean no file are still `absent`, not a refusal."""
    origin = rig.config.resolve().parent
    (origin / "loop").symlink_to(origin / "loop")
    (origin / "plain").write_text("x")
    for ref in ("loop", "plain/s.ckpt"):
        config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": ref}}]}
        check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
        assert path_exists(origin / ref) is False


def test_a_checkpoint_path_with_a_nul_reads_as_absent_as_on_main(rig: Rig) -> None:
    """Unchanged neighbour of #150: `stat` raises ValueError for an embedded NUL; `Path.exists` answered absent."""
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "a\0b.ckpt"}}]}
    check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    assert path_exists(rig.config.parent / "a\0b.ckpt") is False


def test_an_error_that_is_not_a_permission_one_is_refused_with_its_errno_and_without_the_permission_remedy(rig: Rig) -> None:
    """#150: the remedy "give the worker's user search permission" is printed for EACCES and EPERM only."""
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "x" * 300}}]}
    text = refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None)
    path = rig.config.resolve().parent / ("x" * 300)
    assert text == (
        f"[RIVET_AIRFLOW_STATE_UNREADABLE] cannot tell whether {path} exists: "
        f"[Errno {errno.ENAMETOOLONG}] {os.strerror(errno.ENAMETOOLONG)}; see {SETUP_GUIDE}"
    )


NOTIFYING = "notifications:\n  slack: {webhook_env: HOOK}\n"


# --- behaviour ----------------------------------------------------------------------------------------------------------


def test_the_binary_is_looked_up_on_the_tasks_path_not_the_workers_own(rig: Rig) -> None:
    # resolve_binary 3, 5-8
    assert str(rig.bin) not in os.environ.get("PATH", "").split(os.pathsep)
    assert resolve_binary("rivet", {"PATH": str(rig.bin)}) == str(rig.bin / "rivet")


def test_the_state_directory_marker_is_written_0644_whatever_the_umask(tmp_path: Path) -> None:
    # ensure_marker 9 (the default mode, 0o777 through the umask), 12 (0o645)
    old = os.umask(0)
    try:
        marker = ensure_marker(tmp_path)
    finally:
        os.umask(old)
    path = tmp_path / ".rivet_airflow_marker"
    assert (path.stat().st_mode & 0o777, path.read_text()) == (0o644, marker)


def test_a_cdc_task_on_postgres_state_still_needs_its_state_directory_for_the_checkpoint(rig: Rig) -> None:
    # run_preflight 122 (`or is_cdc and state_dir` skipped the check when no directory was given)
    pg = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    assert refusal(pre, rig, env=pg, state_dir=None, export="orders_cdc").startswith("[RIVET_AIRFLOW_STATE_DIR_REQUIRED]")
    assert refusal(pre, rig, env=pg, state_dir=None, cdc=True).startswith("[RIVET_AIRFLOW_STATE_DIR_REQUIRED]")
    assert pre(rig, env=pg, state_dir=None, export="orders").state_dir is None, "a batch export on PostgreSQL needs none"


def test_a_task_without_an_export_is_held_to_every_exports_mode(rig: Rig) -> None:
    # the `touched` modes: with no export every mode counts, so a config holding a CDC export is refused on a pod
    pg = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    assert refusal(pre, rig, deployment="pod", env=pg).startswith("[RIVET_AIRFLOW_CDC_ON_POD]")
    with_exports(rig, "exports: []\n")
    assert pre(rig, deployment="pod", env=pg, export="orders").state_dir is None, "an empty config refuses nothing here"


def test_an_export_without_a_mode_is_full_and_one_without_a_name_is_not_an_export() -> None:
    # Preflight.export_modes 13, 15, 18, 19 (rivet's default mode), 20 (a mapping without `name`)
    config = {"exports": [{"name": "a"}, {"mode": "cdc"}, {"name": "b", "mode": "cdc"}]}
    pf = Preflight("rivet", None, "sqlite", None, config)  # type: ignore[arg-type]
    assert pf.export_modes() == {"a": "full", "b": "cdc"}


def test_a_checkpoint_in_neither_place_or_in_both_is_not_left_behind(rig: Rig) -> None:
    # check_nothing_left_beside_config 55 (`or`: a first run with no checkpoint anywhere was refused),
    # 60 (the state directory's copy looked up under another name)
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "s.ckpt"}}]}
    assert check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None) is None
    (origin / "s.ckpt").write_text("old")
    with pytest.raises(PreflightRefusal, match=r"^\[RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG\] the checkpoint of `s`"):
        check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    (rig.state_dir / "s.ckpt").write_text("moved")
    assert check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None) is None
    absolute = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": str(origin / "s.ckpt")}}]}
    (rig.state_dir / "s.ckpt").unlink()
    assert check_nothing_left_beside_config(str(rig.config), absolute, rig.state_dir, False, None) is None


def test_a_task_that_loses_the_marker_race_returns_the_winners_whole_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
