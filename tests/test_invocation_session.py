"""One task's session and the invoke entry at their edges: the names and folders a session makes, closing it, the
config copy it hands rivet, the result file it reads, the worker's variables, the parent-death signal, and the
dispatch of `invoke`. Mutant ids are the mutmut names of airflow_provider_rivet/invocation/."""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import says

from airflow_provider_rivet import fsutil, invocation, locks
from airflow_provider_rivet.invocation import Request, flow, process, workspace
from airflow_provider_rivet.invocation import session as inv_session
from airflow_provider_rivet.names import hashed_name, path_name
from airflow_provider_rivet.preflight import STATE_URL_ENV, PreflightRefusal
from airflow_provider_rivet.reading import Reading, Step
from airflow_provider_rivet.result import ErrorObject, UnitResult

LABEL = ("dag", "run", "task", 2)


def session(tmp_path: Path, state: bool = True, stderr_dir: str | None = None, **pf: object) -> inv_session.Session:
    config = tmp_path / "src" / "rivet.yaml"
    config.parent.mkdir(exist_ok=True)
    config.write_text(pf.pop("text", "exports: []\n"))  # type: ignore[arg-type]
    state_dir = tmp_path / "state" if state else None
    if state_dir:
        state_dir.mkdir(exist_ok=True)
    fields = {"state_dir": state_dir, "state_kind": "postgres", "config": {"exports": []}}
    req = Request("load", str(config), {}, stderr_dir=stderr_dir, label=LABEL, log_keep=None)
    return inv_session.Session(req, SimpleNamespace(**{**fields, **pf}), lambda e: None, None)  # type: ignore[arg-type]


def test_a_session_names_its_files_by_run_task_and_try(tmp_path: Path) -> None:
    """Session.__init__ 7/25/26/31: the result files' name, the plan scratch name, the log file stem; no step has
    written a stderr file yet."""
    s = session(tmp_path)
    assert s.stderr_path is None
    assert s.name == path_name("run", "task", "try2")
    assert s.global_name == path_name("dag", "run", "task", "try2")
    assert s.log_name == "run__try2"
    assert s.logs == tmp_path / "state" / "logs" / "dag" / hashed_name("task")


def test_a_diskless_session_works_in_a_fresh_temp_folder_and_closing_removes_it_even_twice(tmp_path: Path) -> None:
    """Session.__init__ 45-47 and close 3/5/6."""
    s = session(tmp_path, state=False)
    assert s.tmp is not None and s.work == s.tmp and s.tmp.name.startswith("rivet-airflow-") and s.tmp.is_dir()
    shutil.rmtree(s.tmp)
    s.close()  # already gone: ignored
    assert "stderr_temp" in s.degraded


def test_closing_a_session_with_a_state_directory_prunes_old_ledgers(tmp_path: Path) -> None:
    """Session.__init__ 8: no scratch folder, so `close` prunes the state's airflow folder."""
    s = session(tmp_path)
    ledger = s.work / "crashed" / "old"
    ledger.parent.mkdir(parents=True)
    ledger.write_text("[[1, 2]]")
    os.utime(ledger, (0, 0))
    s.close()
    assert not ledger.exists()


def test_the_ledger_an_operator_writes_is_one_a_session_prunes(tmp_path: Path) -> None:
    """crashed_ledger and Session.work name one folder: a ledger the operator keeps is pruned by the session's close,
    whatever the DAG id's spelling (path_name hashes an upper-case one in both)."""
    for dag in ("dag", "Daily Orders"):
        s = inv_session.Session(
            Request("load", str(session(tmp_path).req.config), {}, label=(dag, "run", "task[3]", 1), log_keep=None),
            session(tmp_path).pf,
            lambda e: None,
            None,
        )
        ledger = invocation.crashed_ledger(tmp_path / "state", dag, "run", "task[3]")
        assert ledger.parent == s.work / fsutil.CRASHED
        ledger.parent.mkdir(parents=True, exist_ok=True)
        ledger.write_text("[[1, 2]]")
        os.utime(ledger, (0, 0))
        s.close()
        assert not ledger.exists()


def test_a_stderr_directory_whose_parents_are_missing_is_created(tmp_path: Path) -> None:
    """Session.__init__ 48/50/53."""
    logs = tmp_path / "a" / "b" / "logs"
    s = session(tmp_path, stderr_dir=str(logs))
    assert s.logs == logs / "dag" / hashed_name("task") and s.logs.is_dir()


def test_an_existing_stderr_directory_is_used_with_the_task_folder_below_it(tmp_path: Path) -> None:
    """Session.__init__ 49/51/54/61/62."""
    logs = tmp_path / "logs"
    logs.mkdir()
    s = session(tmp_path, stderr_dir=str(logs))
    assert s.logs == logs / "dag" / hashed_name("task") and s.logs.is_dir()


@pytest.mark.parametrize(
    ("body", "degraded"),
    [(None, {"result_missing"}), ("{", {"result_malformed"}), (b"\xff", {"result_malformed"}), ("{}", set())],
    ids=["missing", "not-json", "not-utf8", "object"],
)
def test_a_result_file_on_exit_zero_records_what_is_wrong_with_it(tmp_path: Path, body: object, degraded: set) -> None:
    """Reading.result_file 7: missing and malformed are different words; a good file is neither."""
    s = Reading(set(), {}, "run")
    path = tmp_path / "summary.json"
    if isinstance(body, bytes):
        path.write_bytes(body)
    elif body is not None:
        path.write_text(body)
    step = SimpleNamespace(signal=None, exit_status=0)
    s.result_file(path, step)  # type: ignore[arg-type]
    assert s.degraded == degraded


@pytest.mark.parametrize(
    ("command", "done"), [("run", "success"), ("apply", "success"), ("load", "loaded"), ("compact", "compacted")]
)
def test_a_unit_without_a_result_row_or_an_error_carries_the_commands_done_word(command: str, done: str) -> None:
    """Reading.run_units 19/22/23, Reading.load_units 16."""
    step = SimpleNamespace(signal=None, exit_status=0)
    read = Reading(set(), {}, command)
    if command in ("run", "apply"):
        units = read.run_units(step, None, None, "orders")  # type: ignore[arg-type]
    else:
        units = read.load_units(step, {}, None, "orders", "t")  # type: ignore[arg-type]
    assert [(u.export, u.status, u.error) for u in units] == [("orders", done, None)]


# --- the worker's variables -----------------------------------------------------------------------------------------


def test_the_worker_environment_is_read_from_the_process_or_the_given_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    """worker_environment 3/4/5."""
    monkeypatch.setenv("LANG", "from-process")
    assert invocation.worker_environment()["LANG"] == "from-process"
    assert invocation.worker_environment(environ={"LANG": "given", "SECRET": "x"}) == {"LANG": "given"}


def test_an_undeclared_postgres_state_variable_is_read_from_the_process_or_the_given_mapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """undeclared_state_variables 2/3/4."""
    url = "postgresql://u@h/db"
    monkeypatch.setenv(STATE_URL_ENV, url)
    assert invocation.undeclared_state_variables({}) == [STATE_URL_ENV]
    assert invocation.undeclared_state_variables({}, environ={}) == []
    monkeypatch.delenv(STATE_URL_ENV)
    assert invocation.undeclared_state_variables({}, environ={STATE_URL_ENV: url}) == [STATE_URL_ENV]


# --- the parent-death signal ----------------------------------------------------------------------------------------


def test_the_parent_death_signal_asks_prctl_for_sigterm_with_zero_padding(monkeypatch: pytest.MonkeyPatch) -> None:
    """_parent_death_signal 6-8/11-13/15-17: `prctl(PR_SET_PDEATHSIG, SIGTERM, 0, 0, 0)`, five arguments."""
    calls = []
    monkeypatch.setattr(process, "_prctl", lambda: lambda *args: calls.append(args))
    arm = process._parent_death_signal()
    assert arm is not None
    monkeypatch.setattr(flow.os, "getppid", lambda: os.getpid())
    arm()
    assert calls == [(1, 15, 0, 0, 0)]


# --- invoke ---------------------------------------------------------------------------------------------------------


def test_an_unknown_command_is_named_in_the_error() -> None:
    """invoke 2."""
    with pytest.raises(ValueError, match="unknown rivet command 'bogus'"):
        invocation.invoke(Request("bogus", "c", {}), lambda e: None)


class Stop(Exception):
    pass


@pytest.mark.parametrize(("command", "cdc"), [("cdc_run", True), ("run", False)])
def test_the_preflight_is_told_whether_the_task_is_a_cdc_run_and_its_warnings_are_recorded(
    monkeypatch: pytest.MonkeyPatch, command: str, cdc: bool
) -> None:
    """_invoke 8/17/21/22/32/33."""
    seen = {}

    def preflight(**kwargs: object) -> SimpleNamespace:
        seen.update(kwargs)
        return SimpleNamespace(warnings=[("sqlite_single_host", "state is single-host")])

    def no_session(*args: object) -> None:
        raise Stop

    monkeypatch.setattr(flow, "run_preflight", preflight)
    monkeypatch.setattr(flow, "Session", no_session)
    events: list[dict] = []
    with pytest.raises(Stop):
        flow._invoke(Request(command, "c", {}), events.append, None, None)
    assert seen["cdc"] is cdc
    assert events == [{"event": "rivet.warning", "warning": "sqlite_single_host", "text": "state is single-host"}]


def test_every_dispatched_command_names_its_lock() -> None:
    """LOCK_SCOPE: a command added to the dispatch without a lock row is caught here, not by a run blocked for lock_wait."""
    assert set(locks.LOCK_SCOPE) == set(flow._DISPATCH)


def test_a_failed_unit_without_its_own_error_takes_the_one_rivet_printed() -> None:
    """Reading.run_units 42: the process-level object rivet printed (its code), not one rebuilt from the exit."""
    from conftest import fixture

    from airflow_provider_rivet.reading import EXIT_ZERO, Step
    from airflow_provider_rivet.result import ErrorObject

    printed = ErrorObject.from_contract(fixture("error_object.json"))
    read = Reading(set(), {}, "run")
    step = Step(5, None, None)
    units = read.run_units(step, {"per_export": [{"export_name": "a", "status": "failed"}]}, printed, None)
    assert units[0].error == printed and printed.code
    units = read.run_units(Step(0, None, None), {"per_export": [{"export_name": "a", "status": "failed"}]}, None, None)
    assert units[0].error == EXIT_ZERO and says(EXIT_ZERO.message, "error")


def test_a_task_folder_that_cannot_be_made_is_refused_coded_and_leaves_no_temp_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A diskless session whose stderr folder is a file: refused STATE_DIR_NOT_WRITABLE, its temp work folder removed."""
    made: list[str] = []
    real = workspace.tempfile.mkdtemp
    monkeypatch.setattr(workspace.tempfile, "mkdtemp", lambda **kw: made.append(real(dir=tmp_path, **kw)) or made[-1])
    (tmp_path / "file").write_text("")
    with pytest.raises(PreflightRefusal) as refused:
        session(tmp_path, state=False, stderr_dir=str(tmp_path / "file" / "logs"))
    assert refused.value.code == "RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE"
    assert str(refused.value).startswith("[RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE] cannot create a task folder: ")
    assert len(made) == 1 and not Path(made[0]).exists()


def test_a_new_session_holds_no_lock_descriptor(tmp_path: Path) -> None:
    """LockSet.__init__: the descriptors start as an empty tuple, which every step passes to rivet."""
    s = session(tmp_path)
    assert s.lock_fds == () and s.locks.fds == ()
    s.lock_fds = (7, 8)
    assert s.locks.fds == (7, 8)
    s.close()


def test_an_error_on_a_unit_that_did_not_fail_leaves_the_task_without_an_error(tmp_path: Path) -> None:
    """Session.outcome: only a unit with status `failed` and an error makes the exit-zero task fail."""
    s = session(tmp_path, marker=None, caps=SimpleNamespace(version_text="0.32.2"))
    error = ErrorObject("RIVET_X", None, "generic", 1, False, None, "boom")
    unit = UnitResult("orders", status="success", error=error)
    out = s.outcome(Step(0, None, None), [unit], None)
    assert out.error is None and "exit_zero_failed_unit" not in out.degraded
    s.close()


def test_a_workspace_on_a_state_directory_records_no_temporary_stderr_folder(tmp_path: Path) -> None:
    """Workspace.__init__: `stderr_temp` is False, not unset, when the logs have a folder of their own."""
    state = tmp_path / "state"
    state.mkdir()
    space = workspace.Workspace(state, None, "dag", "task")
    assert space.stderr_temp is False and space.tmp is None
    space.close(lambda e: None, None)


def test_apply_without_an_export_plans_the_empty_name(tmp_path: Path) -> None:
    """flow._apply: a request with no export asks `rivet plan` for the export named by the empty string."""
    s = session(tmp_path, binary="rivet")
    s.req.export = None
    argvs: list[list[str]] = []

    class Stop(Exception):
        pass

    def step(name: str, argv: list[str], stdout_to: Path | None = None) -> None:
        argvs.append(argv)
        raise Stop

    s.step = step  # type: ignore[method-assign]
    with pytest.raises(Stop):
        flow._apply(s)
    argv = argvs[0]
    assert argv[argv.index("--export") + 1] == ""
    s.close()


def test_the_heartbeat_event_names_its_step_elapsed_time_and_stderr_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Session._follow: the progress event carries `elapsed`, `stderr_bytes`, `idle` and the stderr path."""
    s = session(tmp_path)
    events: list[dict] = []
    s.emit = events.append
    beats = []

    def spy(path: Path, on_line: object, on_beat: object, every: object) -> None:
        beats.append(on_beat)

    monkeypatch.setattr(inv_session, "Follower", spy)
    path = tmp_path / "x.stderr.log"
    s._follow("run", path)
    beats[0](1.5, 10, 0.5)
    assert events == [
        {"event": "rivet.progress", "step": "run", "elapsed": 1.5, "stderr_bytes": 10, "idle": 0.5, "stderr_path": str(path)}
    ]
    s.close()


def test_a_file_the_workspace_cannot_remove_is_reported_as_a_cleanup_warning(tmp_path: Path) -> None:
    """Workspace.close: an owned path that cannot be unlinked emits one `cleanup` warning naming it."""
    state = tmp_path / "state"
    state.mkdir()
    space = workspace.Workspace(state, None, "dag", "task")
    stuck = space.own(space.work / "stuck")
    stuck.mkdir()
    events: list[dict] = []
    space.close(events.append, None)
    assert events == [{"event": "rivet.warning", "warning": "cleanup", "text": f"could not remove {stuck}; remove it by hand"}]


WARN = "[2027-01-01T12:00:00Z WARN rivet::config] `tuning.profile: safe` is an older setting"


def stepping(tmp_path: Path, stream: bool = False) -> tuple[inv_session.Session, list[dict]]:
    s = session(tmp_path)
    seen: list[dict] = []
    s.emit = seen.append  # type: ignore[assignment]
    s.req = Request("load", s.req.config, {}, label=LABEL, log_keep=None, stream_stderr=stream)
    return s, seen


def run_step(s: inv_session.Session, name: str, script: str) -> None:
    s.step(name, ["/bin/sh", "-c", script])


def warnings_of(seen: list[dict]) -> list[str]:
    return [e["text"] for e in seen if e.get("event") == "rivet.warning"]


def test_a_warning_rivet_logged_reaches_the_task_log_once_per_task_even_from_two_steps(tmp_path: Path) -> None:
    s, seen = stepping(tmp_path)
    script = f"echo '{WARN}' >&2; echo '[2027-01-01T12:00:00Z INFO rivet::x] fine' >&2"
    run_step(s, "plan", script)
    run_step(s, "apply", script)
    assert warnings_of(seen) == ["rivet warned: `tuning.profile: safe` is an older setting"]
    assert [e["warning"] for e in seen if e.get("event") == "rivet.warning"] == ["rivet"]


def test_a_streamed_stderr_is_not_warned_about_again(tmp_path: Path) -> None:
    s, seen = stepping(tmp_path, stream=True)
    run_step(s, "plan", f"echo '{WARN}' >&2")
    assert warnings_of(seen) == []


def test_a_task_that_warns_more_than_twenty_times_shows_twenty_and_counts_the_rest(tmp_path: Path) -> None:
    s, seen = stepping(tmp_path)
    run_step(s, "plan", 'for i in $(seq 1 23); do echo "[2027-01-01T12:00:00Z WARN rivet::c] w$i" >&2; done')
    shown = warnings_of(seen)
    assert shown[:20] == [f"rivet warned: w{i}" for i in range(1, 21)] and len(shown) == 21
    assert {e["warning"] for e in seen if e.get("event") == "rivet.warning"} == {"rivet"}
    assert shown[20].startswith("3 more rivet warnings in ") and str(s.stderr_path) in shown[20]


def test_a_warning_is_read_through_the_secrets_masker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("airflow_provider_rivet.result.redact", lambda text: text.replace("hunter2", "***"))
    s, seen = stepping(tmp_path)
    run_step(s, "plan", "echo '[2027-01-01T12:00:00Z WARN rivet::c] password hunter2 is set' >&2")
    assert warnings_of(seen) == ["rivet warned: password *** is set"]


def test_exactly_twenty_warnings_are_all_shown_and_none_is_counted_as_more(tmp_path: Path) -> None:
    s, seen = stepping(tmp_path)
    run_step(s, "plan", 'for i in $(seq 1 20); do echo "[2027-01-01T12:00:00Z WARN rivet::c] w$i" >&2; done')
    assert warnings_of(seen) == [f"rivet warned: w{i}" for i in range(1, 21)]
