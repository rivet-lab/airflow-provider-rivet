"""No file a step creates outlives the step: a step killed or timed out (a BaseException out of the process wait) leaves
none of its summary, result, plan scratch or `.init` log behind, and files left by a killed process are pruned by age
(issue #151)."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from airflow_provider_rivet import fsutil, operators
from airflow_provider_rivet.invocation import Request, flow, plans
from airflow_provider_rivet.invocation import session as inv_session


class Killed(BaseException):
    """What a SIGTERM raises out of the task's wait: a BaseException, not an Exception."""


def session(tmp_path: Path, command: str = "run", plan_file: str | None = None) -> inv_session._Session:
    config = tmp_path / "src" / "rivet.yaml"
    config.parent.mkdir(exist_ok=True)
    config.write_text("exports: []\n")
    state_dir = tmp_path / "state"
    state_dir.mkdir(exist_ok=True)
    pf = SimpleNamespace(state_dir=state_dir, state_kind="postgres", config={"exports": []}, binary="rivet")
    req = Request(command, str(config), {}, export="orders", label=("dag", "run", "task", 1), log_keep=None, plan_file=plan_file)
    return inv_session._Session(req, pf, lambda e: None, None)  # type: ignore[arg-type]


def arg_after(argv: list[str], flag: str) -> Path:
    return Path(argv[argv.index(flag) + 1])


def kill_after_writing(s: inv_session._Session, flag: str, *, to_stdout: bool = False):
    """A step that writes the file its argv (or its stdout) names, then is killed."""

    def step(name: str, argv: list[str], stdout_to: Path | None = None) -> None:
        target = stdout_to if to_stdout else arg_after(argv, flag)
        target.write_text("{}")
        raise Killed()

    s.step = step  # type: ignore[method-assign]


def test_a_killed_run_leaves_no_summary_file_behind(tmp_path: Path) -> None:
    """Issue #151: `step_with_result` unlinked the summary only after `step()` returned."""
    s = session(tmp_path)
    kill_after_writing(s, "--summary-output")
    with pytest.raises(Killed):
        flow._run(s)
    s.close()
    assert list(s.work.glob("*.summary.json")) == []


def test_a_killed_load_leaves_no_result_file_behind(tmp_path: Path) -> None:
    s = session(tmp_path, "load")
    kill_after_writing(s, "--summary-output")
    with pytest.raises(Killed):
        flow._load(s)
    s.close()
    assert list(s.work.glob("*.result.json")) == []


def test_a_killed_plan_leaves_no_scratch_file_next_to_the_plan_file(tmp_path: Path) -> None:
    """Issue #151: `<plan_file>.<name>.tmp` stayed next to the user's plan file."""
    target = tmp_path / "out" / "pg.plan.json"
    target.parent.mkdir()
    s = session(tmp_path, "plan", plan_file=str(target))
    kill_after_writing(s, "", to_stdout=True)
    with pytest.raises(Killed):
        flow._plan(s)
    s.close()
    assert [p.name for p in target.parent.iterdir()] == []


def test_the_plan_scratch_file_is_private_to_the_worker(tmp_path: Path) -> None:
    """`_plan` creates the scratch file the step writes with mode 0600 before rivet starts."""
    target = tmp_path / "out" / "pg.plan.json"
    target.parent.mkdir()
    s = session(tmp_path, "plan", plan_file=str(target))
    modes: list[int] = []

    def step(name: str, argv: list[str], stdout_to: Path | None = None) -> None:
        modes.append(stat.S_IMODE(stdout_to.stat().st_mode))
        raise Killed()

    s.step = step  # type: ignore[method-assign]
    with pytest.raises(Killed):
        flow._plan(s)
    s.close()
    assert modes == [0o600]


def test_a_plan_scratch_a_killed_process_left_is_pruned_by_age(tmp_path: Path) -> None:
    target = tmp_path / "out" / "pg.plan.json"
    target.parent.mkdir()
    old = target.parent / f"{target.name}.dag__run__task__try1.tmp"
    young = target.parent / f"{target.name}.dag__run__task__try2.tmp"
    for path in (old, young):
        path.write_text("{}")
    os.utime(old, (0, 0))
    s = session(tmp_path, "plan", plan_file=str(target))
    kill_after_writing(s, "", to_stdout=True)
    with pytest.raises(Killed):
        flow._plan(s)
    assert not old.exists() and young.exists()


def test_prune_removes_old_summary_and_result_files_and_keeps_young_ones(tmp_path: Path) -> None:
    """Issue #151: the age rule covers the summary and result files a killed process left in the DAG's folder."""
    work = tmp_path / "work"
    work.mkdir()
    old = [work / "a.summary.json", work / "b.result.json"]
    young = work / "c.summary.json"
    for path in (*old, young):
        path.write_text("{}")
        os.utime(path, (0, 0) if path in old else None)
    plans._prune_stale(work)
    assert not any(p.exists() for p in old) and young.exists()


def init_operator(tmp_path: Path) -> operators.RivetInitOperator:
    return operators.RivetInitOperator(
        task_id="init",
        source_env="RIVET_SOURCE_URL",
        config=str(tmp_path / "cfg" / "shop.yaml"),
        rivet_bin=str(tmp_path / "bin" / "rivet"),
        mode="cdc",
        state_dir=str(tmp_path / "state" / "shop"),
        env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "shop"}},
    )


def test_a_killed_init_leaves_neither_its_log_nor_its_draft_behind(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Issue #151: `.init/init.log` and the draft `.init/<name>.yaml` were never removed."""
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "shop").mkdir()

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        Path(argv[argv.index("-o") + 1]).write_text("draft")
        raise Killed()

    monkeypatch.setattr(operators.source, "spawn", spawn)
    op = init_operator(tmp_path)
    with pytest.raises(Killed):
        op._write_config(tmp_path / "cfg" / "shop.yaml", {}, "rivet")
    assert list((tmp_path / "state" / "shop" / ".init").iterdir()) == []


def test_an_init_log_is_opened_private_like_the_other_files_of_the_package(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Issue #151: the `.init` logs hold rivet's full output and must not take the umask's mode."""
    seen: list[int] = []

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        seen.append(stat.S_IMODE(os.fstat(out.fileno()).st_mode))
        return 0

    monkeypatch.setattr(operators.source, "spawn", spawn)
    op = init_operator(tmp_path)
    (tmp_path / "w").mkdir()
    op._rivet("rivet", ["check"], {}, tmp_path / "w")
    assert seen == [0o600]


def test_prune_takes_the_time_it_is_given_for_every_kind_of_file(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    fresh = [work / "a.summary.json", work / "b.result.json"]
    for path in fresh:
        path.write_text("{}")
    plans._prune_stale(work, now=fresh[0].stat().st_mtime + fsutil.STALE_AFTER + 10)
    assert not any(p.exists() for p in fresh)


def test_remove_stale_keeps_a_file_exactly_as_old_as_the_limit_and_takes_the_time_it_is_given(tmp_path: Path) -> None:
    edge, fresh = tmp_path / "edge.log", tmp_path / "fresh.log"
    for path in (edge, fresh):
        path.write_text("x")
    os.utime(edge, (1000, 1000))
    fsutil.remove_stale(tmp_path, "*.log", now=1000 + fsutil.STALE_AFTER)
    assert edge.exists()
    os.utime(fresh, (1000, 1000))
    fsutil.remove_stale(tmp_path, "*.log", now=1000 + fsutil.STALE_AFTER + 1)
    assert not edge.exists() and not fresh.exists()


def test_remove_stale_does_not_fail_on_a_file_it_may_not_remove(tmp_path: Path) -> None:
    stuck = tmp_path / "stuck.log"
    stuck.write_text("x")
    os.utime(stuck, (0, 0))
    tmp_path.chmod(0o500)
    try:
        fsutil.remove_stale(tmp_path, "*.log")
    finally:
        tmp_path.chmod(0o700)
    assert stuck.exists()


def test_an_init_removes_the_old_logs_and_drafts_of_a_killed_one_and_keeps_the_young(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    init = tmp_path / "state" / "shop" / ".init"
    init.mkdir(parents=True)
    old = [init / "stale.log", init / "stale.yaml"]
    young = [init / "young.log", init / "young.yaml"]
    for path in (*old, *young):
        path.write_text("x")
        os.utime(path, (0, 0) if path in old else None)

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        raise Killed()

    monkeypatch.setattr(operators.source, "spawn", spawn)
    with pytest.raises(Killed):
        init_operator(tmp_path)._write_config(tmp_path / "cfg" / "shop.yaml", {}, "rivet")
    assert not any(p.exists() for p in old) and all(p.exists() for p in young)


def test_a_killed_init_step_whose_log_is_already_gone_still_raises_the_kill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        (tmp_path / "w" / "check.log").unlink()
        raise Killed()

    monkeypatch.setattr(operators.source, "spawn", spawn)
    (tmp_path / "w").mkdir()
    with pytest.raises(Killed):
        init_operator(tmp_path)._rivet("rivet", ["check"], {}, tmp_path / "w")


def test_a_staged_copy_of_the_config_an_interrupt_cut_short_is_removed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Issue #151 review F8: `staged` was made before the `try`, so an interrupt in its copy left it behind."""
    import shutil

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        if "-o" in argv:
            Path(argv[argv.index("-o") + 1]).write_text("exports: []\n")
        return 0

    def cut(source: Any, target: Any) -> None:
        Path(target).write_text("exp")
        raise Killed()

    (tmp_path / "state").mkdir()
    monkeypatch.setattr(operators.source, "spawn", spawn)
    monkeypatch.setattr(shutil, "copyfile", cut)
    with pytest.raises(Killed):
        init_operator(tmp_path)._write_config(tmp_path / "cfg" / "shop.yaml", {}, "rivet")
    assert list((tmp_path / "cfg").glob(".*.tmp")) == []


def test_a_successful_init_whose_first_step_log_is_gone_before_the_cleanup_still_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        if "-o" in argv:
            Path(argv[argv.index("-o") + 1]).write_text("exports: []\n")
        if argv[1] == "check":
            (Path(cwd) / "init.log").unlink()
        return 0

    (tmp_path / "state").mkdir()
    monkeypatch.setattr(operators.source, "spawn", spawn)
    written = init_operator(tmp_path)._write_config(tmp_path / "cfg" / "shop.yaml", {}, "rivet")
    assert written["written"] is True and not list((tmp_path / "state" / ".init").glob("*.log"))


def test_a_copy_cut_short_before_it_made_the_staged_file_still_raises_its_own_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        if "-o" in argv:
            Path(argv[argv.index("-o") + 1]).write_text("exports: []\n")
        return 0

    def cut(source: Any, target: Any) -> None:
        raise Killed()

    (tmp_path / "state").mkdir()
    monkeypatch.setattr(operators.source, "spawn", spawn)
    monkeypatch.setattr(shutil, "copyfile", cut)
    with pytest.raises(Killed):
        init_operator(tmp_path)._write_config(tmp_path / "cfg" / "shop.yaml", {}, "rivet")


def test_a_staged_copy_a_killed_process_left_is_pruned_by_age_at_the_next_init(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    old, young = cfg / ".shop.yaml.111.tmp", cfg / ".shop.yaml.222.tmp"
    other = cfg / ".other.yaml.111.tmp"
    for path in (old, young, other):
        path.write_text("x")
    for path in (old, other):
        os.utime(path, (0, 0))

    def spawn(argv: list[str], out: Any, err: Any, env: Any, cwd: str, on_process: Any) -> int:
        if "-o" in argv:
            Path(argv[argv.index("-o") + 1]).write_text("exports: []\n")
        return 0

    (tmp_path / "state").mkdir()
    monkeypatch.setattr(operators.source, "spawn", spawn)
    init_operator(tmp_path)._write_config(cfg / "shop.yaml", {}, "rivet")
    assert not old.exists() and young.exists() and other.exists()


def test_a_config_copy_an_interrupt_cut_short_leaves_no_temp_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Issue #152 review N4: `os.replace` interrupted after `mkstemp` left `.rivet.yaml.XXXX` for good."""

    def cut(source: str, target: Path) -> None:
        raise Killed()

    folder = tmp_path / "copies"
    folder.mkdir()
    monkeypatch.setattr(os, "replace", cut)
    with pytest.raises(Killed):
        fsutil._write_atomic(folder / "rivet.yaml", b"exports: []\n")
    assert list(folder.iterdir()) == []


def test_a_config_copy_leaves_only_the_copy(tmp_path: Path) -> None:
    folder = tmp_path / "copies"
    folder.mkdir()
    fsutil._write_atomic(folder / "rivet.yaml", b"exports: []\n")
    assert [p.name for p in folder.iterdir()] == ["rivet.yaml"]
    assert (folder / "rivet.yaml").read_bytes() == b"exports: []\n"


def test_a_temp_file_a_killed_process_left_is_pruned_by_age_at_the_next_copy(tmp_path: Path) -> None:
    folder = tmp_path / "copies"
    folder.mkdir()
    old, fresh, other = (folder / name for name in (".rivet.yaml.old1", ".rivet.yaml.new1", ".other.yaml.old1"))
    for path in (old, fresh, other):
        path.write_text("x")
    past = old.stat().st_mtime - 2 * fsutil.STALE_AFTER
    os.utime(old, (past, past))
    os.utime(other, (past, past))
    fsutil._write_atomic(folder / "rivet.yaml", b"exports: []\n")
    assert sorted(p.name for p in folder.iterdir()) == [".other.yaml.old1", ".rivet.yaml.new1", "rivet.yaml"]
