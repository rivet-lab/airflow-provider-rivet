"""The export lock at its edges: which file a command locks and what it says it covers, the wait for a held lock (its
record, its deadline, a stop while waiting), its release, and the reaping of a stopped rivet process. Mutant ids are
the mutmut names of airflow_provider_rivet/invocation.py."""

from __future__ import annotations

import fcntl
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from airflow_provider_rivet import invocation
from airflow_provider_rivet import locks as lock_module
from airflow_provider_rivet.invocation import process
from airflow_provider_rivet.locks import Busy, Stopped
from airflow_provider_rivet.names import hashed_name, keyed_name, path_name
from airflow_provider_rivet.source_key import source_identity

SOURCE = {"type": "postgres", "url_env": "SRC_URL"}


def lock_session(tmp_path: Path, command: str, export: str | None, table: str | None = None, exports=(("orders", ("users",)),)):
    config = tmp_path / "rivet.yaml"
    config.write_text("")
    (tmp_path / "state").mkdir(exist_ok=True)
    pf = {"exports": [{"name": name, "tables": list(tables)} for name, tables in exports], "source": SOURCE}
    return SimpleNamespace(
        pf=SimpleNamespace(state_dir=tmp_path / "state", config=pf),
        req=SimpleNamespace(command=command, export=export, table=table, config=str(config), env={}),
    )


def run_key(name: str) -> str:
    return keyed_name(name, source_identity(SOURCE, {}))


def test_plan_and_a_task_without_a_state_directory_take_no_lock(tmp_path: Path) -> None:
    """`plan` only reads; no state directory means no lock."""
    assert lock_module._lock_paths(lock_session(tmp_path, "plan", "orders")) == []
    s = lock_session(tmp_path, "run", "orders")
    s.pf.state_dir = None
    assert lock_module._lock_paths(s) == []


def test_each_command_locks_its_own_files_and_names_what_it_covers(tmp_path: Path) -> None:
    """A run locks `locks/run/<export, source>`; a load or compact of a table locks its table file; an export without
    a table also locks every table it holds; the whole config locks every export's file."""
    locks = tmp_path / "state" / "airflow" / "locks"
    table = locks / "table" / f"{hashed_name('orders', 'users')}.lock"
    cases = {
        ("run", "orders", None): {(locks / "run" / f"{run_key('orders')}.lock", "export `orders`")},
        ("apply", None, None): {(locks / "run" / f"{run_key('orders')}.lock", "export `orders` of the config")},
        ("load", "orders", "users"): {(table, "table `users` of `orders`")},
        ("compact", "orders", "users"): {(table, "table `users` of `orders`")},
        ("load", None, "users"): {(table, "table `users` of `orders`")},
        ("compact", "orders", None): {
            (locks / f"{path_name('orders')}.lock", "export `orders`"),
            (table, "table `users` of `orders`"),
        },
    }
    for (command, export, tbl), want in cases.items():
        got = set(lock_module._lock_paths(lock_session(tmp_path, command, export, tbl)))
        assert got == want, (command, export, tbl)


def test_a_config_reached_through_a_symlink_locks_by_the_path_the_dag_gave(tmp_path: Path) -> None:
    """git-sync swaps `repo -> rev-<sha>`; the lock of a config without exports stays one file across syncs."""
    s = lock_session(tmp_path, "apply", None, exports=())
    (tmp_path / "repo").symlink_to(tmp_path)
    s.req.config = str(tmp_path / "repo" / "rivet.yaml")
    want = tmp_path / "state" / "airflow" / "locks" / "run" / f"{hashed_name('config', s.req.config)}.lock"
    assert lock_module._lock_paths(s) == [(want, "the config")]


class Clock:
    """`time` for the lock wait: monotonic stands still unless `sleep` moves it."""

    def __init__(self) -> None:
        self.now, self.sleeps = 100.0, []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def held(tmp_path: Path):
    """A lock file another open file description holds; the descriptor the task waits on."""
    path = tmp_path / "x.lock"
    holder = os.open(path, os.O_RDWR | os.O_CREAT)
    fcntl.flock(holder, fcntl.LOCK_EX)
    fd = os.open(path, os.O_RDWR)
    yield path, fd
    os.close(fd)
    os.close(holder)


def wait_session(lock_wait: int, stopped=None):
    events: list[dict] = []
    s = SimpleNamespace(req=SimpleNamespace(lock_wait=lock_wait, command="load"), stopped=stopped, emit=events.append)
    return s, events


def test_a_lock_held_past_lock_wait_is_busy_after_polling_and_the_wait_is_recorded_once(
    held, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_wait_for_lock 20/21/27-29/35-37 and Busy 2/3: one record however many polls; Busy names the lock, the unit
    and the seconds waited."""
    path, fd = held
    clock = Clock()
    monkeypatch.setattr(lock_module, "time", clock)
    s, events = wait_session(1)
    with pytest.raises(Busy) as busy:
        lock_module._wait_for_lock(s, fd, path, "export `orders`")
    assert events == [{"event": "rivet.lock.wait", "lock": str(path), "unit": "export `orders`", "lock_wait": 1}]
    assert len(clock.sleeps) == 5 and set(clock.sleeps) == {lock_module.LOCK_POLL}
    assert str(busy.value) == (
        f"[RIVET_AIRFLOW_EXPORT_BUSY] the lock {path} of export `orders` stayed held for 1 s: another try of this task, "
        "or a rivet process an earlier try left running, still works on it. rivet was not started; the task is retried"
    )


def test_a_lock_wait_of_zero_is_busy_at_once(held, monkeypatch: pytest.MonkeyPatch) -> None:
    """_wait_for_lock 7/34: no poll when the deadline is now (`>=`, and no one-second floor)."""
    path, fd = held
    clock = Clock()
    monkeypatch.setattr(lock_module, "time", clock)
    with pytest.raises(Busy):
        lock_module._wait_for_lock(wait_session(0)[0], fd, path, "u")
    assert clock.sleeps == []


def test_a_stop_while_waiting_raises_stopped_naming_the_step(held, monkeypatch: pytest.MonkeyPatch) -> None:
    """_wait_for_lock 17/18 and Stopped 1."""
    path, fd = held
    monkeypatch.setattr(lock_module, "time", Clock())
    with pytest.raises(Stopped) as stopped:
        lock_module._wait_for_lock(wait_session(60, stopped=lambda: True)[0], fd, path, "u")
    assert stopped.value.step == "load"
    assert str(stopped.value) == "the task was stopped before rivet load started; rivet load was not run"


def test_releasing_the_lock_forgets_its_descriptor(tmp_path: Path) -> None:
    """_release_lock 1."""
    fd = os.open(tmp_path / "l", os.O_RDWR | os.O_CREAT)
    fcntl.flock(fd, fcntl.LOCK_EX)
    s = SimpleNamespace(lock_fds=(7, fd))
    lock_module._release_lock(s, fd)
    assert s.lock_fds == (7,)
    probe = os.open(tmp_path / "l", os.O_RDWR)
    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)  # unlocked, not merely forgotten
    os.close(probe)
    os.close(fd)


class SlowProc:
    """A process that outlives `waits` polls; records each timeout and the kill."""

    def __init__(self, clock: Clock, waits: int) -> None:
        self.clock, self.waits, self.timeouts, self.kills = clock, waits, [], []

    def wait(self, timeout: float) -> int:
        self.timeouts.append(timeout)
        if self.waits == 0:
            return -9
        self.waits -= 1
        self.clock.now += 10.0
        raise subprocess.TimeoutExpired("rivet", timeout)

    def kill(self) -> None:
        self.kills.append(self.clock.now)


def test_a_stopped_process_is_killed_once_it_outlives_the_grace_exactly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Running.wait 3/6/7: polled every 0.2 s; killed at the poll where `now - stop_at` reaches STOP_GRACE (30 s:
    the third 10-second poll), not before."""
    clock = Clock()
    clock.now = 1000.0
    monkeypatch.setattr(process, "time", clock)
    proc = SlowProc(clock, waits=3)
    running = invocation.Running(proc)  # type: ignore[arg-type]
    running.stop_at = 1000.0
    assert running.wait() == -9
    assert proc.kills == [1000.0 + process.STOP_GRACE] and set(proc.timeouts) == {0.2}


def test_a_lock_taken_after_a_wait_records_how_long_the_wait_took(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_wait_for_lock (#63, #61): the wait's end is recorded once, with the seconds from its start to the lock, so the
    task log can tell the wait from rivet's work."""
    path = tmp_path / "x.lock"
    holder = os.open(path, os.O_RDWR | os.O_CREAT)
    fcntl.flock(holder, fcntl.LOCK_EX)
    fd = os.open(path, os.O_RDWR)
    clock = Clock()

    def sleep(seconds: float) -> None:
        Clock.sleep(clock, seconds)
        if len(clock.sleeps) == 3:  # the other holder lets go during the third poll
            fcntl.flock(holder, fcntl.LOCK_UN)

    clock.sleep = sleep  # type: ignore[method-assign]
    monkeypatch.setattr(lock_module, "time", clock)
    s, events = wait_session(60)
    try:
        lock_module._wait_for_lock(s, fd, path, "export `orders`")
    finally:
        os.close(fd)
        os.close(holder)
    assert len(clock.sleeps) == 3
    assert events == [
        {"event": "rivet.lock.wait", "lock": str(path), "unit": "export `orders`", "lock_wait": 60},
        {"event": "rivet.lock.acquired", "lock": str(path), "unit": "export `orders`", "waited": clock.now - 100.0},
    ]
    assert events[1]["waited"] == pytest.approx(3 * lock_module.LOCK_POLL)


def test_a_free_lock_is_taken_without_a_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_wait_for_lock: no wait, no record of one."""
    monkeypatch.setattr(lock_module, "time", Clock())
    fd = os.open(tmp_path / "free.lock", os.O_RDWR | os.O_CREAT)
    s, events = wait_session(60)
    try:
        lock_module._wait_for_lock(s, fd, tmp_path / "free.lock", "u")
    finally:
        os.close(fd)
    assert events == []


def run_session(tmp_path: Path, export: str | None, exports: tuple[str, ...] = ("a", "b")) -> SimpleNamespace:
    s = lock_session(tmp_path, "run", export)
    s.pf.config = {"exports": [{"name": name} for name in exports]}
    s.req.lock_wait = 0
    s.emit, s.stopped, s.lock_fds = (lambda record: None), None, ()
    return s


def test_a_run_of_the_whole_config_excludes_a_run_of_one_of_its_exports(tmp_path: Path) -> None:
    """Measured on 0.2.0: the whole config locked `run/<config>` and an export `run/<export>`, so a whole-config run and
    a run of one of its exports both started, side by side (rivet's own lease then refused one as busy). The whole
    config now takes the lock of every export it runs, sorted, and each export's own run waits for it."""
    with lock_module._export_lock(run_session(tmp_path, None)):
        for export in ("a", "b"):
            with pytest.raises(Busy):
                with lock_module._export_lock(run_session(tmp_path, export)):
                    pass
    with lock_module._export_lock(run_session(tmp_path, "b")):
        with pytest.raises(Busy):
            with lock_module._export_lock(run_session(tmp_path, None)):
                pass


def test_a_whole_config_run_holds_every_lock_until_it_ends_and_rivet_inherits_them_all(tmp_path: Path) -> None:
    s = run_session(tmp_path, None)
    with lock_module._export_lock(s):
        assert len(s.lock_fds) == 2  # each step passes them to rivet (`pass_fds`)
    assert s.lock_fds == ()
    with lock_module._export_lock(run_session(tmp_path, "a")):
        pass  # released


def test_the_lock_wait_of_a_whole_config_run_is_per_lock_not_for_the_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_export_lock: `lock_wait` bounds the wait for each lock, so a run of the whole config that waits for every one of
    its exports can wait N x `lock_wait`; docs/operators.md says so."""
    s = run_session(tmp_path, None)
    s.req.lock_wait = 60
    run = tmp_path / "state" / "airflow" / "locks" / "run"
    run.mkdir(parents=True)
    holders = {}
    for name in ("a", "b"):
        holders[name] = os.open(run / f"{keyed_name(name, source_identity(None, {}))}.lock", os.O_RDWR | os.O_CREAT)
        fcntl.flock(holders[name], fcntl.LOCK_EX | fcntl.LOCK_NB)
    clock = Clock()

    def sleep(seconds: float) -> None:
        Clock.sleep(clock, seconds)
        if len(clock.sleeps) == 100:  # 20 s in: the first export's holder lets go
            fcntl.flock(holders["a"], fcntl.LOCK_UN)
        if len(clock.sleeps) == 350:  # 70 s in, 50 s into the second wait: the second lets go
            fcntl.flock(holders["b"], fcntl.LOCK_UN)

    clock.sleep = sleep  # type: ignore[method-assign]
    monkeypatch.setattr(lock_module, "time", clock)
    try:
        with lock_module._export_lock(s):
            assert len(s.lock_fds) == 2
    finally:
        for fd in holders.values():
            os.close(fd)
    assert clock.now - 100.0 == pytest.approx(70.0) and clock.now - 100.0 > s.req.lock_wait
