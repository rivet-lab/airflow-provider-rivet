"""Test harness: a throwaway AIRFLOW_HOME, a fake `rivet`, a plain task instance, and real DAG runs through `dag.test()`."""

from __future__ import annotations

import functools
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import rivet_cli

os.environ["AIRFLOW_HOME"] = tempfile.mkdtemp(prefix="rivet-provider-airflow-home-")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

import pytest

from airflow_provider_rivet import checks
from airflow_provider_rivet.capabilities import MIN_RIVET_VERSION

PACKAGE_ROOT = Path(__file__).resolve().parents[1]
# The documentation: the README (the front page) and the pages under docs/ it links to.
#: The front page and every docs page; SUMMARY.md is the docs site's navigation, not a page.
DOC_FILES = (PACKAGE_ROOT / "README.md", *sorted(p for p in (PACKAGE_ROOT / "docs").glob("*.md") if p.name != "SUMMARY.md"))
DOCS = "\n".join(p.read_text() for p in DOC_FILES)


def says(text: object, *parts: object) -> bool:
    """Assert that a message holds every name, code, status and value that says what it reports; the prose around them is free."""
    shown = str(text)
    missing = [str(p) for p in parts if str(p) not in shown]
    assert not missing, f"{shown!r} does not hold {missing}"
    return True


def doc_section(heading: str) -> str:
    """The text under one heading of the one doc page that has it, up to the next heading of the same or a higher level."""
    pages = [t for t in (p.read_text() for p in DOC_FILES) if re.search(rf"^{re.escape(heading)}$", t, re.M)]
    assert len(pages) == 1, f"{heading!r} is a heading of {len(pages)} doc pages, not one"
    level = heading.split(" ", 1)[0]
    start = pages[0].index(heading + "\n") + len(heading) + 1
    stop = re.compile(rf"^#{{1,{len(level)}}} ", re.M).search(pages[0], start)
    return pages[0][start : stop.start() if stop else len(pages[0])]


RIVET_SRC = Path(os.environ.get("RIVET_SRC") or PACKAGE_ROOT.parent / "rivet").resolve()
FIXTURES = RIVET_SRC / "tests" / "fixtures" / "scheduler"
SECRET = "postgresql://rivet:s3cr3t-pw@db.internal:5432/app"
#: A config rivet 0.32.2 itself reads (tests/test_fake_rivet.py runs the real binary over it): the fake does not parse
#: configs as strictly, so a field rivet requires is not seen missing here until that guard runs.
CONFIG = """\
source:
  type: postgres
  url_env: RIVET_PG_URL
exports:
  - name: orders
    query: SELECT * FROM orders
    mode: full
    format: parquet
    destination: {type: local, path: ./out/}
  - name: users
    query: SELECT * FROM users
    mode: incremental
    cursor_column: id
    format: parquet
    destination: {type: local, path: ./out/}
  - name: orders_cdc
    mode: cdc
    tables: [orders, users]
    format: parquet
    destination: {type: local, path: ./out/}
  - name: events
    query: SELECT * FROM events
    mode: incremental
    cursor_column: id
    format: parquet
    destination: {type: local, path: ./out/}
  - name: countries
    query: SELECT * FROM countries
    mode: full
    format: parquet
    destination: {type: local, path: ./out/}
"""


def fixture(name: str) -> Any:
    """One pinned contract fixture of the Rust repo."""
    return json.loads((FIXTURES / name).read_text())


class FakeTI:
    """The task-instance surface the operators use."""

    def __init__(self, task_id: str = "task", try_number: int = 1, max_tries: int = 2, store: dict | None = None) -> None:
        self.dag_id = "dag"
        self.task_id = task_id
        self.run_id = "manual__2026-10-06"
        self.try_number = try_number
        self.max_tries = max_tries
        self.map_index = -1
        self.store = store if store is not None else {}

    def xcom_push(self, key: str, value: Any) -> None:
        """Keep the value under (task, key)."""
        json.dumps(value)
        self.store[(self.task_id, key)] = value

    def xcom_pull(self, task_ids: Any = None, key: str = "return_value") -> Any:
        """One value for a task id; for several, a sequence with Airflow 2.10's truth-value trap."""
        if isinstance(task_ids, str):
            return self.store.get((task_ids, key))
        return LazyPull([self.store[(t, key)] for t in task_ids if (t, key) in self.store])


class LazyPull:
    """`LazyXComSelectSequence` as Airflow 2.10.5 behaves: iterable, and `bool()` of an empty one raises."""

    def __init__(self, values: list) -> None:
        self.values = values

    def __iter__(self) -> Any:
        return iter(self.values)

    def __bool__(self) -> bool:
        if not self.values:
            raise TypeError("__bool__ should return bool, returned NoneType")
        return True


PRODUCT_SUBCOMMANDS = ("run", "plan", "apply", "load", "compact", "init", "check")


@functools.cache
def real_help() -> dict[str, str]:
    """`rivet <sub> --help` of the installed rivet-cli, verbatim, for each subcommand the package calls."""
    real = rivet_cli.path()
    return {
        sub: subprocess.run([real, sub, "--help"], capture_output=True, text=True, check=True).stdout
        for sub in PRODUCT_SUBCOMMANDS
    }


def install_fake(bin_dir: Path) -> None:
    """Write the fake `rivet` into a bin dir, with the installed binary's help it answers from."""
    body = (Path(__file__).parent / "fake_rivet.py").read_text()
    script = bin_dir / "rivet"
    script.write_text(f"#!{sys.executable}\n{body}")
    script.chmod(0o755)
    shutil.copy(Path(__file__).parent / "rivet_shapes.py", bin_dir / "rivet_shapes.py")
    (bin_dir / "help.json").write_text(json.dumps(real_help()))


class Rig:
    """A fake binary, a config, a state directory, and the calls and log records of one test."""

    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.bin = tmp / "bin"
        self.bin.mkdir()
        install_fake(self.bin)
        self.state_dir = tmp / "state"
        self.state_dir.mkdir()
        self.config_dir = tmp / "cfg"
        self.config_dir.mkdir()
        self.config = self.config_dir / "pg.yaml"
        self.config.write_text(CONFIG)
        self.records: list[dict] = []
        self.spec: dict = {}
        self.scenario()

    def scenario(self, **spec: Any) -> None:
        """Set what the fake binary does next."""
        self.spec = {
            "version": ".".join(map(str, MIN_RIVET_VERSION)),
            "record_env": ["RIVET_PG_URL", "RIVET_STATE_URL"],
            "leak_env": ["RIVET_PG_URL"],
            **spec,
        }
        (self.bin / "scenario.json").write_text(json.dumps(self.spec))

    def copy(self, export: str | None = None, config: Path | None = None) -> Path:
        """Where the package materialises a config in the state directory: named after the source path's hash."""
        source = (config or self.config).resolve()
        digest = hashlib.sha256(str(source).encode()).hexdigest()[:8]
        suffix = f"--{export}" if export else ""
        return self.state_dir / f"{source.stem}.{digest}{suffix}{source.suffix}"

    def calls(self) -> list[dict]:
        """Every non-probe call the fake binary received."""
        log = self.bin / "calls.jsonl"
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

    def argv(self, sub: str) -> list[str]:
        """The argv of the last call of one subcommand."""
        return [c["argv"] for c in self.calls() if c["argv"][0] == sub][-1]

    def applied_with_a_load_on_another_state_dir(self) -> tuple[dict, dict, Any]:
        """The store and the payload of an apply that ran, and a load task downstream of it with a state directory of its own."""
        from airflow_provider_rivet.operators import RivetApplyOperator, RivetLoadOperator

        store: dict = {}
        first = self.operator(RivetApplyOperator, task_id="apply.orders", export="orders")
        payload, _ = self.run(first, FakeTI("apply.orders", store=store))
        store[("apply.orders", "return_value")] = payload
        other = self.tmp / "other-state"
        other.mkdir()
        load = self.operator(RivetLoadOperator, task_id="load.orders", export="orders", state_dir=str(other))
        load.upstream_task_ids.add("apply.orders")
        return store, payload, load

    def operator(self, cls: Any, **kwargs: Any) -> Any:
        """An operator wired to the fake binary, recording its structured log lines."""
        kwargs.setdefault("task_id", "task")
        kwargs.setdefault("config", str(self.config))
        kwargs.setdefault("state_dir", str(self.state_dir))
        kwargs.setdefault("env", {"RIVET_PG_URL": SECRET})
        kwargs.setdefault("deployment", "local")
        op = cls(rivet_bin=str(self.bin / "rivet"), retries=2, **kwargs)
        original = op._emit

        def record(entry: dict) -> None:
            self.records.append(entry)
            original(entry)

        op._emit = record
        return op

    def run(self, op: Any, ti: FakeTI | None = None) -> tuple[Any, FakeTI]:
        """Execute an operator; return (payload or raised exception, the task instance)."""
        ti = ti or FakeTI(task_id=op.task_id)
        try:
            return op.execute({"ti": ti, "run_id": ti.run_id}), ti
        except Exception as exc:
            return exc, ti

    def events(self, name: str) -> list[dict]:
        """Log records of one event name."""
        return [r for r in self.records if r.get("event") == name]


PLANTED = "hunter2-planted-by-a-connection"


@pytest.fixture
def planted() -> str:
    """A value registered with Airflow's secrets masker, as a Connection's password is when a task reads it."""
    try:
        from airflow.sdk.log import mask_secret
    except ImportError:
        from airflow.utils.log.secrets_masker import mask_secret
    mask_secret(PLANTED)
    return PLANTED


def raising(exc: Exception) -> Any:
    """`invoke` that raises before any rivet process starts."""

    def invoke(*_: Any) -> Any:
        raise exc

    return invoke


@pytest.fixture(autouse=True)
def own_temp_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Each test gets its own `tempfile.gettempdir()`, so a stateless worker's files stay inside the test."""
    path = tmp_path / "tmp"
    path.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(path))
    monkeypatch.delenv("RIVET_STATE_URL", raising=False)
    return path


@pytest.fixture(autouse=True)
def pauses(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The seconds a preflight check would sleep between connection tries, recorded instead of slept."""
    slept: list[float] = []
    monkeypatch.setattr(checks.base, "sleep", slept.append)
    return slept


@pytest.fixture(autouse=True)
def no_inherited_git_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drop every GIT_* variable: a git hook exports GIT_DIR into the process that runs pytest."""
    for name in [n for n in os.environ if n.startswith("GIT_")]:
        monkeypatch.delenv(name)


def real_repo_state(repo: Path) -> tuple[str, str, str]:
    """HEAD, porcelain status and core.bare of `repo`, read with no GIT_* variable."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def git(*args: str) -> str:
        return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, env=env).stdout

    return git("rev-parse", "HEAD"), git("status", "--porcelain"), git("config", "--get", "core.bare")


@pytest.fixture(autouse=True, scope="session")
def real_repository_untouched() -> Iterator[None]:
    """The repository this package lives in keeps its HEAD, status and core.bare across the whole session."""
    before = real_repo_state(PACKAGE_ROOT)
    yield
    after = real_repo_state(PACKAGE_ROOT)
    assert after == before, f"the test session changed the real repository: {before!r} -> {after!r}"


@pytest.fixture
def rig(tmp_path: Path) -> Rig:
    """A fresh rig per test."""
    return Rig(tmp_path)


@pytest.fixture(scope="session")
def airflow_db() -> str:
    """A migrated SQLite metadata database in the throwaway AIRFLOW_HOME; the path of that home."""
    from airflow.utils import db

    db.resetdb()
    return os.environ["AIRFLOW_HOME"]


class DagRig(Rig):
    """A rig whose DAGs are written to the dags folder and run by `dag.test()` with real task instances."""

    def __init__(self, tmp: Path, home: str) -> None:
        super().__init__(tmp)
        self.home = Path(home)
        (self.home / "dags").mkdir(exist_ok=True)

    def run_dag(
        self, builder: str, dag_id: str, env: dict | None = None, failures_to: Path | None = None, **kwargs: Any
    ) -> tuple[str, dict[str, str]]:
        """Build a DAG with one of the package's builders and run it; (run state, state by task id).

        With `failures_to`, `default_args` carries a failure callback that appends the failed task's id to that file.
        """
        kwargs.setdefault("config", str(self.config))
        kwargs.setdefault("state_dir", str(self.state_dir))
        kwargs.setdefault("default_args", {"retries": 0})
        op = {"rivet_bin": str(self.bin / "rivet"), "deployment": "local"}
        kwargs["operator_kwargs"] = {**op, **kwargs.get("operator_kwargs", {})}
        env = env or {"RIVET_PG_URL": SECRET}
        return self.run_source(
            dag_id,
            "import os\n"
            f"from airflow_provider_rivet.dags import {builder}\n"
            f"kwargs = {kwargs!r}\n"
            f"kwargs['operator_kwargs']['env'] = {{name: os.environ[name] for name in {sorted(env)!r}}}\n"
            "def record(context):\n"
            f"    with open({str(failures_to)!r}, 'a') as log:\n"
            "        log.write(context['ti'].task_id + '\\n')\n"
            + ("kwargs['default_args']['on_failure_callback'] = record\n" if failures_to else "")
            + f"dag = {builder}({dag_id!r}, **kwargs)\n",
            env,
        )

    def run_source(self, dag_id: str, source: str, env: dict | None = None) -> tuple[str, dict[str, str]]:
        """Write a DAG file whose module defines `dag`, run it; (run state, state by task id, `[i]` added when mapped)."""
        env = env or {"RIVET_PG_URL": SECRET}
        path = self.home / "dags" / f"{dag_id}.py"
        path.write_text(source)
        before = {name: os.environ.get(name) for name in env}
        os.environ.update(env)
        try:
            spec = importlib.util.spec_from_file_location(dag_id, path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            run = module.dag.test()
            states = {
                ti.task_id + ("" if ti.map_index in (-1, None) else f"[{ti.map_index}]"): str(
                    getattr(ti.state, "value", ti.state)
                )
                for ti in run.get_task_instances()
            }
            return str(getattr(run.state, "value", run.state)), states
        finally:
            path.unlink()
            for name, value in before.items():
                os.environ.pop(name, None) if value is None else os.environ.__setitem__(name, value)

    def ran(self) -> list[tuple[str, str]]:
        """(subcommand, export) of every call the fake binary received."""
        return [(c["argv"][0], c["export"]) for c in self.calls()]


@pytest.fixture
def dag_rig(tmp_path: Path, airflow_db: str) -> DagRig:
    """A fresh rig per test over the session's metadata database."""
    return DagRig(tmp_path, airflow_db)
