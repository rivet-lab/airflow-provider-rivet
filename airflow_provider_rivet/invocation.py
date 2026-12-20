"""The one place a rivet process is built, run, read and classified; it imports nothing from Airflow."""

from __future__ import annotations

import contextlib
import ctypes
import fcntl
import fnmatch
import functools
import glob
import hashlib
import itertools
import json
import os
import re
import shutil
import signal as _signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import _yaml
from .codes import Code
from .events import Event
from .exports import named_exports
from .preflight import STATE_URL_ENV, Preflight, PreflightRefusal, _exists, _stat, run_preflight, selects_state
from .reading import Reading, _json_of, _Step, config_target  # noqa: F401  (config_target is re-exported)
from .result import SUBCOMMAND, ErrorObject, UnitResult, worst
from .source_key import source_identity
from .stderr import Follower, lines_of, tail_lines

Emit = Callable[[dict[str, Any]], None]
ENV_ALLOWLIST = (
    "PATH", "HOME", "USER", "LOGNAME", "TZ", "LANG", "LC_*", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "no_proxy", "all_proxy",
    "KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT",
)  # fmt: skip
COPY_NAME_BYTES = 200  # the longest name of a config's copy (`copy_name`)
CLOUD_ENV = {
    "gcp": ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT"),
    "aws": ("AWS_*",),
    "azure": ("AZURE_*",),
}
STOP_GRACE = 30.0  # seconds a stopped rivet process gets between SIGTERM and SIGKILL
QUERY_OWNERS = ".rivet_airflow_query_files.json"
STALE_AFTER = 24 * 3600  # seconds after which an expired plan artifact or an untouched crashed ledger is pruned
PLAN_ERRORS = (ValueError, KeyError, IndexError, TypeError, AttributeError)
_SAFE = re.compile(r"[^A-Za-z0-9_.-]+")
_PLAIN = re.compile(r"[a-z0-9_][a-z0-9_.-]{0,79}")
_HASHED = re.compile(r".*-[0-9a-f]{12}")
_LOG_FILE = re.compile(r"^(?P<attempt>.+)\.[a-z]+\.(?:stderr|stdout)\.log$")
LOCK_POLL = 0.2  # seconds between two tries of a held export lock
BUSY_CODE = Code.EXPORT_BUSY
PR_SET_PDEATHSIG = 1  # <linux/prctl.h>
WORK, PLANS, CRASHED, LOCKS, LOGS = "airflow", "plans", "crashed", "locks", "logs"
LOCK_SCOPE = {"run": "run", "cdc_run": "run", "apply": "run", "load": "load", "compact": "load", "plan": None}


def worker_environment(
    passthrough: Sequence[str] = (), clouds: Sequence[str] = (), environ: Mapping[str, str] | None = None
) -> dict[str, str]:
    """The worker's variables a rivet process may inherit: the allow-list, plus the named extras."""
    patterns = [*ENV_ALLOWLIST, *passthrough, *(name for cloud in clouds for name in CLOUD_ENV[cloud])]
    source = os.environ if environ is None else environ
    return {k: v for k, v in source.items() if any(fnmatch.fnmatchcase(k, pattern) for pattern in patterns)}


def crashed_ledger(state_dir: str | Path, dag_id: str, run_id: str, task_part: str) -> Path:
    """The crashed-retry ledger of one task of one DAG run, in the DAG's work folder where `_prune_stale` finds it."""
    return Path(state_dir) / WORK / path_name(dag_id) / CRASHED / f"{path_name(run_id, task_part)}.json"


def hashed_name(*parts: Any) -> str:
    """A readable form of the parts plus 12 hex digits of the SHA-256 of their JSON list; never a plain name."""
    texts = [str(part) for part in parts]
    readable = "__".join(_SAFE.sub("_", text) for text in texts)[:80]
    return f"{readable}-{hashlib.sha256(json.dumps(texts).encode()).hexdigest()[:12]}"


def keyed_name(name: Any, *keys: Any) -> str:
    """`name`'s readable form plus 12 hex digits of the SHA-256 of the name and the keys: no text of a key in the result."""
    texts = [str(name), *(str(key) for key in keys)]
    return f"{_SAFE.sub('_', texts[0])[:80]}-{hashlib.sha256(json.dumps(texts).encode()).hexdigest()[:12]}"


def path_name(*parts: Any) -> str:
    """One path component for user-supplied names, never shared by two different inputs.

    A lone lower-case name of safe characters is kept as it is. Anything else (other characters, upper case,
    several parts, a leading dot, over 80 characters, or a name shaped like `hashed_name`'s output) is hashed.
    """
    texts = [str(part) for part in parts]
    if len(texts) == 1 and _PLAIN.fullmatch(texts[0]) and not _HASHED.fullmatch(texts[0]):
        return texts[0]
    return hashed_name(*texts)


def undeclared_state_variables(env: Mapping[str, str], environ: Mapping[str, str] | None = None) -> list[str]:
    """The state variable, when the worker's value names a state rivet opens (PostgreSQL or a `sqlite:` file) and the task's environment has no entry for it."""
    source = os.environ if environ is None else environ
    return [STATE_URL_ENV] if selects_state(source) and STATE_URL_ENV not in env else []


def plan_layout(plan: Any) -> list[dict[str, Any]]:
    """Waves of a `rivet plan --format json` document, lowest first; raises one of PLAN_ERRORS when it is not one.

    Several planned exports print as an array whose objects carry the campaign; one planned export prints as its
    bare object with no campaign, and its one wave is its own `export_recommendation` (D10).
    """
    if isinstance(plan, dict):
        rec = plan["prioritization"]["export_recommendation"]
        name = plan["export_name"]
        if not isinstance(name, str) or rec["export_name"] != name:  # no name there: KeyError, as the cost line read it
            raise ValueError("the plan's recommendation names another export")
        campaign = {"waves": [{"wave": int(rec["recommended_wave"]), "exports": [name]}], "ordered_exports": [rec]}
    else:
        campaign = plan[0]["prioritization"]["campaign"]
    cost = {e["export_name"]: e.get("cost_class") for e in campaign.get("ordered_exports", [])}
    waves = sorted(campaign["waves"], key=lambda w: w["wave"])
    layout = [
        {"wave": w["wave"], "exports": list(w["exports"]), "heavy": [n for n in w["exports"] if cost.get(n) != "low"]}
        for w in waves
        if w["exports"]
    ]
    if not layout:
        raise ValueError("the plan has no wave with an export")
    return layout


@dataclass
class Request:
    """Everything one rivet task needs; secrets are only ever inside `env`."""

    command: str
    config: str
    env: Mapping[str, str]
    export: str | None = None
    table: str | None = None
    rivet_bin: str = "rivet"
    state_dir: str | None = None
    deployment: str = "auto"
    # The scheduler's executor when it may run one DAG's tasks on several hosts and the DAG did not declare one host.
    spreads_hosts: str | None = None
    extra_args: Sequence[str] = ()
    lock_wait: int = 600
    rivet_notifications: bool = False
    plan_file: str | None = None
    cwd: str | None = None
    stderr_dir: str | None = None
    stream_stderr: bool = False
    progress_every: float | None = 60
    log_keep: int | None = 10
    label: Sequence[Any] = ("dag", "run", "task", 1)
    series: int | None = None
    upstream_markers: Sequence[str] = ()

    def __post_init__(self) -> None:
        if self.table:  # one spelling for the argv, the table lock and the summary read
            self.table = warehouse_table(self.table)


def warehouse_table(table: str) -> str:
    """The name `rivet load --table` takes for a captured table: a schema-qualifying dot folded to `_` (`dbo.orders` is
    loaded as `dbo_orders`; rivet's `folded_table`, src/load/plan.rs), a bare name as it is."""
    return str(table).replace(".", "_")


def decision_of(error: ErrorObject | None) -> str:
    """The retry table: `success`, `retry` (transient budget), `retry_crashed` (its own budget) or `fail`.

    A plain function, not the property body, so mutation testing reaches it (mutmut skips decorated functions)."""
    if error is None:
        return "success"
    if error.class_ == "crashed":
        return "retry_crashed"
    return "retry" if error.retryable else "fail"


@dataclass
class Outcome:
    """What a task reports: its units, the representative error and what the binary could not do."""

    command: str
    units: list[UnitResult] = field(default_factory=list)
    error: ErrorObject | None = None
    exit_status: int | None = 0
    signal: int | None = None
    degraded: list[str] = field(default_factory=list)
    stderr_path: str | None = None
    marker: str | None = None
    # `sqlite` or `postgres`: where rivet's state lives, so the operator knows whether this worker's disk is the only
    # one its tries run on (not in XCom).
    state_kind: str | None = field(default=None, compare=False)
    rivet_version: str | None = None
    skip_reason: str | None = None

    @property
    def decision(self) -> str:
        """`success`, `retry` (transient budget), `retry_crashed` (its own budget) or `fail`."""
        return decision_of(self.error)

    def to_xcom(self) -> dict[str, Any]:
        """The XCom payload: units without `message`, never an environment value."""
        return {
            "command": self.command,
            "decision": self.decision,
            "units": [u.to_xcom() for u in self.units],
            "error": self.error.to_xcom() if self.error else None,
            "degraded": list(self.degraded),
            "exit_status": self.exit_status,
            "signal": self.signal,
            "stderr_path": self.stderr_path,
            "skip_reason": self.skip_reason,
            "state_marker": self.marker,
            "rivet_version": self.rivet_version,
        }


class Stopped(Exception):
    """Airflow asked the task to stop while no rivet process was running: the next step is not started (D40)."""

    def __init__(self, step: str) -> None:
        super().__init__(f"the task was stopped before rivet {step} started; rivet {step} was not run")
        self.step = step


class Busy(Exception):
    """The export's lock stayed held for `lock_wait` seconds: a try of this task, or a rivet process one left behind,
    still works on the export. No rivet process was started; the task is retried (G2)."""

    code = BUSY_CODE

    def __init__(self, lock: Path, unit: str, waited: int) -> None:
        super().__init__(
            f"[{BUSY_CODE}] the lock {lock} of {unit} stayed held for {waited} s: another try of this task, or a rivet "
            "process an earlier try left running, still works on it. rivet was not started; the task is retried"
        )


class _Session:
    """One task's invocation: its preflight result, working files and collected degradations."""

    lock_fds: tuple[int, ...] = ()  # the locks `_export_lock` holds; every step passes them to rivet

    def __init__(
        self, request: Request, pf: Preflight, emit: Emit, on_process: Callable | None, stopped: Callable[[], bool] | None = None
    ) -> None:
        self.req = request
        self.pf = pf
        self.emit = emit
        self.on_process = on_process
        self.stopped = stopped
        self.degraded: set[str] = set()
        self.read = Reading(self.degraded, pf.config, request.command)
        self.stderr_path: str | None = None
        self.tmp: Path | None = None
        self.owned: list[Path] = []
        dag, run = (path_name(part) for part in request.label[:2])
        task = hashed_name(request.label[2])
        attempt = f"try{int(request.label[3])}"
        self.run = run
        self.name = path_name(*request.label[1:3], attempt)
        self.global_name = path_name(*request.label[:3], attempt)
        self.log_name = f"{run}__{attempt}"
        try:
            self._make_dirs(dag, task)
        except OSError as exc:
            self._drop_tmp()
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot create a task folder: {exc}") from exc
        except BaseException:
            self._drop_tmp()
            raise

    def _make_dirs(self, dag: str, task: str) -> None:
        """The work folder (the state directory's, or a fresh temp one) and the stderr log folder."""
        if self.pf.state_dir is not None:
            self.work = _private_dir(self.pf.state_dir, WORK, dag)
        else:
            self.tmp = Path(tempfile.mkdtemp(prefix="rivet-airflow-"))
            self.work = self.tmp
        if self.req.stderr_dir:
            Path(self.req.stderr_dir).mkdir(parents=True, exist_ok=True)
            self.logs = _private_dir(Path(self.req.stderr_dir), dag, task)
        elif self.pf.state_dir is not None:
            self.logs = _private_dir(self.pf.state_dir, LOGS, dag, task)
        else:
            self.logs = _private_dir(_temp_base(), LOGS, dag, task)
            self.degraded.add("stderr_temp")

    def own(self, path: Path) -> Path:
        """Register a file this task's step creates, so `close` removes it on every exit."""
        self.owned.append(path)
        return path

    def _drop_tmp(self) -> None:
        """Remove the temp work folder of a diskless worker, if one was made."""
        if self.tmp is not None:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def close(self) -> None:
        """Remove the files the steps created, the scratch directory of a diskless worker and the log files past the retention."""
        for path in self.owned:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                self.emit({"event": Event.WARNING, "warning": "cleanup", "text": f"could not remove {path}; remove it by hand"})
        if self.tmp is not None:
            self._drop_tmp()
        else:
            _prune_stale(self.work)
        if self.req.log_keep is not None:
            _prune_logs(self.logs, max(1, self.req.log_keep))

    def config_for(self) -> str:
        """The config path rivet reads: the config itself, or a copy in the state directory. rivet resolves
        the config's relative paths (its SQLite state, a `cdc.checkpoint`, a `query_file`, a local destination) against
        the config's directory, so the copy puts all of them in the state directory (docs/state.md).

        The copy is named by the path the DAG gave, symlinks kept: git-sync swaps `repo -> rev-<sha>` on every sync, and a
        copy named by the resolved path would leave the previous copy behind, still naming the CDC checkpoint, which
        rivet 0.32.2 then refuses as another config's (`RIVET_SOURCE_CDC_CHECKPOINT_SHARED`)."""
        source = Path(self.req.config).resolve()
        named = Path(os.path.abspath(self.req.config))
        target_dir = self.pf.state_dir
        if target_dir is None or source.parent == target_dir.resolve():
            return str(source)
        if _query_refs(self.pf.config):
            with _query_files_lock(self, target_dir):
                _copy_query_files(self.pf.config, source, named, target_dir, self.req.export)
        return _write_atomic(target_dir / copy_name(named), source.read_bytes())

    def globals_for(self) -> list[str]:
        """The global flags of every rivet step (rivet >= 0.32.2 has all three on every subcommand)."""
        flags = ["--json-errors"]
        if not self.req.rivet_notifications:  # else the user keeps rivet's own `notifications:` on
            flags.append("--no-notify")
        return [*flags, "--lock-wait", str(self.req.lock_wait)]

    def step(self, name: str, argv: list[str], stdout_to: Path | None = None) -> _Step:
        """Run one rivet process with stdout and stderr sent to private files, and read its error line.

        A stop Airflow requested before this step raises `Stopped` instead of starting rivet: on Airflow 3 the SIGTERM
        handler returns, so a stop that met no running process is seen only here (D40).

        The process inherits the export's lock descriptor, so the lock is held as long as rivet lives, also when the
        task process dies first; on Linux it gets SIGTERM when the task process dies (G2)."""
        if self.stopped is not None and self.stopped():
            raise Stopped(name)
        stderr_path = self.logs / f"{self.log_name}.{name}.stderr.log"
        stdout_path = stdout_to or self.logs / f"{self.log_name}.{name}.stdout.log"
        self.emit({"event": Event.START, "step": name, "argv": _yaml.redacted_argv(argv), "stderr_path": str(stderr_path)})
        cwd = self.req.cwd or str(Path(self.req.config).resolve().parent)
        with _open_private(stdout_path) as out, _open_private(stderr_path) as err, self._follow(name, stderr_path):
            code = spawn(argv, out, err, self.req.env, cwd, self.on_process, self.lock_fds)
        self.emit(
            {
                "event": Event.STEP,
                "step": name,
                "exit_status": None if code < 0 else code,
                "signal": -code if code < 0 else None,
            }
        )
        self.stderr_path = str(stderr_path)
        lines, truncated = tail_lines(stderr_path)
        signal = -code if code < 0 else None
        return _Step(None if signal else code, signal, _error_line(lines), truncated or _has_broken_object(lines))

    def _follow(self, name: str, stderr_path: Path) -> Follower:
        """The follower of a step's stderr: its lines when the task streams them, and a heartbeat every `progress_every` s."""

        def line(raw: str) -> None:
            self.emit({"event": Event.STDERR, "step": name, "line": raw})

        def beat(elapsed: float, size: int, idle: float) -> None:
            self.emit(
                {
                    "event": Event.PROGRESS,
                    "step": name,
                    "elapsed": elapsed,
                    "stderr_bytes": size,
                    "idle": idle,
                    "stderr_path": str(stderr_path),
                }
            )

        return Follower(stderr_path, line if self.req.stream_stderr else None, beat, self.req.progress_every)

    def step_with_result(self, name: str, argv: list[str], result: Path) -> tuple[_Step, ErrorObject | None, Any]:
        """Run a step asked to write `result`, classify its exit and read the file (removed by `close`)."""
        self.own(result)
        step = self.step(name, argv)
        error = self.read.classify(step)
        doc = self.read.result_file(result, step)
        return step, error, doc

    def outcome(self, step: _Step, units: list[UnitResult], error: ErrorObject | None) -> Outcome:
        """Assemble the task's result and log one structured line per unit; a failed unit fails the task."""
        failed = [u.error for u in units if u.status == "failed" and u.error is not None]
        if error is None and failed:
            error = worst(failed)
            self.degraded.add("exit_zero_failed_unit")
        out = Outcome(
            command=self.req.command,
            units=units,
            error=error,
            exit_status=step.exit_status,
            signal=step.signal,
            degraded=sorted(self.degraded),
            stderr_path=self.stderr_path,
            marker=self.pf.marker,
            state_kind=self.pf.state_kind,
            rivet_version=self.pf.caps.version_text,
        )
        out.skip_reason = "; ".join(dict.fromkeys(u.skip_reason for u in units if u.skip_reason)) or None
        for unit in units:
            record = unit.to_xcom()
            record.update(record.pop("error") or {})
            extra = {
                "skip_reason": unit.skip_reason,
                "target": unit.target,
                "buffer": unit.buffer,
                "target_from": unit.target_from,
                "digest": unit.digest,
            }
            self.emit({"event": Event.UNIT, **record, **extra})
        self.emit(
            {
                "event": Event.RESULT,
                "command": out.command,
                "decision": out.decision,
                "degraded": out.degraded,
                "exit_status": out.exit_status,
                "signal": out.signal,
                "stderr_path": out.stderr_path,
            }
        )
        return out


def _write_atomic(path: Path, data: bytes) -> str:
    """Write a 0600 file by temp file and rename, so parallel tasks never read a partial copy.

    A copy that already holds these bytes is left alone: a rename over a file another task is opening reads as
    "not found" on a docker VM file share or NFS (measured: `rivet plan` refused its config on Airflow 3).
    """
    try:
        if path.read_bytes() == data:
            return str(path)
    except OSError:
        pass
    remove_stale(path.parent, f".{glob.escape(path.name)}.*")
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)
    return str(path)


def _open_private(path: Path) -> Any:
    """Open a file for writing with mode 0600, whatever mode an earlier file of that name had."""
    # The creation mode only closes the window before fchmod, which sets 0600 whatever this one is: no observable mutant.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)  # pragma: no mutate
    os.fchmod(fd, 0o600)
    return os.fdopen(fd, "wb")


def _private_dir(base: Path, *parts: str) -> Path:
    """Create the directories below `base` with mode 0700 and tighten the ones that exist."""
    path = base
    for part in parts:
        path = path / part
        try:
            # The creation mode only closes the window before the chmod below, which sets 0700 whatever this one is.
            os.mkdir(path, 0o700)  # pragma: no mutate
        except FileExistsError:
            pass
        except OSError as exc:
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot create {path}: {type(exc).__name__}") from exc
        try:
            if stat.S_IMODE(os.stat(path).st_mode) != 0o700:
                os.chmod(path, 0o700)
        except OSError as exc:
            raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"cannot make {path} private: {type(exc).__name__}") from exc
    return path


def _temp_base() -> Path:
    """This user's private directory under the temp directory; a fresh random one when that name is not safely ours."""
    path = Path(tempfile.gettempdir()) / f"rivet-airflow-{os.getuid()}"
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        info = os.lstat(path)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            return Path(tempfile.mkdtemp(prefix="rivet-airflow-"))
    return path


def _tighten(path: Path) -> None:
    """Mode 0600 on a file rivet wrote through its umask (D38); a missing file is left to the step that reads it."""
    with contextlib.suppress(FileNotFoundError):
        os.chmod(path, 0o600)


def _prune_stale(work: Path, now: float | None = None) -> None:
    """Remove expired plan artifacts and crashed ledgers untouched for STALE_AFTER, and the run folders left empty (D33).

    A run folder is removed only when it was itself untouched for STALE_AFTER before this pass: a task creates the
    folder of its run and plans into it a moment later (`_apply` touches it on every use), and a sibling's close must
    not take it in between."""
    cutoff = (time.time() if now is None else now) - STALE_AFTER
    for pattern in ("*.summary.json", "*.result.json"):
        remove_stale(work, pattern, now)
    for kind in (PLANS, CRASHED):
        try:
            files = [p for p in (work / kind).rglob("*") if p.is_file() and p.stat().st_mtime < cutoff]
        except OSError:
            continue
        idle = _idle_folders(work / kind, cutoff) if kind == PLANS else []
        for path in files:
            if _unexpired(path) if kind == PLANS else not isinstance(_read_json(path), list):
                continue  # a replayable plan, or a ledger that is not one: left until a person deletes it
            path.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it
        for folder in idle:
            try:
                folder.rmdir()
            except OSError:
                pass


def remove_stale(folder: Path, pattern: str, now: float | None = None) -> None:
    """Remove the files of `folder` matching `pattern` untouched for STALE_AFTER: what a step killed before its cleanup left."""
    cutoff = (time.time() if now is None else now) - STALE_AFTER
    with contextlib.suppress(OSError):
        for path in folder.glob(pattern):
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it


def _idle_folders(base: Path, cutoff: float) -> list[Path]:
    """The folders directly below `base` that nothing has been added to or removed from since `cutoff`."""
    try:
        return [p for p in base.iterdir() if p.is_dir() and p.stat().st_mtime < cutoff]
    except OSError:
        return []


def _prune_logs(folder: Path, keep: int) -> None:
    """Keep the stdout and stderr files of a task's newest `keep` tries; remove the older tries' files."""
    attempts: dict[str, list[Path]] = {}
    try:
        for entry in folder.iterdir():
            match = _LOG_FILE.match(entry.name)
            if match:
                attempts.setdefault(match["attempt"], []).append(entry)
        newest_last = sorted(attempts, key=lambda a: max(f.stat().st_mtime_ns for f in attempts[a]))
        for attempt in newest_last[:-keep]:
            for entry in attempts[attempt]:
                entry.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it
    except OSError:
        return


def copy_name(source: Path) -> str:
    """The name of a config's copy: its own stem plus a hash of its absolute path, so two sources never share one.
    A long stem is cut to keep the name within COPY_NAME_BYTES (the hash still tells two sources apart), and an
    extension of more than 16 bytes reads as `.yaml`: a file system refuses a name of about 255 bytes, and the temp
    file `_write_atomic` makes first adds ten."""
    digest = hashlib.sha256(str(source).encode()).hexdigest()[:8]
    extension = source.suffix if len(source.suffix.encode()) <= 16 else ""
    tail = f".{digest}{extension or '.yaml'}"
    stem = source.stem.encode()[: COPY_NAME_BYTES - len(tail.encode())].decode(errors="ignore")
    return stem + tail


def _query_refs(config: Mapping[str, Any]) -> list[Any]:
    """The `query_file` of every export that has one."""
    return [e["query_file"] for e in config.get("exports") or [] if isinstance(e, dict) and e.get("query_file")]


@contextlib.contextmanager
def _query_files_lock(s: _Session, folder: Path) -> Iterator[None]:
    """Hold the lock of `folder`'s owners record and the query files copied beside it while a task claims and copies them:
    the claim is a read, a check and a write, and a second task between the read and the write passes the same check.
    Waited for like an export lock (`lock_wait`, then `Busy`), released by an explicit unlock before rivet starts."""
    path = _private_dir(folder, WORK, LOCKS, "state") / "query-files.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        _wait_for_lock(s, fd, path, f"the query files of {folder}")
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _copy_query_files(config: Mapping[str, Any], source: Path, given: Path, folder: Path, touched: str | None) -> None:
    """Copy every relative `query_file` to the same relative path beside the config's copy; refuse what rivet would.

    A path is owned by the directory of the config as the DAG gave it (`given`, symlinks kept), so a git-sync checkout
    that moves `repo -> rev-<sha>` stays one owner; a recorded owner is the same one when it is the same directory."""
    owners = _read_json(folder / QUERY_OWNERS)
    owners = owners if isinstance(owners, dict) else {}
    claimed = dict(owners)
    for entry in config.get("exports") or []:
        ref = entry.get("query_file") if isinstance(entry, dict) else None
        if not ref:
            continue
        name, ref, origin = _yaml.text_of(entry.get("name")), str(ref), source.parent / str(ref)

        def refuse(why: str, name: str = name, ref: str = ref) -> None:
            raise PreflightRefusal(Code.QUERY_FILE, f"export `{name}` of {source}: query_file `{ref}` {why}")

        if os.path.isabs(ref) or ".." in Path(ref).parts:
            refuse("must be a relative path with no `..`: rivet reads it only inside the config's directory")
        found = _stat(origin, Code.QUERY_FILE)
        if found is None or not stat.S_ISREG(found.st_mode):
            if touched in (None, name):
                refuse("is not a file beside the config")
            continue
        if source.parent not in origin.resolve().parents:
            refuse("resolves outside the config's directory, which rivet refuses")
        owner = claimed.get(ref)
        if owner is not None and not _same_file(owner, str(source.parent)):
            refuse(
                f"is already used in {folder} by a config of {owner}; two config directories that share a "
                "state directory cannot use one relative path: give them separate state directories. If "
                f"{owner} is this config under an earlier revision, or is gone, delete {folder / QUERY_OWNERS}: "
                "the next task claims the path"
            )
        claimed[ref] = str(given.parent)
        _private_dir(folder, *Path(ref).parts[:-1])
        _write_atomic(folder / ref, origin.read_bytes())
    if claimed != owners:
        _write_atomic(folder / QUERY_OWNERS, json.dumps(claimed, sort_keys=True).encode())


@functools.cache
def _prctl() -> Any:
    """libc's `prctl` on Linux, else `None`."""
    if not sys.platform.startswith("linux"):
        return None
    try:
        return ctypes.CDLL(None, use_errno=True).prctl
    except (OSError, AttributeError):
        return None


def _parent_death_signal() -> Callable[[], None] | None:
    """A `preexec_fn` that has the kernel send rivet SIGTERM when the thread that started it dies (Linux
    `PR_SET_PDEATHSIG`): a task process killed outright (OOM, SIGKILL of the runner alone) no longer leaves an orphaned
    rivet beside its retry. `None` where there is no such call; the export lock still covers that case (G2)."""
    prctl = _prctl()
    if prctl is None:
        return None
    parent = os.getpid()

    def arm() -> None:
        prctl(PR_SET_PDEATHSIG, int(_signal.SIGTERM), 0, 0, 0)
        if os.getppid() != parent:  # the task process died before the call took effect
            # SIGKILL, not SIGTERM: this forked child still runs the task process's SIGTERM handler, and Airflow 3's
            # returns, so the child would go on to exec rivet as the orphan this exists to prevent
            os.kill(os.getpid(), _signal.SIGKILL)

    return arm


def _lock_paths(s: _Session) -> list[tuple[Path, str]]:
    """The locks a command's scope takes, with what each covers, sorted by path; none for `plan` or without a state directory."""
    scope = LOCK_SCOPE[s.req.command]
    if s.pf.state_dir is None or scope is None:
        return []
    locks = _private_dir(s.pf.state_dir, WORK, LOCKS)
    if scope == "load" and s.req.table:
        found = _table_locks(s, locks, s.req.table)
    else:
        found = _export_locks(s, locks, scope)
    return sorted({path: unit for path, unit in found}.items(), key=lambda entry: str(entry[0]))


def _table_locks(s: _Session, locks: Path, table: str) -> list[tuple[Path, str]]:
    """The lock of one table: of the asked export, or of every export whose tables fold to it, so the whole config and an
    export (which lock each of their tables) exclude a table load that names no export; `` for a table no export holds."""
    held = (
        [s.req.export]
        if s.req.export
        else [name for name, tables in named_exports(s.pf.config) if table in map(warehouse_table, tables)] or [""]
    )
    return [
        (
            _private_dir(locks, "table") / f"{hashed_name(name, table)}.lock",
            f"table `{table}` of `{name}`" if name else f"table `{table}`",
        )
        for name in held
    ]


def _export_locks(s: _Session, locks: Path, scope: str) -> list[tuple[Path, str]]:
    """The export locks of a command without a table, each with the table locks inside it; the whole config takes all."""
    export = s.req.export
    exports = named_exports(s.pf.config)
    if export:
        exports = [(export, next((tables for name, tables in exports if name == export), []))]
    if not exports:
        whole = hashed_name("config", os.path.abspath(s.req.config))
        return [((_private_dir(locks, "run") if scope == "run" else locks) / f"{whole}.lock", "the config")]
    source = source_identity(s.pf.config.get("source"), s.req.env)
    found: list[tuple[Path, str]] = []
    for name, tables in exports:
        unit = f"export `{name}`" if export else f"export `{name}` of the config"
        if scope == "run":
            found.append((_private_dir(locks, "run") / f"{keyed_name(name, source)}.lock", unit))
            continue
        found.append((locks / f"{path_name(name)}.lock", unit))
        found += [
            (
                _private_dir(locks, "table") / f"{hashed_name(name, warehouse_table(t))}.lock",
                f"table `{warehouse_table(t)}` of `{name}`",
            )
            for t in tables
        ]
    return found


@contextlib.contextmanager
def _export_lock(s: _Session) -> Iterator[None]:
    """Hold this task's exclusive locks while it runs rivet: each waited for up to `lock_wait` seconds, in the order
    `_lock_paths` gives (one order for every task, so two tasks never wait for each other), then `Busy`.

    Every rivet step inherits the descriptors (`step`), so while the task process lives, or if it is killed, a rivet
    keeps the locks and a retry cannot start a second one beside it. A task that ends normally releases them by an
    explicit unlock once the steps have ended, even if a process rivet left behind holds a copy: a copy of a
    descriptor in any other process would keep a lock released by close alone held."""
    with contextlib.ExitStack() as held:
        fds = []
        for path, unit in _lock_paths(s):
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
            held.callback(os.close, fd)
            _wait_for_lock(s, fd, path, unit)
            held.callback(_release_lock, s, fd)
            fds.append(fd)
        s.lock_fds = tuple(fds)
        yield


def _wait_for_lock(s: _Session, fd: int, path: Path, unit: str) -> None:
    """Take the exclusive lock on `fd`, polling every `LOCK_POLL` seconds for up to `lock_wait`; raise `Busy` after
    it and `Stopped` when the task is stopped while waiting. Outside `_export_lock` so mutation testing reaches it."""
    started = time.monotonic()
    deadline = started + max(0, s.req.lock_wait)
    for attempt in itertools.count():
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if attempt:  # the wait is recorded once more, when it ends, with how long it took
                s.emit({"event": Event.LOCK_ACQUIRED, "lock": str(path), "unit": unit, "waited": time.monotonic() - started})
            return
        except BlockingIOError:
            if s.stopped is not None and s.stopped():
                raise Stopped(SUBCOMMAND.get(s.req.command, s.req.command)) from None
            if attempt == 0:  # the wait is recorded once, when it starts
                s.emit({"event": Event.LOCK_WAIT, "lock": str(path), "unit": unit, "lock_wait": s.req.lock_wait})
            if time.monotonic() >= deadline:
                raise Busy(path, unit, s.req.lock_wait) from None
            time.sleep(LOCK_POLL)


def _release_lock(s: _Session, fd: int) -> None:
    """Release by an explicit unlock, never by close alone: a copy of the descriptor elsewhere keeps a closed lock."""
    s.lock_fds = tuple(f for f in s.lock_fds if f != fd)
    fcntl.flock(fd, fcntl.LOCK_UN)


def spawn(
    argv: list[str], out: Any, err: Any, env: Mapping[str, str], cwd: str, on_process: Callable | None, pass_fds: tuple = ()
) -> int:
    """Run one process to its end and return its exit code (negative: the signal). `on_process` gets it as `Running`, so
    a stop can reach it; an exception while waiting stops and reaps it first. stdin is /dev/null, and on Linux the
    process gets SIGTERM when the task process dies (G2)."""
    proc = subprocess.Popen(
        argv,
        stdout=out,
        stderr=err,
        stdin=subprocess.DEVNULL,
        env=dict(env),
        cwd=cwd,
        pass_fds=pass_fds,
        preexec_fn=_parent_death_signal(),
    )
    running = Running(proc)
    if on_process:
        on_process(running)
    try:
        return running.wait()
    except BaseException:
        running.request_stop()
        running.wait()
        raise


class Running:
    """A started rivet process: the step reaps it, `on_kill` may ask it to stop.

    `request_stop` runs inside Airflow's SIGTERM handler, on the thread that is inside `wait`, holding
    `Popen._waitpid_lock`; so it only sends a signal and never waits or polls (D02). The reaping, and the SIGKILL
    after STOP_GRACE seconds, happen in `wait` on the step's own loop.
    """

    def __init__(self, proc: subprocess.Popen) -> None:
        self.proc = proc
        self.stop_at: float | None = None

    def request_stop(self) -> None:
        """Send SIGTERM once and note when; nothing that takes the process's wait lock."""
        if self.stop_at is not None or self.proc.returncode is not None:
            return
        self.stop_at = time.monotonic()
        try:
            os.kill(self.proc.pid, _signal.SIGTERM)
        except ProcessLookupError:
            pass

    def wait(self) -> int:
        """Reap the process; once a stop was requested, kill it when it outlives the grace."""
        while True:
            try:
                return self.proc.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                if self.stop_at is not None and time.monotonic() - self.stop_at >= STOP_GRACE:
                    self.proc.kill()


def _error_line(stderr: str | list[str]) -> dict[str, Any] | None:
    """The last stderr line that is a JSON object with `exit_class` or the contract's `class` / `retryable`."""
    for raw in reversed(lines_of(stderr) if isinstance(stderr, str) else stderr):
        raw = raw.strip()
        if not raw.startswith("{"):
            continue
        obj = _json_of(raw)
        if isinstance(obj, dict) and ("exit_class" in obj or "class" in obj or "retryable" in obj):
            return obj
    return None


def _has_broken_object(lines: list[str]) -> bool:
    """True when a stderr line starts like a JSON object and does not parse: a cut or garbled error line (D01)."""
    for raw in lines:
        raw = raw.strip()
        if raw.startswith("{") and _json_of(raw) is None:
            return True
    return False


def _read_json(path: Path) -> Any:
    """Parse a JSON file rivet wrote, `None` when it is absent or not JSON."""
    try:
        raw = path.read_bytes()
    except OSError:
        return None
    return _json_of(raw)


def _unexpired(artifact: Path) -> bool:
    """True when a sealed plan artifact exists and its `expires_at` is still ahead."""
    doc = _read_json(artifact)
    try:
        expires = datetime.fromisoformat(str(doc["expires_at"]))
    except (TypeError, KeyError, ValueError):
        return False
    if expires.tzinfo is None:
        expires = expires.replace(tzinfo=UTC)
    return expires > datetime.now(UTC)


def _plan_inputs(s: _Session, export: str) -> str:
    """16 hex digits over what a plan of this export is made from: the config's path, its bytes, the export's query file."""
    source = Path(s.req.config).resolve()
    parts = [str(source).encode(), source.read_bytes()]
    for entry in s.pf.config.get("exports") or []:
        if isinstance(entry, dict) and _yaml.text_of(entry.get("name")) == export and entry.get("query_file"):
            try:
                parts.append((source.parent / str(entry["query_file"])).read_bytes())
            except OSError:
                parts.append(b"")
    digest = hashlib.sha256()
    for part in parts:
        digest.update(len(part).to_bytes(8) + part)  # big-endian, the default
    return digest.hexdigest()[:16]


def _same_file(recorded: str, given: str) -> bool:
    """True when two spellings name one existing file, whatever their case, Unicode form or symlinks; False when either is gone."""
    try:
        return os.path.samefile(recorded, given)
    except (OSError, ValueError):
        return False


def _refuse_foreign_artifact(artifact: Path, export: str, config: str) -> None:
    """Refuse a plan object that does not record this task's export and config, expired or not; the file is left alone."""
    doc = _read_json(artifact)
    if not isinstance(doc, dict):
        return
    named, planned = doc.get("export_name"), doc.get("config_path")
    same_config = isinstance(planned, str) and _same_file(planned, config)  # "" names no file: not the same
    if named != export or not same_config:
        raise PreflightRefusal(
            Code.PLAN_ARTIFACT_FOREIGN,
            f"the sealed plan artifact {artifact} records export `{named}` of config `{planned}`, and this task "
            f"applies export `{export}` of config `{config}`: applying it would extract something else under this "
            "task's name. It is neither applied nor replaced; delete the file once you know what wrote it",
        )


def _run(s: _Session) -> Outcome:
    """`rivet run`, for one export or the whole config."""
    cfg = s.config_for()
    summary = s.work / f"{s.name}.summary.json"
    argv = [s.pf.binary, "run", "--config", cfg]
    if s.req.export:
        argv += ["--export", s.req.export]
    argv += ["--summary-output", str(summary), *s.req.extra_args, *s.globals_for()]
    step, error, doc = s.step_with_result("run", argv, summary)
    return s.outcome(step, s.read.run_units(step, doc, error, s.req.export), error)


def _apply(s: _Session) -> Outcome:
    """`rivet plan -e X -o artifact` when no unexpired artifact exists, then `rivet apply artifact`."""
    export = s.req.export or ""
    cfg = s.config_for()
    # One sealed plan per try series (Airflow's `max_tries`, which a clear moves): a retry replays it, a clear after a
    # success plans again instead of replaying a snapshot the successful apply already moved the cursor past (D04).
    series = () if s.req.series is None else (f"s{int(s.req.series)}",)
    name = path_name(export, s.req.label[2], *series, _plan_inputs(s, export))
    folder = _private_dir(s.work, PLANS, s.run)
    os.utime(folder)  # in use: `_prune_stale` leaves a folder touched within STALE_AFTER, empty or not
    artifact = folder / f"{name}.json"
    _refuse_foreign_artifact(artifact, export, cfg)
    if not _unexpired(artifact):
        plan_argv = [s.pf.binary, "plan", "--config", cfg, "--export", export, "--format", "json"]
        plan_argv += ["--output", str(artifact), "--json-errors"]
        planned = s.step("plan", plan_argv)
        error = s.read.classify(planned)
        if error is not None:
            return s.outcome(planned, [UnitResult(export, status="failed", error=error)], error)
        _refuse_foreign_artifact(artifact, export, cfg)
        _tighten(artifact)
        sealed = _read_json(artifact)
        s.emit(
            {
                "event": Event.PLAN_SEALED,
                "export": export,
                "strategy": sealed.get("strategy") if isinstance(sealed, dict) else None,
            }
        )
    summary = s.work / f"{s.name}.summary.json"
    argv = [s.pf.binary, "apply", str(artifact), "--summary-output", str(summary), *s.req.extra_args]
    step, error, doc = s.step_with_result("apply", [*argv, *s.globals_for()], summary)
    units = s.read.run_units(step, doc, error, s.req.export)
    for unit in units:
        # rivet >= 0.32 answers a replay of a plan it already applied with the run that applied it (an earlier try's
        # result lost to a dead task process); an incremental plan replays as an empty run of its moved cursor
        if unit.status == "already_applied":
            _emit_already_applied(s, export, unit, artifact)
    return s.outcome(step, units, error)


def _emit_already_applied(s: _Session, export: str, unit: UnitResult, artifact: Path) -> None:
    """The record that an earlier try applied the sealed plan, as rivet answered the replay."""
    s.emit({"event": Event.APPLY_ALREADY_APPLIED, "export": export, "run_id": unit.run_id, "artifact": str(artifact)})


def _plan(s: _Session) -> Outcome:
    """`rivet plan --format json` for the whole config, swapped into `plan_file` only when a builder can read it."""
    target = Path(str(s.req.plan_file))
    remove_stale(target.parent, f"{glob.escape(target.name)}.*.tmp")
    scratch = s.own(target.with_name(f"{target.name}.{s.global_name}.tmp"))
    try:
        os.close(os.open(scratch, os.O_WRONLY | os.O_CREAT, 0o600))
    except OSError as exc:
        raise PreflightRefusal(
            Code.PLAN_FILE,
            f"cannot write {scratch}: [Errno {exc.errno}] {exc.strerror}; give the worker's user write and search permission "
            f"on {target.parent}, or point `plan_file` at a folder it owns",
        ) from exc
    argv = [s.pf.binary, "plan", "--config", s.config_for(), "--format", "json", *s.req.extra_args, "--json-errors"]
    step = s.step("plan", argv, stdout_to=scratch)
    error = s.read.classify(step)
    if error is None:
        try:
            plan_layout(_read_json(scratch))
            held = _stat(target, Code.PLAN_FILE)
            os.chmod(scratch, stat.S_IMODE(held.st_mode) if held else 0o644)
            os.replace(scratch, target)
        except PLAN_ERRORS:
            error = ErrorObject(None, None, "internal", 6, False, None, "rivet plan printed no plan layout")
    return s.outcome(step, [UnitResult(None, status="failed" if error else "success", error=error)], error)


def _load(s: _Session) -> Outcome:
    """`rivet load` / `rivet compact` for one export and, when asked, one table."""
    cmd, export, table = s.req.command, s.req.export, s.req.table
    argv = [s.pf.binary, cmd, "--config", s.config_for()]
    if export:
        argv += ["--export", export]
    if table:
        argv += ["--table", table]
    result = s.work / f"{s.name}.result.json"
    argv += ["--summary-output", str(result), *s.req.extra_args, *s.globals_for()]
    step, error, doc = s.step_with_result(cmd, argv, result)
    return s.outcome(step, s.read.load_units(step, doc, error, export, table), error)


_DISPATCH = {"run": _run, "cdc_run": _run, "apply": _apply, "plan": _plan, "load": _load, "compact": _load}


def invoke(
    request: Request, emit: Emit, on_process: Callable | None = None, stopped: Callable[[], bool] | None = None
) -> Outcome:
    """Preflight, run and classify one rivet task.

    `stopped` answers whether Airflow asked the task to stop; once it does, no further rivet step starts (D40)."""
    if request.command not in _DISPATCH:
        raise ValueError(f"unknown rivet command {request.command!r}")
    return _invoke(request, emit, on_process, stopped)


#: The commands whose rivet subcommand has `-p` / `--param` (rivet 0.32.2: run, plan and check); load, compact and apply refuse it.
PARAM_COMMANDS = ("run", "cdc_run", "plan")


def refuse_param(command: str, extra_args: Sequence[str]) -> None:
    """Refuse `-p` / `--param` in the extra arguments of a command whose rivet subcommand does not take it."""
    if command in PARAM_COMMANDS:
        return
    for arg in extra_args:
        if arg == "--param" or arg.startswith(("--param=", "-p")):
            raise PreflightRefusal(
                Code.PARAM_NOT_ACCEPTED,
                f"`{arg}` in extra_args: rivet {command} has no -p / --param (`unexpected argument '-p' found`); only rivet run, "
                "plan and check take it, so RivetRunOperator, RivetCdcRunOperator and RivetPlanOperator do. A `${name}` in "
                f"the config of a {command} task is read from the task's environment: set it in env=",
            )


def _invoke(request: Request, emit: Emit, on_process: Callable | None, stopped: Callable[[], bool] | None) -> Outcome:
    """`invoke` with the probe's failure still raw: the binary's `--version` is read by the preflight."""
    refuse_param(request.command, request.extra_args)
    pf = run_preflight(
        rivet_bin=request.rivet_bin,
        config_path=request.config,
        env=request.env,
        state_dir=request.state_dir,
        deployment=request.deployment,
        spreads_hosts=request.spreads_hosts,
        export=request.export,
        cdc=request.command == "cdc_run",
        upstream_markers=tuple(request.upstream_markers),
        extra_args=tuple(request.extra_args),
    )
    for key, text in pf.warnings:
        emit({"event": Event.WARNING, "warning": key, "text": text})
    session = _Session(request, pf, emit, on_process, stopped)
    try:
        with _export_lock(session):
            return _DISPATCH[request.command](session)
    finally:
        session.close()


def crashed_retry_allowed(ledger: Path | None, try_number: int, max_tries: int, budget: int) -> tuple[bool, str | None]:
    """Whether a crash on this try is retried, and what is wrong with the ledger when it grants nothing; never raises."""
    if ledger is None:
        return try_number <= budget, None
    try:
        _private_dir(ledger.parent.parent, ledger.parent.name)
        seen = json.loads(ledger.read_text()) if _exists(ledger) else []
    except (OSError, PreflightRefusal) as exc:
        return False, f"crashed ledger {ledger} cannot be written ({type(exc).__name__}): no crash retry is granted"
    except ValueError:
        seen = None  # pragma: no mutate - "" fails the list check below exactly as None does
    pairs = isinstance(seen, list) and all(isinstance(e, list) and len(e) == 2 and all(type(n) is int for n in e) for e in seen)
    if not pairs:
        return False, f"crashed ledger {ledger} is unreadable: no crash retry is granted until it is deleted"
    earlier = [t for t, series in seen if series == max_tries and t < try_number]
    try:
        _write_atomic(ledger, json.dumps(sorted({*map(tuple, seen), (try_number, max_tries)})).encode())
    except OSError as exc:
        return False, f"crashed ledger {ledger} cannot be written ({type(exc).__name__}): no crash retry is granted"
    return len(earlier) < budget, None
