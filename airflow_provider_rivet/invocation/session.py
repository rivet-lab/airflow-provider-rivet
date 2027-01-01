"""One task's invocation: its preflight result, folders, locks and collected degradations, and the one rivet step it runs."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .. import _yaml
from ..chunks import FILES_SEEN, ChunkWatch
from ..events import Event
from ..fsutil import open_private, write_atomic
from ..locks import Stopped, query_files_lock
from ..names import hashed_name, path_name
from ..preflight import Preflight
from ..reading import Reading, Step
from ..result import ErrorObject, UnitResult, error_text, worst
from ..stderr import Follower, head_lines, tail_lines, warning_texts
from .errorline import has_broken_object, last_error_line
from .lockset import LockSet
from .model import Emit, Outcome, Request
from .process import spawn
from .queryfiles import copy_name, copy_query_files, query_refs
from .workspace import Workspace

WARNINGS_SHOWN = 20


class Session:
    """One task's invocation: its preflight result, working files and collected degradations."""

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
        self.warned: set[str] = set()
        self.config_read: str | None = None
        self.locks = LockSet()
        dag, run = (path_name(part) for part in request.label[:2])
        task = hashed_name(request.label[2])
        attempt = f"try{int(request.label[3])}"
        self.run = run
        self.name = path_name(*request.label[1:3], attempt)
        self.global_name = path_name(*request.label[:3], attempt)
        self.log_name = f"{run}__{attempt}"
        self.workspace = Workspace(pf.state_dir, request.stderr_dir, dag, task)
        if self.workspace.stderr_temp:
            self.degraded.add("stderr_temp")

    @property
    def lock_fds(self) -> tuple[int, ...]:
        """The locks `export_lock` holds; every step passes them to rivet."""
        return self.locks.fds

    @lock_fds.setter
    def lock_fds(self, fds: tuple[int, ...]) -> None:
        self.locks.fds = fds

    @property
    def work(self) -> Path:
        """The task's work folder."""
        return self.workspace.work

    @property
    def logs(self) -> Path:
        """The task's stderr log folder."""
        return self.workspace.logs

    @property
    def tmp(self) -> Path | None:
        """The scratch folder of a diskless worker, else `None`."""
        return self.workspace.tmp

    def own(self, path: Path) -> Path:
        """Register a file this task's step creates, so `close` removes it on every exit."""
        return self.workspace.own(path)

    def close(self) -> None:
        """Remove the files the steps created, the scratch directory of a diskless worker and the log files past the retention."""
        self.workspace.close(self.emit, self.req.log_keep)

    def config_for(self) -> str:
        """The config path rivet reads (`self.config_read` keeps it for the chunk checkpoint reads of a running step)"""
        self.config_read = self._config_for()
        return self.config_read

    def _config_for(self) -> str:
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
        if query_refs(self.pf.config):
            with query_files_lock(self, target_dir):
                copy_query_files(self.pf.config, source, named, target_dir, self.req.export)
        return write_atomic(target_dir / copy_name(named), source.read_bytes())

    def globals_for(self) -> list[str]:
        """The global flags of every rivet step (rivet >= 0.32.2 has all three on every subcommand)."""
        flags = ["--json-errors"]
        if not self.req.rivet_notifications:
            flags.append("--no-notify")
        return [*flags, "--lock-wait", str(self.req.lock_wait)]

    def step(self, name: str, argv: list[str], stdout_to: Path | None = None) -> Step:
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
        with open_private(stdout_path) as out, open_private(stderr_path) as err, self._follow(name, stderr_path):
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
        if not self.req.stream_stderr:
            self._surface_warnings(stderr_path, lines)
        signal = -code if code < 0 else None
        return Step(None if signal else code, signal, last_error_line(lines), truncated or has_broken_object(lines))

    def _surface_warnings(self, stderr_path: Path, tail: list[str]) -> None:
        """Hand the task log what rivet warned about (an ignored setting), each text once per task, the rest counted."""
        fresh = [t for t in warning_texts([*head_lines(stderr_path), *tail]) if t not in self.warned]
        self.warned.update(fresh)
        for text in fresh[:WARNINGS_SHOWN]:
            self.emit({"event": Event.WARNING, "warning": "rivet", "text": f"rivet warned: {error_text(text)}"})
        if len(fresh) > WARNINGS_SHOWN:
            self.emit(
                {
                    "event": Event.WARNING,
                    "warning": "rivet",
                    "text": f"{len(fresh) - WARNINGS_SHOWN} more rivet warnings in {stderr_path}",
                }
            )

    def _follow(self, name: str, stderr_path: Path) -> Follower:
        """The follower of a step's stderr: its lines when the task streams them, and a heartbeat every `progress_every` s."""

        def line(raw: str) -> None:
            self.emit({"event": Event.STDERR, "step": name, "line": raw})

        watch = self._watch(name)

        def beat(elapsed: float, size: int, idle: float) -> None:
            record = {
                "event": Event.PROGRESS,
                "step": name,
                "elapsed": elapsed,
                "stderr_bytes": size,
                "idle": idle,
                "stderr_path": str(stderr_path),
            }
            chunks = watch.beat(elapsed) if watch else None
            if chunks is not None:
                record["chunks"] = chunks
            self.emit(record)

        return Follower(stderr_path, line if self.req.stream_stderr else None, beat, self.req.progress_every)

    def _watch(self, name: str) -> ChunkWatch | None:
        """The reader of the export's chunk checkpoint for a `run` or `apply` step of one export, else `None`."""
        if name not in ("run", "apply") or not self.req.export or self.config_read is None:
            return None
        argv = [self.pf.binary, "state", "chunks", "--config", self.config_read, "--export", self.req.export, "--json"]
        files = [
            self.pf.binary,
            "state",
            "files",
            "--config",
            self.config_read,
            "--export",
            self.req.export,
            "--last",
            str(FILES_SEEN),
            "--json",
        ]
        return ChunkWatch(argv, self.req.env, self.req.cwd or str(Path(self.req.config).resolve().parent), files)

    def step_with_result(self, name: str, argv: list[str], result: Path) -> tuple[Step, ErrorObject | None, Any]:
        """Run a step asked to write `result`, classify its exit and read the file (removed by `close`)."""
        self.own(result)
        step = self.step(name, argv)
        error = self.read.classify(step)
        doc = self.read.result_file(result, step)
        return step, error, doc

    def outcome(self, step: Step, units: list[UnitResult], error: ErrorObject | None) -> Outcome:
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
