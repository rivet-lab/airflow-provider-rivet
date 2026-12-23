"""The commands: which rivet steps each runs, and `invoke`, which preflights, locks and dispatches them."""

from __future__ import annotations

import glob
import os
import stat
from collections.abc import Callable, Sequence
from pathlib import Path

from ..codes import Code
from ..events import Event
from ..fsutil import (
    PLANS,
    private_dir,
    publish,
    remove_stale,
    stat_of,
    tighten,
)
from ..jsonio import read_json
from ..locks import export_lock
from ..names import path_name
from ..preflight import run_preflight
from ..refusal import PreflightRefusal
from ..result import ErrorObject, UnitResult
from .model import Emit, Outcome, Request
from .plans import PLAN_ERRORS, plan_inputs, plan_layout, refuse_foreign_artifact, unexpired
from .session import Session


def _run(s: Session) -> Outcome:
    """`rivet run`, for one export or the whole config."""
    cfg = s.config_for()
    summary = s.work / f"{s.name}.summary.json"
    argv = [s.pf.binary, "run", "--config", cfg]
    if s.req.export:
        argv += ["--export", s.req.export]
    argv += ["--summary-output", str(summary), *s.req.extra_args, *s.globals_for()]
    step, error, doc = s.step_with_result("run", argv, summary)
    return s.outcome(step, s.read.run_units(step, doc, error, s.req.export), error)


def _apply(s: Session) -> Outcome:
    """`rivet plan -e X -o artifact` when no unexpired artifact exists, then `rivet apply artifact`.

    One sealed plan per try series (Airflow's `max_tries`, which a clear moves): a retry replays it, a clear after a
    success plans again instead of replaying a snapshot the successful apply already moved the cursor past (D04). The
    run folder is touched on every use, so `prune_stale` leaves it. rivet >= 0.32 answers a replay of a plan it already
    applied with the run that applied it (an earlier try's result lost to a dead task process); an incremental plan
    replays as an empty run of its moved cursor."""
    export = s.req.export or ""
    cfg = s.config_for()
    series = () if s.req.series is None else (f"s{int(s.req.series)}",)
    name = path_name(export, s.req.label[2], *series, plan_inputs(s.req.config, s.pf.config, export))
    folder = private_dir(s.work, PLANS, s.run)
    os.utime(folder)
    artifact = folder / f"{name}.json"
    refuse_foreign_artifact(artifact, export, cfg)
    if not unexpired(artifact):
        plan_argv = [s.pf.binary, "plan", "--config", cfg, "--export", export, "--format", "json"]
        plan_argv += ["--output", str(artifact), "--json-errors"]
        planned = s.step("plan", plan_argv)
        error = s.read.classify(planned)
        if error is not None:
            return s.outcome(planned, [UnitResult(export, status="failed", error=error)], error)
        refuse_foreign_artifact(artifact, export, cfg)
        tighten(artifact)
        sealed = read_json(artifact)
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
        if unit.status == "already_applied":
            _emit_already_applied(s, export, unit, artifact)
    return s.outcome(step, units, error)


def _emit_already_applied(s: Session, export: str, unit: UnitResult, artifact: Path) -> None:
    """The record that an earlier try applied the sealed plan, as rivet answered the replay."""
    s.emit({"event": Event.APPLY_ALREADY_APPLIED, "export": export, "run_id": unit.run_id, "artifact": str(artifact)})


def _plan(s: Session) -> Outcome:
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
            plan_layout(read_json(scratch))
            held = stat_of(target, Code.PLAN_FILE)
            publish(scratch, target, stat.S_IMODE(held.st_mode) if held else 0o644)
        except PLAN_ERRORS:
            error = ErrorObject(None, None, "internal", 6, False, None, "rivet plan printed no plan layout")
    return s.outcome(step, [UnitResult(None, status="failed" if error else "success", error=error)], error)


def _load(s: Session) -> Outcome:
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


PARAM_COMMANDS = ("run", "cdc_run", "plan")


def refuse_param(command: str, extra_args: Sequence[str]) -> None:
    """Refuse `-p` / `--param` in the extra arguments of a command whose rivet subcommand does not take it.

    PARAM_COMMANDS take it (rivet 0.32.2: run, plan and check); load, compact and apply refuse it."""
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
    session = Session(request, pf, emit, on_process, stopped)
    try:
        with export_lock(session):
            return _DISPATCH[request.command](session)
    finally:
        session.close()
