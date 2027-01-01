"""`RivetPreflightOperator`: the first task of a source's DAG, one line per check."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .. import checks
from ..capabilities import ProbeFailed, probe
from ..checks import FAIL, PASS, SKIP, WARN, Check
from ..connections import (
    database_ref,
)
from ..exports import checkpoints, entries_of, mode_of, name_of, staging_of
from ..fsutil import path_exists
from ..invocation import (
    spawn,
)
from ..jsonio import json_of
from ..locks import Stopped
from ..preflight import MARKER_NAME, STATE_URL_ENV, read_config
from ..refusal import PreflightRefusal
from .config_files import config_present, make_shared_folder
from .preflight_logic import (
    binary_checks,
    check_verdict,
    drift_check,
    folder_checks,
    init_place,
    no_source_entry,
    source_checks,
    source_name,
    staging_checks,
)
from .source import InitFailed, SourceTask, source_refusal

STAGING_CHECKED = ".preflight-staging.json"


class RivetPreflightOperator(SourceTask):
    """Checks, first in a source's DAG, what its tasks will need, one PASS / WARN / FAIL / SKIP line each."""

    command = "preflight"
    template_fields: Sequence[str] = ("config", "state_dir", "init_args", "include", "exclude")
    ui_color = "#e6f4ea"

    def __init__(self, *, include: Sequence[str] = (), exclude: Sequence[str] = (), **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.include = list(include)
        self.exclude = list(exclude)

    def _config_doc(self, variables: Mapping[str, str] | None = None) -> dict[str, Any]:
        """The source's config once `init` wrote it, else none."""
        if not config_present(Path(self.config)):
            return {}
        return read_config(self.config, {**(self.env or {}), **(variables or {})})

    def _run_with_secrets(self, ti: Any, run_id: str, task_part: str, secrets: Path) -> dict[str, Any]:
        """Run every check, log its line, and fail without a retry when one failed."""
        env = self._guarded(ti, lambda: self._environment(secrets))
        found = self._guarded(ti, lambda: self._checks(env))
        levels = {PASS: logging.INFO, SKIP: logging.INFO, WARN: logging.WARNING, FAIL: logging.ERROR}
        for check in found:
            self._write(levels[check.status], check.line())
        counts = checks.summary(found)
        self.log.info("preflight: %s", ", ".join(f"{n} {s}" for s, n in counts.items()))
        bad = checks.failed(found)
        payload = {"command": self.command, "decision": "fail" if bad else "pass", "checks": [c.line() for c in found]}
        if bad:
            text = f"preflight: {len(bad)} check(s) failed: {'; '.join(c.name for c in bad)}; each line above says what to change"
            self._fail(
                ti, {**payload, "error": source_refusal().to_xcom(), "units": []}, text, retry=False
            )  # pragma: no mutate - `retry` is read as a truth value
        return payload

    def _checks(self, env: Mapping[str, str]) -> list[Check]:
        """Every check of the source, in the order its tasks need them."""
        try:
            doc = self._config_doc(env)
        except PreflightRefusal as refusal:
            return [Check("config", FAIL, str(refusal), f"fix {self.config}, or move it aside so `init` writes it again")]
        state_dir = Path(self.state_dir or Path(self.config).parent)
        binary, out = self._binary(env)
        out += folder_checks(Path(self.config), state_dir)
        binary = binary if out[-1].status != FAIL else None
        refs = {name: database_ref(ref) for name, ref in (self.env_from_connections or {}).items()}
        if STATE_URL_ENV in refs:
            state = refs[STATE_URL_ENV]
            out.append(checks.state_tls(self._server(state), state["conn_id"]))
            out += checks.state(
                self._server(state),
                state.get("database"),
                state["conn_id"],
                init_creates=not doc or not (state_dir / MARKER_NAME).exists(),
            )
        if self.mode == "cdc":
            out += self._source(doc, refs, binary)
            if not doc and binary:
                out.append(self._baseline(binary, env, state_dir))
        marks = checkpoints(doc, state_dir)
        unmarked = any(mode_of(e) == "cdc" and name_of(e) not in marks for e in entries_of(doc))
        started = unmarked or any(path_exists(path) for path in marks.values())
        if doc:
            out += self._staging(doc, env, state_dir)
            out.append(self._drift(doc, started))
        else:
            out += staging_checks(init_place(self.init_args), env)
        if doc and binary:
            out.append(self._rivet_check(binary, env, state_dir))
        return out

    def _drift(self, doc: Mapping[str, Any], started: bool) -> Check:
        """The drift check of the sources file's include and exclude against the config."""
        return drift_check(self.config, doc, self.mode, self.include, self.exclude, started)

    def _binary(self, env: Mapping[str, str]) -> tuple[str | None, list[Check]]:
        """The rivet binary the tasks will run, and whether it is new enough for this provider."""
        return binary_checks(self.rivet_bin, env)

    def _source(self, doc: Mapping[str, Any], refs: Mapping[str, Mapping[str, Any]], binary: str | None = None) -> list[Check]:
        """The source's CDC settings, read with the Connection its tasks read it with, for the version of the binary."""
        name = source_name(self.source_env, doc)
        ref = refs.get(name)
        if ref is None:
            return no_source_entry(name)
        return source_checks(self._database(ref), ref["conn_id"], doc, self.init_args, self._version(binary))

    @staticmethod
    def _version(binary: str | None) -> tuple[int, ...] | None:
        """The version of the rivet binary, or None when there is none or it does not answer."""
        try:
            return probe(binary).version if binary else None
        except ProbeFailed:
            return None

    def _staging(self, doc: Mapping[str, Any], env: Mapping[str, str], state_dir: Path) -> list[Check]:
        """The bucket and dataset the existing config names, written to once per place until its stream has a checkpoint."""
        if any(path_exists(path) for path in checkpoints(doc, state_dir).values()):
            return [Check("bucket and dataset", SKIP, "the stream has a checkpoint, so its first run reached them")]
        place = staging_of(doc)
        mark = state_dir / STAGING_CHECKED
        if mark.is_file() and json_of(mark.read_bytes()) == place:
            return [Check("bucket and dataset", SKIP, f"an earlier preflight wrote to this place; {mark} records it")]
        out = staging_checks(place, env)
        if state_dir.is_dir() and all(c.status in (PASS, WARN) for c in out):
            mark.write_text(json.dumps(place))
            os.chmod(mark, 0o664)
        return out

    def _baseline(self, binary: str, env: Mapping[str, str], state_dir: Path) -> Check:
        """Before `init`: how the first run reads each baseline of the tables `rivet init --discover` finds."""
        if not self.source_env:
            return Check("baseline", SKIP, "no `source_env`, so `rivet init --discover` did not run")
        argv = ["init", "--source-env", self.source_env, "--discover", *checks.discovery_args(self.init_args)]
        if self._stop_requested:
            raise Stopped(argv[0])
        work = state_dir / ".init"
        found, err = work / "discover.json", work / "discover.log"
        try:
            make_shared_folder(work)
            with found.open("w") as out, err.open("w") as log:
                code = spawn([binary, *argv], out, log, env, str(work), self._hold)
            doc = json_of(found.read_bytes()) if code == 0 else None
            lines = err.read_text(errors="replace").splitlines()
        except OSError as exc:
            return Check(
                "baseline", SKIP, f"{work} could not be used ({exc.strerror or exc}), so `rivet init --discover` did not run"
            )
        finally:
            found.unlink(missing_ok=True)
            err.unlink(missing_ok=True)
        if not isinstance(doc, Mapping):
            for line in lines[-20:]:
                self.log.info(
                    "%s", line
                )  # pragma: no mutate - info(line) is the same line: a logger formats no message given no args
            return Check(
                "baseline",
                WARN,
                f"`rivet init --discover` exited {code}; its stderr is above",
                f"run by hand: rivet {' '.join(argv)}",
            )
        return checks.baseline(doc, str(self.config))

    def _rivet_check(self, binary: str, env: Mapping[str, str], state_dir: Path) -> Check:
        """`rivet check` of the config, its output in the task log."""
        work = state_dir / ".init"
        try:
            make_shared_folder(work)
            self._rivet(binary, ["check", "--config", str(self.config)], env, work, outcome="")
        except OSError as exc:
            return Check("rivet check", SKIP, f"{work} could not be made ({exc.strerror or exc}), so it did not run")
        except InitFailed as failure:
            return Check("rivet check", FAIL, str(failure), "its output is above")
        return check_verdict(str(self.config), work / "check.log")
