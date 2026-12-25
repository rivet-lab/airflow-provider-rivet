"""The operators that run one rivet command through `invocation.invoke`."""

from __future__ import annotations

import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .._compat import (
    AirflowSkipException,
    executor_spreading_hosts,
)
from .._yaml import params_of
from ..codes import Code
from ..connections import (
    connection_url,
    database_ref,
    with_database,
)
from ..engine_names import SQLITE
from ..events import Event
from ..exports import checkpoints
from ..fsutil import stat_of
from ..invocation import (
    Outcome,
    Request,
    crashed_ledger,
    crashed_retry_allowed,
    invoke,
    worker_environment,
)
from ..locks import Busy
from ..preflight import STATE_URL_ENV, read_config
from ..refusal import PreflightRefusal
from ..result import BUSY, error_text, unstarted
from .base import XCOM_KEY, RivetTask


@dataclass(frozen=True)
class RunSettings:
    """The settings of one rivet invocation that are not the task's environment or its config."""

    deployment: str = "auto"
    extra_args: Sequence[str] | None = None
    lock_wait: int = 600
    rivet_notifications: bool = False
    crashed_retries: int = 1
    stderr_dir: str | None = None
    stream_stderr: bool = False
    progress_every: float | None = 60
    log_keep: int | None = 10
    cwd: str | None = None
    single_host: bool = False


class RivetBaseOperator(RivetTask):
    """Runs one rivet command on the worker and turns its ADR-0039 result into an Airflow outcome."""

    command = ""
    needs_export = False
    template_fields: Sequence[str] = (
        "config",
        "export",
        "table",
        "state_dir",
        "plan_file",
        "extra_args",
        "stderr_dir",
        "cwd",
    )

    def __init__(  # noqa: PLR0913
        self,
        *,
        config: str,
        export: str | None = None,
        table: str | None = None,
        state_dir: str | None = None,
        plan_file: str | None = None,
        rivet_bin: str = "rivet",
        env: Mapping[str, str] | None = None,
        env_from_connections: Mapping[str, Any] | None = None,
        env_from_variables: Mapping[str, str] | None = None,
        env_passthrough: Sequence[str] = (),
        cloud_credentials: Sequence[str] = (),
        connections: Sequence[str] = (),
        deployment: str = "auto",
        extra_args: Sequence[str] | None = None,
        lock_wait: int = 600,
        rivet_notifications: bool = False,
        crashed_retries: int = 1,
        stderr_dir: str | None = None,
        stream_stderr: bool = False,
        progress_every: float | None = 60,
        log_keep: int | None = 10,
        cwd: str | None = None,
        single_host: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            config=config,
            state_dir=state_dir,
            rivet_bin=rivet_bin,
            env=env,
            env_from_connections=env_from_connections,
            env_from_variables=env_from_variables,
            env_passthrough=env_passthrough,
            cloud_credentials=cloud_credentials,
            connections=connections,
            **kwargs,
        )
        if self.needs_export and not export:
            raise ValueError(f"{type(self).__name__} needs `export`")
        self.export = export
        self.table = table
        self.plan_file = plan_file
        self._keep_settings(
            RunSettings(
                deployment=deployment,
                extra_args=extra_args,
                lock_wait=lock_wait,
                rivet_notifications=rivet_notifications,
                crashed_retries=crashed_retries,
                stderr_dir=stderr_dir,
                stream_stderr=stream_stderr,
                progress_every=progress_every,
                log_keep=log_keep,
                cwd=cwd,
                single_host=single_host,
            )
        )

    def _keep_settings(self, settings: RunSettings) -> None:
        """Keep the settings of the invocation as the attributes the operator and its templates read."""
        self.deployment = settings.deployment
        self.extra_args = settings.extra_args
        self.lock_wait = settings.lock_wait
        self.rivet_notifications = settings.rivet_notifications
        self.crashed_retries = settings.crashed_retries
        self.stderr_dir = settings.stderr_dir
        self.stream_stderr = settings.stream_stderr
        self.progress_every = settings.progress_every
        self.log_keep = settings.log_keep
        self.cwd = settings.cwd
        self.single_host = settings.single_host

    def _config_doc(self, variables: Mapping[str, str] | None = None) -> dict[str, Any]:
        """The config as rivet builds it, for the names a Connection is filed under; read by the preflight's reader, so a
        config it refuses is refused here too, and a `${...}` in `load.password_env` / `load.connection` resolves from
        `-p` and the task's environment (the worker's allow-listed variables, `env` and `env_from_variables`) as rivet
        resolves it (D06)."""
        env = {**worker_environment(self.env_passthrough, self.cloud_credentials), **(self.env or {}), **(variables or {})}
        return read_config(self.config, {str(k): str(v) for k, v in env.items()}, params_of(self.extra_args or ()))

    def _upstream_markers(self, ti: Any) -> list[str]:
        """State-directory markers the direct upstream rivet tasks of this run reported."""
        upstream = sorted(self.upstream_task_ids)
        if not upstream:
            return []
        pulled = ti.xcom_pull(task_ids=upstream, key=XCOM_KEY)  # pragma: no mutate - XCOM_KEY is Airflow's default key
        values = [] if pulled is None else [pulled] if isinstance(pulled, dict) else list(pulled)
        return [p["state_marker"] for p in values if isinstance(p, dict) and p.get("state_marker")]

    def _run_with_secrets(self, ti: Any, run_id: str, task_part: str, secrets: Path) -> dict[str, Any]:
        """`execute` with a private folder for the key files of this try."""
        self._guarded(ti, self._create_state_database_of_a_new_directory)
        env = self._guarded(ti, lambda: self._environment(secrets))
        request = self._request(ti, run_id, task_part, env)
        outcome = self._guarded(ti, lambda: self._invoke(ti, request))
        return self._settle(ti, run_id, task_part, outcome)

    def _request(self, ti: Any, run_id: str, task_part: str, env: dict[str, str]) -> Request:
        """The invocation request of this try, from the task's fields as Airflow rendered them."""
        return Request(
            command=self.command,
            config=self.config,
            env=env,
            export=self.export,
            table=self.table,
            rivet_bin=self.rivet_bin,
            state_dir=self.state_dir,
            deployment=self.deployment,
            spreads_hosts=None if self.single_host else executor_spreading_hosts(),
            extra_args=list(self.extra_args or ()),
            lock_wait=self.lock_wait,
            rivet_notifications=self.rivet_notifications,
            plan_file=self.plan_file,
            cwd=self.cwd,
            stderr_dir=self.stderr_dir,
            stream_stderr=self.stream_stderr,
            progress_every=self.progress_every,
            log_keep=self.log_keep,
            label=(ti.dag_id, run_id, task_part, ti.try_number),
            series=ti.max_tries,
            upstream_markers=self._upstream_markers(ti),
        )

    def _invoke(self, ti: Any, request: Request) -> Outcome:
        """Run the request; a lock another run holds fails the task for a retry."""
        try:
            return invoke(request, self._emit, self._hold, lambda: self._stop_requested)
        except Busy as busy:
            self._emit({"event": Event.BUSY, "code": busy.code, "text": str(busy)})
            self._fail(ti, unstarted(self.command, BUSY, busy.code), str(busy), retry=True)

    def _crash_ledger(self, ti: Any, run_id: str, task_part: str, outcome: Outcome) -> Path | None:
        """The crash ledger of this task, a file on this worker's disk: it counts every crash only while every try runs
        here, which SQLite state guarantees and PostgreSQL state does not (a retry on another host saw an empty ledger
        and granted the budget again). Elsewhere the budget is the first `crashed_retries` tries, as on a pod."""
        if outcome.marker is not None and self.state_dir and outcome.state_kind == SQLITE:
            return crashed_ledger(self.state_dir, ti.dag_id, run_id, task_part)
        return None

    def _settle(self, ti: Any, run_id: str, task_part: str, outcome: Outcome) -> dict[str, Any]:
        """Map the outcome's decision onto success, skip, retry or fail."""
        payload = outcome.to_xcom()
        decision = outcome.decision
        if decision == "success":
            if self.command == "compact" and outcome.units and all(u.status == "skipped" for u in outcome.units):
                ti.xcom_push(key=XCOM_KEY, value=payload)
                self._finish(ti, payload)
                raise AirflowSkipException(
                    f"compact skipped: {outcome.skip_reason}" if outcome.skip_reason else "compact skipped"
                )
            stops = [u.export for u in outcome.units if u.stop_reason == "max_events"]
            if stops:
                self._emit({"event": Event.CDC_MAX_EVENTS, "exports": stops, "text": "stopped on max_events; backlog remains"})
            self._finish(ti, payload)
            return payload
        assert outcome.error is not None
        failed = [u.export for u in outcome.units if u.status == "failed"]
        text = outcome.error.describe(failed[0] if len(failed) == 1 else self.export)
        self._emit(
            {
                "event": Event.ERROR,
                "text": error_text(outcome.error.message),
                "units": [
                    {"export": u.export, "table": u.table, "text": error_text(u.error.message)}
                    for u in outcome.units
                    if u.error is not None
                ],
            }
        )
        if decision == "retry_crashed":
            ledger = self._crash_ledger(ti, run_id, task_part, outcome)
            allowed, problem = crashed_retry_allowed(ledger, ti.try_number, ti.max_tries, self.crashed_retries)
            allowed = allowed and ti.try_number <= ti.max_tries
            payload["crashed_retry"] = allowed
            if ledger is None or problem:
                payload["degraded"] = sorted({*payload["degraded"], "crashed_ledger"})
            self._emit(
                {
                    "event": Event.CRASHED,
                    "retry": allowed,
                    "budget": self.crashed_retries,
                    "try_number": ti.try_number,
                    "airflow_tries_left": ti.try_number <= ti.max_tries,
                    "ledger_problem": problem,
                }
            )
            self._fail(ti, payload, text, retry=allowed)
        self._fail(ti, payload, text, retry=decision == "retry")
        return payload


class RivetRunOperator(RivetBaseOperator):
    """`rivet run`, for one export or the whole config."""

    command = "run"


class RivetApplyOperator(RivetBaseOperator):
    """`rivet plan -e <export>` into a sealed artifact, then `rivet apply` of it; a retry replays the artifact."""

    command = "apply"
    needs_export = True


class RivetCdcRunOperator(RivetBaseOperator):
    """One bounded CDC drain of a stream; succeeds on `max_events` and reports it."""

    command = "cdc_run"
    needs_export = True
    ui_color = "#e6f4ea"

    def _environment(self, secrets: Path) -> dict[str, str]:
        """The subprocess environment, once the state database the task names is known to be the stream's own."""
        env = super()._environment(secrets)
        self._refuse_empty_state_of_a_started_stream()
        return env

    def _refuse_empty_state_of_a_started_stream(self) -> None:
        """Refuse a state database the task names in place of its Connection's own (`build_source_dags`'s
        `rivet_state_<name>`) when it holds no table while the stream's checkpoint exists: the stream ran on another
        state, most likely the Connection's own database (a DAG moved from `build_cdc_dag`), and rivet would start its
        state over in the empty one. A stream whose config names no checkpoint (a PostgreSQL slot) has started when
        the Connection's own database holds rivet's `export_state`."""
        ref = (self.env_from_connections or {}).get(STATE_URL_ENV)
        ref = database_ref(ref) if ref else {}
        database = ref.get("database")
        if not database or not self.state_dir:
            return
        conn = self._server(ref)
        own = conn.schema
        if not own or own == database:
            return
        checkpoint = checkpoints(self._config_doc(), Path(self.state_dir)).get(str(self.export))
        if checkpoint is None:
            if not self._table_count(conn, "export_state"):
                return
            evidence = f"the Connection's own database `{own}` holds rivet's state (`export_state`)"
        elif (held := stat_of(checkpoint)) is not None and stat.S_ISREG(held.st_mode) and held.st_size:
            evidence = f"the stream's checkpoint {checkpoint} exists"
        else:
            return
        tables = self._table_count(with_database(conn, database))
        if tables is None or tables:
            return
        raise PreflightRefusal(
            Code.STATE_DATABASE_MISMATCH,
            f"the state database `{database}` this task names (on the server of Connection `{ref['conn_id']}`) has no "
            f"table, while {evidence}: the stream ran on another state, and the "
            f"Connection names the database `{own}`. rivet would start the state over in the empty one. If the state "
            f"is in `{own}` (a DAG moved from build_cdc_dag), use it: `state_database: connection` for this source in "
            f"the sources file, or build_source_dags(state_database=None); to keep `{database}`, copy the state into it "
            f"first (pg_dump {own} | psql {database}); see docs/dags-from-file.md",
        )

    def _table_count(self, conn: Any, named: str = "%") -> int | None:
        """The number of tables (named like `named`) of a PostgreSQL database outside the system schemas, or None when
        it cannot be read (no psycopg2, no such database, no access): rivet then meets the database as it is."""
        try:
            import psycopg2
        except ImportError:
            self.log.warning("psycopg2 is not installed: the state database `%s` was not checked for tables", conn.schema)
            return None
        try:
            db = psycopg2.connect(connection_url(conn))
        except psycopg2.Error:
            return None
        try:
            with db.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM information_schema.tables "
                    "WHERE table_schema NOT IN ('pg_catalog', 'information_schema') AND table_name LIKE %s",
                    (named,),
                )
                row = cur.fetchone()
                return int(row[0]) if row else None
        finally:
            db.close()


class RivetLoadOperator(RivetBaseOperator):
    """`rivet load` for one export, and one table when asked."""

    command = "load"
    ui_color = "#fef7e0"


class RivetCompactOperator(RivetBaseOperator):
    """`rivet compact` for one export; a compaction rivet reports as skipped is an Airflow skip."""

    command = "compact"
    ui_color = "#fce8e6"


class RivetPlanOperator(RivetBaseOperator):
    """`rivet plan --format json` for the whole config, written atomically to `plan_file`."""

    command = "plan"

    def __init__(self, *, plan_file: str, **kwargs: Any) -> None:
        super().__init__(plan_file=plan_file, **kwargs)
