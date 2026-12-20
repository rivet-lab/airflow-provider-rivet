"""The task every rivet operator is: environment, task log, refusal and stop reporting, `on_kill`."""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, NoReturn, TypeVar

from .._compat import (
    AirflowException,
    AirflowFailException,
    AirflowNotFoundException,
    BaseHook,
    BaseOperator,
    Variable,
    mask_secret,
)
from ..connections import (
    EnvSpec,
    build_environment,
    database_ref,
    missing_variable,
    resolve_database,
    with_database,
)
from ..events import Event
from ..invocation import (
    CLOUD_ENV,
)
from ..locks import Stopped
from ..names import warehouse_table
from ..preflight import STATE_URL_ENV, PreflightRefusal
from ..result import REFUSED, STOPPED, unstarted
from ..tasklog import TaskLog
from .config_files import places

T = TypeVar("T")
XCOM_KEY = "return_value"


def airflow_connection(conn_id: str) -> Any:
    """The Airflow Connection of this id, or None when no backend defines it."""
    try:
        return BaseHook.get_connection(conn_id)
    except AirflowNotFoundException:
        return None


def airflow_variable(key: str) -> str | None:
    """The Airflow Variable of this key, or None when no backend defines it (read at task run time only)."""
    return Variable.get(key, None)


def get_connection(conn_id: str) -> Any:
    """The Airflow Connection the task names; a refusal when no backend defines it, since a retry cannot create it."""
    return resolve_database({"conn_id": conn_id}, airflow_connection)[0]


class _RivetTask(BaseOperator):
    """What every rivet task of this package has: the environment rivet runs with (Connections, odbc.ini data sources,
    key files), the task log, and how a task that ends before or between rivet's steps reports it (a refusal, a stop
    Airflow asked for), with `on_kill` reaching the running rivet. `RivetBaseOperator` adds the ADR-0039 invocation,
    `RivetInitOperator` the writing of a config."""

    command = ""
    export: str | None = None
    table: str | None = None
    template_fields: Sequence[str] = ("config", "state_dir")
    ui_color = "#e8f0fe"
    _tasklog: TaskLog  # this try's task log; `execute` starts a new one before anything is recorded

    def __init__(
        self,
        *,
        config: str,
        state_dir: str | None = None,
        rivet_bin: str = "rivet",
        env: Mapping[str, str] | None = None,
        env_from_connections: Mapping[str, Any] | None = None,
        env_from_variables: Mapping[str, str] | None = None,
        env_passthrough: Sequence[str] = (),
        cloud_credentials: Sequence[str] = (),
        connections: Sequence[str] = (),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if set(cloud_credentials) - set(CLOUD_ENV):
            raise ValueError(f"cloud_credentials names {sorted(CLOUD_ENV)}, got {sorted(cloud_credentials)}")
        both = sorted(set(env_from_variables or {}) & set(env or {}))
        if both:
            raise ValueError(f"env and env_from_variables both set {both}: a variable has one value")
        self.config = config
        self.state_dir = state_dir
        self.rivet_bin = rivet_bin
        self.env = env
        self.env_from_connections = env_from_connections
        self.env_from_variables = dict(env_from_variables or {})
        self.env_passthrough = tuple(env_passthrough)
        self.cloud_credentials = tuple(cloud_credentials)
        self.connections = tuple(connections)
        self._proc: Any = None
        self._servers: dict[str, Any] = {}
        self._stop_requested = False  # pragma: no mutate - only ever read as a truth value, so None reads as False

    def _variables(self) -> dict[str, str]:
        """`env_from_variables` read now, at task run time: each variable's value is the Airflow Variable of its key. A
        Variable no backend defines is a refusal, and a value that is empty counts as none."""
        out: dict[str, str] = {}
        for name, key in self.env_from_variables.items():
            value = airflow_variable(key)
            if not value:
                raise missing_variable(key, name)
            out[name] = value
        return out

    def _environment(self, secrets: Path) -> dict[str, str]:
        """The subprocess environment (`connections.build_environment`), with every Connection and Variable looked up
        here; key files go to `secrets`, which the task removes when rivet has exited."""
        refs = {name: database_ref(ref) for name, ref in (self.env_from_connections or {}).items()}
        variables = self._variables()
        doc = self._config_doc(variables) if self.connections else {}
        spec = EnvSpec(
            passthrough=self.env_passthrough,
            clouds=self.cloud_credentials,
            env={**variables, **(self.env or {})},
            urls={name: (self._database(ref), ref.get("scheme")) for name, ref in refs.items()},
            config=doc,
        )
        env = build_environment(os.environ, spec, [get_connection(c) for c in self.connections], secrets)  # pragma: no mutate
        self._say_where(refs, doc or self._written_places_doc(variables))
        return env

    def _database(self, ref: Mapping[str, Any]) -> Any:
        """The database an `env_from_connections` entry names: its Airflow Connection, else (with `odbc_ini`) the data
        source of that name in the file; its `database` instead of the one stored. The server is kept in `_servers`."""
        server, dsn = resolve_database({**ref, "database": None}, airflow_connection)
        if dsn is not None:
            if server.password:
                mask_secret(server.password)
            self.log.info("database `%s`: no such Connection, ODBC data source [%s] in %s", ref["conn_id"], dsn, ref["odbc_ini"])
        self._servers[ref["conn_id"]] = server
        return with_database(server, ref.get("database"))

    def _server(self, ref: Mapping[str, Any]) -> Any:
        """The server an `env_from_connections` entry names, as its Connection stores it, looked up once per task."""
        if ref["conn_id"] not in self._servers:
            self._database(ref)
        return self._servers[ref["conn_id"]]

    def _written_places_doc(self, variables: Mapping[str, str]) -> Mapping[str, Any]:
        """The config for the places it writes, or none when it cannot be read yet."""
        try:
            return self._config_doc(variables)
        except PreflightRefusal:
            return {}

    def _say_where(self, refs: Mapping[str, Mapping[str, Any]], doc: Mapping[str, Any]) -> None:
        """Log the state database (name, server, Connection) and each place the config writes."""
        state = refs.get(STATE_URL_ENV)
        if state is not None:
            database = state.get("database") or self._server(state).schema
            self.log.info("state    database `%s` on %s (Connection `%s`)", database, self._host_of(state), state["conn_id"])
        written = sorted(places(doc))
        if written:
            self.log.info("writes   %s", ", ".join(written))

    def _host_of(self, ref: Mapping[str, Any]) -> str:
        """`host:port` of the server an entry names; 5432 when the Connection stores no port."""
        server = self._server(ref)
        return f"{server.host}:{server.port or 5432}"

    def _config_doc(self, variables: Mapping[str, str]) -> dict[str, Any]:
        """The config, for the names a storage or warehouse Connection is filed under; a task with no config to read
        (`init`, before it wrote one) files each under its own name."""
        return {}

    def _emit(self, record: dict[str, Any]) -> None:
        """Keep one structured record: written as JSON at DEBUG, read into the task's readable lines (`tasklog`)."""
        self._tasklog.record(record)

    def _write(self, level: int, text: str) -> None:
        """One line of the task log at a `logging` level."""
        method = {logging.DEBUG: "debug", logging.INFO: "info", logging.WARNING: "warning"}.get(level, "error")
        getattr(self.log, method)("%s", text)  # pragma: no mutate - a logger formats no message given no args

    def _finish(self, ti: Any, payload: dict[str, Any]) -> None:
        """Write the task's readable block: the outcome's headline, a line per step, the notes."""
        self._tasklog.finish(payload, ti.try_number, ti.max_tries, self._stop_requested)

    def _hold(self, proc: Any) -> None:
        """Remember the running process so `on_kill` can stop it; one started after a stop is stopped at once (D40)."""
        self._proc = proc
        if self._stop_requested:
            proc.request_stop()

    def on_kill(self) -> None:
        """Ask rivet to stop when Airflow kills the task: a signal only, since this runs inside the SIGTERM handler;
        the step that started the process reaps it and kills it after the grace (D02). The stop is recorded first, so a
        stop that meets no running process (between two steps, before the first) still keeps the next one from
        starting: Airflow 3's handler returns instead of raising (D40)."""
        self._stop_requested = True
        if self._proc is not None:
            self._proc.request_stop()

    def _fail(self, ti: Any, payload: dict[str, Any], text: str, retry: bool) -> NoReturn:
        """Publish the payload and write the task's readable block, then raise the exception Airflow retries or the one
        it does not."""
        ti.xcom_push(key=XCOM_KEY, value=payload)
        self._finish(ti, payload)
        raise (AirflowException if retry else AirflowFailException)(text)

    def _refuse(self, ti: Any, refusal: PreflightRefusal) -> NoReturn:
        """Log and publish a refusal made before rivet started, then fail without retry."""
        self._emit({"event": Event.REFUSED, "code": refusal.code, "text": str(refusal)})
        payload = unstarted(self.command, REFUSED, refusal.code)
        self._fail(ti, payload, str(refusal), retry=False)  # pragma: no mutate - `retry` is read as a truth value

    def _stopped(self, ti: Any, stop: Stopped) -> NoReturn:
        """Log and publish a stop Airflow asked for before a rivet step started, then fail for a retry (D40)."""
        self._emit({"event": Event.STOPPED, "step": stop.step, "text": str(stop)})
        self._fail(ti, unstarted(self.command, STOPPED, stop.step), str(stop), retry=True)

    def _guarded(self, ti: Any, work: Callable[[], T]) -> T:
        """Run one stretch of the task's work, reporting a refusal or a stop it raises, with no process held after it."""
        try:
            return work()
        except PreflightRefusal as refusal:
            self._refuse(ti, refusal)
        except Stopped as stop:
            self._stopped(ti, stop)
        finally:
            self._proc = None

    def execute(self, context: Any) -> dict[str, Any]:
        """Run the command; return the XCom payload or raise by the contract's retry table."""
        ti = context["ti"]
        run_id = str(context.get("run_id") or getattr(ti, "run_id", "run"))
        map_index = getattr(ti, "map_index", None)
        task_part = ti.task_id if map_index in (-1, None) else f"{ti.task_id}[{map_index}]"
        self._tasklog = TaskLog(self.command, self.export, self.table and warehouse_table(self.table), self._write)
        secrets = Path(tempfile.mkdtemp(prefix="rivet-airflow-secrets-"))
        try:
            return self._run_with_secrets(ti, run_id, task_part, secrets)
        finally:
            shutil.rmtree(secrets, ignore_errors=True)

    def _run_with_secrets(self, ti: Any, run_id: str, task_part: str, secrets: Path) -> dict[str, Any]:
        """The task's work, with a private folder for the key files of this try."""
        raise NotImplementedError
