"""`RivetInitOperator`: writes a source's config with `rivet init`."""

from __future__ import annotations

import glob
import os
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NoReturn

from .._compat import (
    mask_secret,
)
from ..codes import Code
from ..connections import (
    connection_url,
    database_ref,
    with_database,
)
from ..fsutil import remove_stale
from ..preflight import STATE_URL_ENV, PreflightRefusal, read_config, resolve_binary
from ..result import error_text, redact
from .base import get_connection
from .config_files import config_present, make_shared_folder
from .init_logic import clickhouse_login, export_line, exports_written, init_argv, settings_line, shared_places
from .source import InitFailed, SourceTask, check_writable, source_refusal


class RivetInitOperator(SourceTask):
    """Writes a source's config: `rivet init`, `rivet check` of what it wrote, then `config`, never over an existing one."""

    command = "init"
    template_fields: Sequence[str] = ("config", "state_dir", "init_args")
    ui_color = "#f3e8fd"

    def __init__(
        self,
        *,
        mode: str,
        source_env: str,
        init_args: Sequence[str] = (),
        init_origins: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(mode=mode, source_env=source_env, init_args=init_args, **kwargs)
        self.init_source_env = source_env
        self.init_origins = dict(init_origins or {})

    def _run_with_secrets(self, ti: Any, run_id: str, task_part: str, secrets: Path) -> dict[str, Any]:
        """Write the config, or report the one already there; `execute` gives the private folder for key files."""
        target = Path(self.config)
        if config_present(target):
            self.log.info(
                "%s exists: the next DAG parse builds this DAG's rivet tasks from it. If this task keeps running instead, "
                "the scheduler does not see this file: put the config folder where both read it",
                target,
            )
            return {"config": str(target), "written": False}
        self._writable_or_failed(ti, target.parent)
        env, binary = self._guarded(ti, lambda: self._prepared(secrets))
        return self._guarded(ti, lambda: self._written(ti, target, env, binary))

    def _writable_or_failed(self, ti: Any, folder: Path) -> None:
        """Fail without a retry, before the state database or rivet, when this worker cannot write the config's folder."""
        try:
            check_writable(folder)
        except InitFailed as failure:
            self._failed(ti, failure)

    def _prepared(self, secrets: Path) -> tuple[dict[str, str], str]:
        """The environment and the rivet binary `init` runs with, the state database created first."""
        env = self._environment(secrets)
        binary = resolve_binary(self.rivet_bin, env)
        self._create_state_database()
        return env, binary

    def _written(self, ti: Any, target: Path, env: Mapping[str, str], binary: str) -> dict[str, Any]:
        """Write the config; a failure of the init itself fails the task without a retry."""
        try:
            return self._write_config(target, env, binary)
        except InitFailed as failure:
            self._failed(ti, failure)

    def _failed(self, ti: Any, failure: InitFailed) -> NoReturn:
        """Publish and log a failure of the init itself, which Airflow does not retry."""
        payload = {"command": self.command, "decision": "fail", "error": failure.error.to_xcom(), "units": []}
        self._fail(ti, payload, str(failure), retry=False)  # pragma: no mutate - `retry` is read as a truth value

    def _create_state_database(self) -> None:
        """CREATE DATABASE for a RIVET_STATE_URL entry that names a `database`, on the server its Connection points at."""
        ref = (self.env_from_connections or {}).get(STATE_URL_ENV)
        ref = database_ref(ref) if ref else {}
        if not ref.get("database"):
            return
        server = self._server(ref)
        name = ref["database"]
        try:
            import psycopg2
        except ImportError:
            raise PreflightRefusal(
                Code.STATE_DATABASE, f"creating state database `{name}` needs psycopg2 on the worker"
            ) from None
        try:
            self._create_database_on(psycopg2, server, name, ref)
        except Exception as exc:
            if server.password:
                mask_secret(server.password)
            text = error_text(redact(str(exc))) or type(exc).__name__
            raise PreflightRefusal(
                Code.STATE_DATABASE,
                f"creating state database `{name}` on {server.host} failed: {type(exc).__name__}: {text}",
            ) from exc

    def _create_database_on(self, psycopg2: Any, server: Any, name: str, ref: Mapping[str, Any]) -> None:
        """The driver's calls of `_create_state_database`: connect to the server's database, create `name` if missing;
        `ref` is the state Connection's entry the log lines name."""
        conn = psycopg2.connect(connection_url(with_database(server, server.schema or "postgres")))
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
                if cur.fetchone():
                    self.log.info("state database `%s` exists on %s (Connection `%s`)", name, self._host_of(ref), ref["conn_id"])
                    return
                quoted = '"' + name.replace('"', '""') + '"'
                cur.execute(f"CREATE DATABASE {quoted}")
                self.log.info("state database `%s` created on %s (Connection `%s`)", name, self._host_of(ref), ref["conn_id"])
        finally:
            conn.close()

    def _warehouse_login(self) -> list[str]:
        """`--clickhouse-user <login>` of the ClickHouse Connection the task names, when `init_args` leave the user out."""
        args, conn_id = clickhouse_login(self.init_args, self.connections, get_connection)
        if conn_id is not None:
            self.log.info("rivet init --clickhouse-user %s: the login of Connection `%s`", args[1], conn_id)
        return args

    def _refuse_shared_places(self, doc: Mapping[str, Any], target: Path) -> None:
        """Refuse a config that writes where another config of the folder writes."""
        clash = shared_places(doc, target)
        if clash is not None:
            raise InitFailed(clash, source_refusal())

    def _write_config(self, target: Path, env: Mapping[str, str], binary: str) -> dict[str, Any]:
        """`rivet init` into the state folder (where the tasks run the config), `rivet check` there, then `target`."""
        state_dir = Path(self.state_dir or target.parent)
        if not state_dir.parent.is_dir():
            raise InitFailed(f"{state_dir.parent} does not exist on this worker: mount the state folder first", source_refusal())
        make_shared_folder(state_dir)
        work = state_dir / ".init"
        work.mkdir(exist_ok=True)
        remove_stale(work, "*.log")
        remove_stale(work, "*.yaml")
        remove_stale(target.parent, f".{glob.escape(target.name)}.*.tmp")
        draft = work / target.name
        draft.unlink(missing_ok=True)
        try:
            written = self._drafted(draft, target, env, binary)
            for step in ("init", "check"):
                (work / f"{step}.log").unlink(missing_ok=True)
            return written
        finally:
            draft.unlink(missing_ok=True)

    def _drafted(self, draft: Path, target: Path, env: Mapping[str, str], binary: str) -> dict[str, Any]:
        """`rivet init` and `rivet check` into the draft, then the draft's copy at `target` unless one is there already."""
        work = draft.parent
        init_args = [*self.init_args, *self._warehouse_login()]
        if line := settings_line(init_args, self.init_origins):
            self.log.info(
                "%s", line
            )  # pragma: no mutate - info(line) is the same line: a logger formats no message given no args
        self._rivet(binary, init_argv(self.mode, self.init_source_env, draft, init_args), env, work)
        self._rivet(binary, ["check", "--config", str(draft)], env, work)
        doc = read_config(str(draft))
        make_shared_folder(target.parent)
        self._refuse_shared_places(doc, target)
        staged = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        try:
            shutil.copyfile(draft, staged)
            os.chmod(staged, 0o664)
            os.link(staged, target)
        except FileExistsError:
            self.log.info("%s was written meanwhile; it is kept", target)
            return {"config": str(target), "written": False}
        finally:
            staged.unlink(missing_ok=True)
        exports = exports_written(doc)
        for e in exports:
            self.log.info(
                "%s", export_line(e)
            )  # pragma: no mutate - info(line) is the same line: a logger formats no message given no args
        self.log.info("%s written; the next DAG parse replaces this task with the rivet tasks it describes", target)
        return {"config": str(target), "written": True, "exports": exports}
