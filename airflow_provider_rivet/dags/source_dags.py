"""The DAGs of named sources: `init` while a source has no config, the DAG its config describes after, and `preflight` first."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, cast

from .._compat import DAG
from ..operators import RivetDriftOperator, RivetInitOperator, RivetPreflightOperator, config_present
from ..operators.source import check_mode
from ..preflight import read_config
from ..sources import flag_of
from .common import WATCHER_ID, Unit, make_dag, names_of, refuse_owned_kwargs, unit_of
from .config import dag_of_config
from .refused import built_or_refused

SOURCE_NAME = re.compile(r"[a-z0-9_]+")
SOURCE_ENV = "RIVET_SOURCE_URL"
FILTER_FLAGS = ("--include", "--exclude")
PREFLIGHT_ID = "preflight"
DRIFT_ID = "drift"
STATE_ENV = "RIVET_STATE_URL"


@dataclass(frozen=True)
class Preflight:
    """What the `preflight` of a source's DAG does beyond its checks: `drift` is `fail` (the default) to end the run red,
    after the load, when the config differs from `include` and `exclude`, or `warn` to leave the preflight WARN alone."""

    drift: str = "fail"

    def __post_init__(self) -> None:
        if self.drift not in ("fail", "warn"):
            raise ValueError(f"drift is `fail` or `warn`, not {self.drift!r}")


def preflight_of(value: bool | Preflight) -> Preflight | None:
    """The settings of a `preflight` argument: `True` is the defaults, `False` is no preflight."""
    return Preflight() if value is True else (value or None)


@dataclass(frozen=True)
class _Wiring:
    """How a source's tasks reach it: its Connection, its state Connection, and the globs a preflight compares."""

    source: Mapping[str, Any]
    state: Mapping[str, Any]
    globs: tuple[Sequence[str], Sequence[str]] | None = None
    fail_on_drift: bool = False


@dataclass(frozen=True)
class _Fleet:
    """What the DAGs of one `build_source_dags` call share; `{name}` in a field is replaced per source."""

    mode: str
    config_dir: str
    state_root: str
    state_connection: str
    source_connection: str
    env_from_variables: Mapping[str, str]
    init_args: Sequence[str]
    odbc_ini: str | None
    operator_kwargs: Mapping[str, Any]
    state_database: str | None
    include: Sequence[str]
    exclude: Sequence[str]
    preflight: Preflight | None
    dag_kwargs: Mapping[str, Any]

    def filters(self) -> list[str]:
        """`rivet init`'s table globs as flags."""
        return [
            *(["--include", *self.include] if self.include else []),
            *(["--exclude", *self.exclude] if self.exclude else []),
        ]

    def wiring(self, name: str) -> _Wiring:
        """How the tasks of source `name` reach it and its state; a preflight compares the globs when it is on."""
        source = {
            "conn_id": self.source_connection.replace("{name}", name),
            **({"odbc_ini": self.odbc_ini, "dsn": name} if self.odbc_ini else {}),
        }
        database = {"database": self.state_database.replace("{name}", name)} if self.state_database else {}
        state = {"conn_id": self.state_connection, **database}
        return _Wiring(
            source,
            state,
            (self.include, self.exclude) if self.preflight else None,
            bool(self.preflight and self.preflight.drift == "fail"),
        )

    def unit(self, name: str, wiring: _Wiring) -> Unit:
        """The settings of source `name`'s DAG: its config, state folder, and the Connections and Variables its tasks read."""
        kwargs = {
            **self.operator_kwargs,
            "env_from_connections": {SOURCE_ENV: wiring.source, STATE_ENV: wiring.state},
            "env_from_variables": {env: key.replace("{name}", name) for env, key in self.env_from_variables.items()},
        }
        config, state_dir = str(Path(self.config_dir) / f"{name}.yaml"), str(Path(self.state_root) / name)
        return unit_of(config, state_dir, kwargs, {"is_paused_upon_creation": True, **self.dag_kwargs})

    def dag(self, name: str) -> DAG:
        """The DAG `rivet_<name>_<mode>`: `init` until the config exists, the config's DAG after."""
        dag_id = f"rivet_{name}_{self.mode}"
        wiring = self.wiring(name)
        unit = self.unit(name, wiring)
        if not config_present(Path(unit.config)):
            init_args = [*(a.replace("{name}", name) for a in self.init_args), *self.filters()]
            dag = _init_dag(dag_id, self.mode, init_args, unit)
            if self.preflight:
                _with_preflight(dag, self.mode, unit, init_args=init_args, source_env=SOURCE_ENV)
            return dag
        return built_or_refused(dag_id, self.mode, unit, partial(_config_dag, dag_id, self.mode, unit, wiring))


def _check_sources(
    names: Sequence[str],
    mode: str,
    init_args: Sequence[str],
    filters: Sequence[str],
    operator_kwargs: Mapping[str, Any] | None,
) -> None:
    """Refuse the arguments of `build_source_dags` that no source's DAG could be built from."""
    doubled = sorted({flag_of(a) for a in init_args if flag_of(a) in FILTER_FLAGS})
    if filters and doubled:
        raise ValueError(f"init_args set {doubled} beside `include`/`exclude`: give the globs once")
    bad = [n for n in names if not SOURCE_NAME.fullmatch(n)]
    twice = sorted({n for n in names if names.count(n) > 1})
    if bad or twice:
        raise ValueError(f"source names are distinct and of [a-z0-9_]: {bad or twice}")
    check_mode(mode)
    taken = sorted({"env_from_connections", "env_from_variables", "config", "state_dir"} & set(operator_kwargs or {}))
    if taken:
        raise ValueError(f"operator_kwargs may not set {taken}: each source's DAG sets them")
    refuse_owned_kwargs(operator_kwargs)


def build_source_dags(  # noqa: PLR0913
    sources: Sequence[str],
    *,
    mode: str,
    config_dir: str,
    state_root: str,
    state_connection: str,
    source_connection: str = "{name}",
    env_from_variables: Mapping[str, str] | None = None,
    init_args: Sequence[str] = (),
    odbc_ini: str | None = "/etc/odbc.ini",
    operator_kwargs: Mapping[str, Any] | None = None,
    state_database: str | None = "rivet_state_{name}",
    include: Sequence[str] = (),
    exclude: Sequence[str] = (),
    preflight: bool | Preflight = False,
    **dag_kwargs: Any,
) -> dict[str, DAG]:
    """One DAG `rivet_<name>_<mode>` per named database, created paused; put them in the DAG file's globals.

    A name's source is the Airflow Connection `source_connection` (`{name}` replaced), else (with `odbc_ini`) the data
    source `[name]` of that file. Until
    `<config_dir>/<name>.yaml` exists the DAG has one task, `init`, which writes it with `rivet init` (`init_args` as
    written, `{name}` replaced) and checks it; the next parse builds the DAG from the config: one CDC stream with a load
    and compaction per table, or every batch export with its load. The state of a source is the database
    `rivet_state_<name>` on the PostgreSQL server of `state_connection` (created by `init` if missing) and the folder
    `<state_root>/<name>`. Reads only files at parse time: no database is reached until a task runs.

    `env_from_variables` maps an environment variable to the Airflow Variable that holds its value (`{name}` replaced
    in the key), e.g. `{"RIVET_SOURCE_URL_SECRET": "rivet_{name}_url_secret"}` for a config with
    `url_secret: ${RIVET_SOURCE_URL_SECRET}`. Every task of the source reads its Variables when it runs, never at parse;
    a missing one fails that source's tasks with the variable-missing refusal (`Code.VARIABLE_MISSING`) and no other source.

    `state_database` names each source's state database (`{name}` replaced); None uses the database the state
    Connection names itself, as `build_cdc_dag` did. `include` and `exclude` are `rivet init`'s table globs; once the
    config exists, `preflight` compares the config with them: a FAIL while the stream has not started, a WARN after.

    `preflight=Preflight(drift="warn")` is `preflight=True` with `drift` set: `fail` (the default) or `warn`. With a preflight and
    an `include` or `exclude`, a `drift` task ends the DAG run
    red, after the load, when the config differs from them; `warn` leaves the preflight WARN alone.

    `preflight` puts a `preflight` task (`RivetPreflightOperator`) first in each DAG: before `init`, and before the first
    tasks of a DAG built from the config, the watcher waiting for it.
    """
    names = names_of("sources", sources)
    fleet = _Fleet(
        mode,
        config_dir,
        state_root,
        state_connection,
        source_connection,
        env_from_variables or {},
        init_args,
        odbc_ini,
        operator_kwargs or {},
        state_database,
        names_of("include", include),
        names_of("exclude", exclude),
        preflight_of(preflight),
        dag_kwargs,
    )
    _check_sources(names, mode, init_args, fleet.filters(), operator_kwargs)
    return {f"rivet_{name}_{mode}": fleet.dag(name) for name in names}


def _config_dag(dag_id: str, mode: str, unit: Unit, wiring: _Wiring) -> DAG:
    """The DAG built from a source's config; with `wiring.globs` (include, exclude), `preflight` first, comparing them.

    rivet reads the secret itself: no source Connection is read for a `url_secret`, nor for a `password_secret` whose
    host, user and database are written in the config; a `password_secret` with `url_env` still reads the URL's Connection,
    and a config moved from cron names its own variable.
    """
    kwargs = cast(dict[str, Any], unit.operator_kwargs)  # pragma: no mutate -- `cast` returns its value whatever the type
    state, source, globs = wiring.state, wiring.source, wiring.globs
    doc = read_config(unit.config)
    source_block = doc.get("source") or {}
    url_env = source_block.get("url_env")
    if source_block.get("url_secret") is not None or (source_block.get("password_secret") is not None and not url_env):
        kwargs["env_from_connections"] = {STATE_ENV: state}
    elif url_env and url_env != SOURCE_ENV:
        kwargs["env_from_connections"] = {url_env: source, STATE_ENV: state}
    dag = dag_of_config(dag_id, mode == "cdc", doc, unit)
    if globs is not None:
        _with_preflight(dag, mode, unit, globs=globs)
        if wiring.fail_on_drift and (globs[0] or globs[1]):
            _with_drift_verdict(dag, mode, unit, globs)
    return dag


def _with_preflight(
    dag: DAG,
    mode: str,
    unit: Unit,
    *,
    init_args: list[str] | None = None,
    source_env: str | None = None,
    globs: tuple[Sequence[str], Sequence[str]] = ((), ()),
) -> None:
    """Put `preflight` (`RivetPreflightOperator`) before every task that starts the run; the watcher waits for it too."""
    roots = [t for t in dag.tasks if not t.upstream_task_ids]
    task_kwargs = unit.init_kwargs()
    with dag:
        check = RivetPreflightOperator(
            task_id=PREFLIGHT_ID,
            mode=mode,
            source_env=source_env,
            init_args=init_args or [],
            include=globs[0],
            exclude=globs[1],
            config=unit.config,
            state_dir=unit.state_dir,
            **{**task_kwargs, "retries": 0},
        )
        check.set_downstream(roots)
    if WATCHER_ID in dag.task_ids:
        dag.get_task(WATCHER_ID).set_upstream(check)


def _with_drift_verdict(dag: DAG, mode: str, unit: Unit, globs: tuple[Sequence[str], Sequence[str]]) -> None:
    """Put `drift` after every task of the run but the watcher: it runs when they all succeeded, so a run that failed
    elsewhere is red for that reason alone."""
    leaves = [t for t in dag.tasks if t.task_id != WATCHER_ID and not t.downstream_task_ids - {WATCHER_ID}]
    with dag:
        verdict = RivetDriftOperator(
            task_id=DRIFT_ID, mode=mode, config=unit.config, include=globs[0], exclude=globs[1], trigger_rule="none_failed"
        )
        verdict.set_upstream(leaves)


def _init_dag(dag_id: str, mode: str, init_args: list[str], unit: Unit) -> DAG:
    """The DAG of a source with no config yet: its one task writes the config."""
    task_kwargs = unit.init_kwargs()
    with make_dag(dag_id, ("rivet", mode, "init"), unit.dag_kwargs) as dag:
        RivetInitOperator(
            task_id="init",
            mode=mode,
            source_env=SOURCE_ENV,
            init_args=init_args,
            config=unit.config,
            state_dir=unit.state_dir,
            **{**task_kwargs, "retries": 0},
        )
    return dag
