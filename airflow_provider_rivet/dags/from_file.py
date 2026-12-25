"""The DAGs of a sources file: one source's settings per DAG, a refused source a DAG of one failing task."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from .._compat import DAG
from ..codes import Code
from ..operators import RivetInitOperator, config_present
from ..preflight import PreflightRefusal
from ..sources import Source, SourcesFile, read_sources_file
from .assets import add_assets
from .common import unit_of
from .refused import refused_dag
from .source_dags import Preflight, build_source_dags


def build_dags_from_file(
    path: str | Path, *, operator_kwargs: Mapping[str, Any] | None = None, **dag_kwargs: Any
) -> dict[str, DAG]:
    """One DAG per source of a sources file (`airflow_provider_rivet.sources`), as `build_source_dags` builds each:
    `rivet_<name>_<mode>`, paused at creation, that writes its config with `rivet init` and then runs it. `path` is
    absolute; put the result in the DAG file's globals:

        globals().update(build_dags_from_file(Path(__file__).with_name("rivet_sources.yaml")))

    Each source gets its own settings: the template's (`template:`) under `defaults` under its own. A file this reader
    refuses is an import error naming each line and column; a source that cannot be built is a DAG of one failing task,
    `config`, naming why (`Code.SOURCES_FILE_REFUSED`), and the other sources are built as they are.
    `operator_kwargs` (callbacks, `rivet_bin`) and `dag_kwargs` (`on_failure_callback`, `default_args`) are given to every
    source and are overridden by what the file says."""
    path = Path(path)
    if not path.is_absolute():
        raise ValueError(f"{path} is relative; name the file from the DAG file: Path(__file__).with_name({path.name!r})")
    spec = read_sources_file(path)
    dags: dict[str, DAG] = {}
    for name, source in spec.sources.items():
        dag_id = f"rivet_{name}_{spec.mode}"
        try:
            dags.update(_source_dag(spec, source, operator_kwargs, dag_kwargs))
        except Exception as exc:
            refusal = PreflightRefusal(Code.SOURCES_FILE_REFUSED, f"source `{name}` of {path}: {type(exc).__name__}: {exc}")
            config = str(spec.config_dir / f"{name}.yaml")  # pragma: no mutate -- a coded refusal never prints the config path
            unit = unit_of(config, None, {}, {"is_paused_upon_creation": True, **dag_kwargs})  # pragma: no mutate -- same
            dags[dag_id] = refused_dag(dag_id, spec.mode, unit, refusal)
    return dags


def _refuse_unbuildable(spec: SourcesFile, source: Source, config: Path) -> None:
    """Raise what makes a source's DAG a refused one: a setting Airflow cannot read, or a config it has no way to write."""
    name, settings = source.name, source.settings
    if source.problem:
        raise ValueError(source.problem)
    if spec.template_missing and name != spec.template and not config_present(config):
        raise ValueError(
            f"{spec.template_missing}: a source with no config yet takes its bucket, project and TLS mode from it; run "
            f"the DAG of `{spec.template}` first, or name them in `defaults`"
        )
    if settings.get("bigquery_project") and not settings.get("bigquery_dataset") and not config_present(config):
        raise ValueError(
            f"source `{name}` sets bigquery_project but not bigquery_dataset, and has no config yet: `rivet init` needs both; "
            "set bigquery_dataset"
        )


def _source_dag(
    spec: SourcesFile,
    source: Source,
    operator_kwargs: Mapping[str, Any] | None,
    dag_kwargs: Mapping[str, Any],
) -> dict[str, DAG]:
    """The DAG of one source of a sources file."""
    name, settings = source.name, source.settings
    config = spec.config_dir / f"{name}.yaml"
    _refuse_unbuildable(spec, source, config)
    task_kwargs = dict(operator_kwargs or {})
    task_kwargs["stream_stderr"] = settings.get("stream_stderr", task_kwargs.get("stream_stderr", True))
    if settings.get("cloud_credentials") is not None:
        task_kwargs["cloud_credentials"] = list(settings["cloud_credentials"])
    dag_settings: dict[str, Any] = dict(dag_kwargs)
    for key in ("schedule", "catchup"):
        if key in settings:
            dag_settings[key] = settings[key]
    if settings.get("start_date"):
        dag_settings["start_date"] = datetime.strptime(settings["start_date"], "%Y-%m-%d")
    if settings.get("tags"):
        dag_settings["tags"] = ["rivet", spec.mode, *settings["tags"]]
    dags = build_source_dags(
        [name],
        mode=spec.mode,
        config_dir=str(spec.config_dir),
        state_root=spec.state_root,
        state_connection=spec.state_connection,
        source_connection=spec.source_connection,
        env_from_variables=settings.get("env_from_variables"),
        init_args=source.init_args(),
        odbc_ini=spec.odbc_ini,
        operator_kwargs=task_kwargs,
        state_database=source.state_database(),
        include=settings.get("include") or (),
        exclude=settings.get("exclude") or (),
        preflight=settings.get("preflight", True) and Preflight(drift=settings.get("drift", "fail")),
        **dag_settings,
    )
    assets = settings.get("assets")
    for dag in dags.values():
        if assets:
            add_assets(dag, prefix=assets if isinstance(assets, str) else None)
        task = dag.get_task("init") if "init" in dag.task_ids else None
        if isinstance(task, RivetInitOperator):
            task.init_origins = dict(source.origins)
    return dags
