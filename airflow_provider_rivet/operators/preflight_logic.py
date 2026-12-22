"""The checks of a source's preflight that read values, not the task: no Airflow, no task state."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .. import checks
from .._yaml import text_of
from ..capabilities import MIN_RIVET_VERSION, ProbeFailed, probe
from ..checks import FAIL, PASS, SKIP, WARN, Check
from ..exports import server_id_of, slot_of
from ..preflight import PreflightRefusal, resolve_binary
from ..result import redact
from ..sources import drift, skipped_by_init


def mapping_of(value: Any) -> Mapping[str, Any]:
    """`value` when it is a mapping, else an empty one."""
    return value if isinstance(value, Mapping) else {}


def value_of(args: Sequence[str], flag: str) -> str | None:
    """The value a command line gives `flag` (`--flag value` or `--flag=value`); the last one wins."""
    value = None
    for i, arg in enumerate(args):
        if arg == flag and i + 1 < len(args):
            value = args[i + 1]
        elif arg.startswith(f"{flag}="):
            value = arg.partition("=")[2]
    return value


def drift_check(
    config: str, doc: Mapping[str, Any], mode: str, include: Sequence[str], exclude: Sequence[str], started: bool
) -> Check:
    """Whether the config captures the tables the include and exclude of the sources file name; `rivet init` applies
    them only when it writes the config. A FAIL while a stream has not started (nothing to lose), else a WARN; a batch
    source's progress is in the state database, so its drift is a WARN that never advises moving the config aside as
    the fix (#147)."""
    skipped = skipped_by_init(Path(config).read_text())
    found = drift(doc, mode, include, exclude, skipped)
    if not found:
        return Check("include and exclude", PASS, "the config captures what the sources file names")
    if started:
        return Check("include and exclude", WARN, found.text(Path(config)), "edit the config at the places named")
    if mode != "cdc":
        return Check(
            "include and exclude",
            WARN,
            f"{found.text(Path(config))}; a batch source keeps its progress in the state database, which this "
            "check does not read, so it cannot tell whether the source has loaded",
            f"edit the config at the places named; move {config} aside only if the source never loaded (its "
            "per-table settings go with it, and `init` writes it again)",
        )
    fix = f"move {config} aside: the next run's `init` writes it again with the include and exclude"
    return Check("include and exclude", FAIL, found.text(Path(config)), fix)


def binary_checks(rivet_bin: str, env: Mapping[str, str]) -> tuple[str | None, list[Check]]:
    """The rivet binary the tasks will run, and whether it is new enough for this provider."""
    floor = ".".join(str(n) for n in MIN_RIVET_VERSION)
    fix = f"pip install 'rivet-cli>={floor}' in the image every Airflow service runs"
    try:
        binary = resolve_binary(rivet_bin, env)
    except PreflightRefusal as exc:
        return None, [Check("rivet binary", FAIL, str(exc), fix)]
    try:
        caps = probe(binary)
    except ProbeFailed as exc:
        broken = f"{binary} is installed but does not answer its probes ({exc})"
        return None, [
            Check("rivet binary", FAIL, broken, f"reinstall it ({fix}), or point `rivet_bin` at a binary that runs `--version`")
        ]
    if not caps.new_enough():
        return binary, [
            Check("rivet binary", FAIL, f"rivet {caps.version_text} at {binary}; this provider needs {floor} or later", fix)
        ]
    return binary, [Check("rivet binary", PASS, f"rivet {caps.version_text} at {binary}")]


def folder_checks(config: Path, state_dir: Path) -> list[Check]:
    """The config folder and the state folder."""
    out = [checks.folder("config folder", config.parent)]
    if state_dir.exists():
        out.append(checks.folder("state folder", state_dir))
    else:
        out.append(checks.folder("state folder", state_dir.parent, must_exist=True))
    return out


def source_name(source_env: str | None, doc: Mapping[str, Any]) -> str:
    """The `env_from_connections` name of the source: `source_env`, else the config's `url_env`."""
    return source_env or str(mapping_of(doc.get("source")).get("url_env") or "")


def no_source_entry(name: str) -> list[Check]:
    """The skipped check of a source the task passes no Connection for."""
    return [Check("source", SKIP, f"env_from_connections names no `{name or 'source'}` entry, so the source was not reached")]


def source_checks(conn: Any, conn_id: str, doc: Mapping[str, Any], init_args: Sequence[str]) -> list[Check]:
    """The source's CDC settings, read with the Connection its tasks read it with."""
    kind = str(getattr(conn, "conn_type", "") or "")  # pragma: no mutate - "" and None both read as no type
    if kind == "mysql":
        tls = mapping_of(mapping_of(doc.get("source")).get("tls"))
        mode = str(text_of(tls.get("mode")) or "verify-full") if tls else value_of(init_args, "--tls")
        return checks.mysql_source(conn, server_id_of(doc, checks.RIVET_DEFAULT_SERVER_ID), tls=mode)
    if kind in ("postgres", "postgresql"):
        return checks.postgres_source(conn, slot_of(doc))
    return [Check("source", SKIP, f"Connection `{conn_id}` is of type `{kind}`; only MySQL and PostgreSQL are checked")]


def staging_checks(init_args: Sequence[str], env: Mapping[str, str]) -> list[Check]:
    """Before `init`: write to the bucket and dataset `init_args` name, as the first run will."""
    flags = {"--gcs-bucket": "bucket", "--bigquery-project": "project", "--bigquery-dataset": "dataset"}
    place = {key: value_of(init_args, flag) or "" for flag, key in flags.items()}
    if not place["bucket"]:
        return [Check("bucket", SKIP, "init_args name no GCS bucket")]
    key_file = env.get("GOOGLE_APPLICATION_CREDENTIALS")
    out, location = checks.gcs(place["bucket"], "", key_file=key_file)
    if place["project"] and place["dataset"]:
        out += checks.bigquery(place["project"], place["dataset"], location, key_file=key_file)
    return out


def warehouse_refusal(log: Path) -> str | None:
    """The line of a `rivet check` log that says the warehouse answered 401 or 403 or refused the login: rivet exits 0
    with a warning, and the load would be refused (#169)."""
    try:
        lines = log.read_text(errors="replace").splitlines()
    except OSError:
        return None
    for line in lines:
        low = line.lower()
        if "could not confirm" in low and any(w in low for w in ("403", "401", "authentication failed", "forbidden")):
            return redact(line.strip())[:300]
    return None


def check_verdict(config: str, log: Path) -> Check:
    """The `rivet check` line once rivet exited 0: PASS, or FAIL when its log shows the warehouse refused the login."""
    refused = warehouse_refusal(log)
    if refused:
        return Check(
            "rivet check",
            FAIL,
            f"{config} checks, but the warehouse refused its credentials: {refused}",
            "set `user:` in the config load block to the warehouse login (`rivet init --clickhouse-user`, or "
            "`user: ${RIVET_CLICKHOUSE_USER}` with the ClickHouse Connection), then run again",
        )
    return Check("rivet check", PASS, f"{config} checks clean")
