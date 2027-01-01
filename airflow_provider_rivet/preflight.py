"""The checks every rivet task passes before its subprocess starts (ADR-0039 D5, D9)."""

from __future__ import annotations

import os
import shutil
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import _yaml
from .capabilities import GCP_SECRET_MIN_RIVET_VERSION, MIN_RIVET_VERSION, Capabilities, ProbeFailed, probe
from .codes import Code
from .engine_names import CDC_POSITION_IN_SOURCE, POSTGRES, SQLITE
from .exports import checkpoints, entries_of, mapping_of, may_be_cdc, mode_of, name_of
from .fsutil import path_exists
from .refusal import SETUP_GUIDE, PreflightRefusal

POD_CHECKPOINT_WARNING = (
    "this source keeps its CDC position in a checkpoint file, and on an ephemeral pod the file dies with the pod; "
    "the next run then fails with RIVET_SOURCE_CDC_CHECKPOINT_INVALID (no change is skipped silently) until the file is restored: "
    f"mount a persistent volume at one path in every pod and declare the deployment local and put state_dir on it; see {SETUP_GUIDE}"
)

HOST_CHECKPOINT_WARNING = (
    "a file on one worker's disk, and the replication slot already holds the position; when a run moves to another worker the slot "
    "is past that worker's file and the run fails with RIVET_SOURCE_CDC_LOG_GAP (exit 5, no retry; no change is lost). Remove "
    "`checkpoint:` from the one config every worker reads (removing it on some workers only keeps failing there); "
    f"see {SETUP_GUIDE}"
)

MARKER_NAME = ".rivet_airflow_marker"
STATE_DB_NAME = ".rivet_state.db"
STATE_URL_ENV = "RIVET_STATE_URL"
# The `source:` keys that name a Google Secret Manager secret: rivet reads them from GCP_SECRET_MIN_RIVET_VERSION on.
SECRET_SOURCE_KEYS = ("url_secret", "password_secret")
POSTGRES_STATE_SCHEMES = ("postgres://", "postgresql://")
SQLITE_STATE_SCHEME = "sqlite:"


class ConfigRefusal(PreflightRefusal, ValueError):
    """A refusal of the config a DAG builder reads: coded like every refusal, and still the `ValueError` the builders raise."""


@dataclass
class Preflight:
    """What the checks established about the binary, the deployment and the state."""

    binary: str
    caps: Capabilities
    state_kind: str
    state_dir: Path | None
    config: dict[str, Any]
    marker: str | None = None
    warnings: list[tuple[str, str]] = field(default_factory=list)

    def export_modes(self) -> dict[str, str]:
        """Mode by export name, as rivet reads the config (after `${...}`, names as their written text)."""
        return {name_of(e): mode_of(e) for e in entries_of(self.config) if "name" in e}


def secret_sources(config: Mapping[str, Any]) -> list[str]:
    """The `source:` keys of a config document that name a Google Secret Manager secret, in SECRET_SOURCE_KEYS order."""
    source = config.get("source")
    if not isinstance(source, dict):
        return []
    return [key for key in SECRET_SOURCE_KEYS if source.get(key) is not None]


def state_kind(env: Mapping[str, str]) -> str:
    """`postgres` when `RIVET_STATE_URL` has one of the schemes rivet opens as PostgreSQL state, else `sqlite`."""
    url = env.get(STATE_URL_ENV, "")  # pragma: no mutate - any default without a postgres scheme reads as sqlite alike
    return POSTGRES if url.startswith(POSTGRES_STATE_SCHEMES) else SQLITE


def selects_state(env: Mapping[str, str]) -> bool:
    """Whether `RIVET_STATE_URL` names a state rivet opens: a PostgreSQL URL or a `sqlite:` file (rivet's rule)."""
    return STATE_URL_ENV in env and env[STATE_URL_ENV].startswith((*POSTGRES_STATE_SCHEMES, SQLITE_STATE_SCHEME))


def sqlite_state_file(env: Mapping[str, str], state_dir: Path) -> Path:
    """The SQLite file rivet opens for a config copied into `state_dir`: the `sqlite:` path of `RIVET_STATE_URL` (an
    absolute path as written, a relative one against the config's directory), else `.rivet_state.db` there."""
    if STATE_URL_ENV not in env or not env[STATE_URL_ENV].startswith(SQLITE_STATE_SCHEME):
        return state_dir / STATE_DB_NAME
    path = env[STATE_URL_ENV].removeprefix(SQLITE_STATE_SCHEME).removeprefix("//")
    return state_dir / path


def detect_deployment(env: Mapping[str, str], declared: str) -> str:
    """`pod` for an ephemeral Kubernetes worker, `local` for a host that keeps its disk."""
    if declared in ("local", "pod"):
        return declared
    return "pod" if env.get("KUBERNETES_SERVICE_HOST") else "local"


def _packaged_rivet() -> str | None:
    """The binary the `rivet-cli` dependency installed into this interpreter's environment, which a worker started
    without activating it does not have on PATH; None when that package or its binary is absent."""
    try:
        import rivet_cli

        return rivet_cli.path()
    except (ImportError, FileNotFoundError):
        return None


def resolve_binary(rivet_bin: str, env: Mapping[str, str]) -> str:
    """The absolute path of the rivet binary, or a refusal naming where it was looked for."""
    found = shutil.which(rivet_bin, path=env.get("PATH"))
    if not found and rivet_bin == "rivet":
        found = _packaged_rivet()
    if not found:
        where = " nor installed by the rivet-cli package" if rivet_bin == "rivet" else ""
        raise PreflightRefusal(Code.BINARY_MISSING, f"no rivet binary `{rivet_bin}` on the worker's PATH{where}")
    return found


def _where(exc: Exception) -> str:
    """Where a YAML error is, in the text rivet and the operator both read: `" at line 3, column 7: <what is wrong>"`; the
    library's own words for the problem, never the text of the config."""
    if not isinstance(exc, _yaml.yaml.MarkedYAMLError) or exc.problem_mark is None:
        return ""
    return f" at line {exc.problem_mark.line + 1}, column {exc.problem_mark.column + 1}: {exc.problem or 'invalid YAML'}"


def read_config_source(
    config_path: str, env: Mapping[str, str] | None = None, params: Mapping[str, str] | None = None
) -> tuple[dict[str, Any], str, Callable[[str], str | None]]:
    """The one reader of the config: the document as rivet builds it (D06: `${name}` from `-p` params, then `env`,
    spliced into the text first; D07: serde_yaml_ng's scalars), the raw text and the resolver.

    A refusal like a missing file for text that is not UTF-8, nesting past Python's recursion limit, a scalar Python
    cannot convert, or a wrong shape: `exports` must be a list of mappings whose `name` is a scalar (read as its text,
    D07: `name: 2024` is the export `2024`, as rivet reads a plain scalar into its string field).
    """
    value_of = _yaml.resolver(env or {}, params or {})
    try:
        text = Path(config_path).read_bytes().decode("utf-8")  # pragma: no mutate - codec names are case-insensitive
        doc, _ = _yaml.resolve_and_load(text, value_of)
    except (OSError, ValueError, RecursionError, _yaml.yaml.YAMLError) as exc:
        raise PreflightRefusal(
            Code.CONFIG_UNREADABLE, f"cannot read config {config_path}: {type(exc).__name__}{_where(exc)}"
        ) from exc
    if not isinstance(doc, dict):
        raise PreflightRefusal(Code.CONFIG_UNREADABLE, f"config {config_path} is not a YAML mapping")
    exports = doc.get("exports")
    if exports is not None and not isinstance(exports, list):
        raise PreflightRefusal(Code.CONFIG_UNREADABLE, f"config {config_path}: `exports` is not a list")
    for i, entry in enumerate(exports or []):
        if not isinstance(entry, dict):
            raise PreflightRefusal(Code.CONFIG_UNREADABLE, f"config {config_path}: `exports[{i}]` is not a mapping")
        if "name" in entry and (entry["name"] is None or isinstance(entry["name"], list | dict)):
            raise PreflightRefusal(Code.CONFIG_UNREADABLE, f"config {config_path}: `exports[{i}].name` is not a scalar")
    return doc, text, value_of


def read_config(
    config_path: str, env: Mapping[str, str] | None = None, params: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """The config document as rivet builds it (`read_config_source`)."""
    return read_config_source(config_path, env, params)[0]


def refuse_unresolved(config_path: str, what: str, value: str) -> None:
    """D06: a placeholder neither `-p` nor the task env resolves; rivet refuses the config, and a guard cannot read it."""
    raise PreflightRefusal(
        Code.CONFIG_UNRESOLVED,
        f"{what} `{value}` of config {config_path} holds a `${{...}}` that neither a `-p` param nor the task's env "
        f"sets; rivet refuses an unresolved placeholder: pass the variable through `env`, `env_passthrough` or `-p`",
    )


def ensure_marker(state_dir: Path) -> str:
    """Read the directory's marker, creating it on the first task that sees the directory."""
    marker = state_dir / MARKER_NAME
    value = uuid.uuid4().hex
    staged = state_dir / f".{MARKER_NAME}.{value}"
    fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        with os.fdopen(fd, "w") as handle:
            handle.write(value)
        try:
            os.link(staged, marker)
        except FileExistsError:
            return _read_marker(marker)
    finally:
        staged.unlink()
    return value


def _read_marker(marker: Path) -> str:
    """The id a task wrote into the marker; an empty marker is refused, as it names no directory."""
    value = marker.read_text().strip()
    if not value:
        raise PreflightRefusal(
            Code.STATE_DIR_MARKER_EMPTY,
            f"state directory marker {marker} is empty; no run may use this directory until a person deletes it; "
            f"see {SETUP_GUIDE}",
        )
    return value


def check_state_dir(state_dir: str | None) -> Path:
    """The declared directory must be absolute, exist and be writable; it is never created here."""
    if not state_dir:
        raise PreflightRefusal(
            Code.STATE_DIR_REQUIRED,
            f"this task keeps state or a CDC checkpoint on the worker and needs `state_dir`; see {SETUP_GUIDE}",
        )
    path = Path(state_dir)
    if not path.is_absolute() or not path.is_dir():
        raise PreflightRefusal(
            Code.STATE_DIR_MISSING,
            f"state directory {state_dir} is not an existing absolute directory on this worker; "
            f"it is never created by a task, because an empty one reads as a first run; see {SETUP_GUIDE}",
        )
    if not os.access(path, os.W_OK | os.X_OK):
        raise PreflightRefusal(Code.STATE_DIR_NOT_WRITABLE, f"state directory {state_dir} is not writable")
    return path


def check_nothing_left_beside_config(
    config_path: str, config: dict[str, Any], state_dir: Path, state_db: Path | None, export: str | None
) -> None:
    """Refuse when state or a CDC checkpoint sits beside the original config and the copy in `state_dir` would not see it."""
    origin = Path(config_path).resolve().parent
    if origin == state_dir.resolve():
        return
    left = origin / STATE_DB_NAME
    if state_db is not None and path_exists(left) and not path_exists(state_db):
        raise PreflightRefusal(
            Code.STATE_BESIDE_CONFIG,
            f"{left} exists and {state_db} does not: rivet would start from an empty state there and "
            f"treat every export as a first run. Stop every run of this config, then move the file (with its -wal and "
            f"-shm files) to {state_db}; or delete it if that state is not this pipeline's; see {SETUP_GUIDE}",
        )
    for entry in config.get("exports") or []:
        cdc = entry.get("cdc")  # every entry is a mapping: `read_config_source` refuses any other
        ref = cdc.get("checkpoint") if isinstance(cdc, dict) else None
        if not ref or export not in (None, _yaml.text_of(entry.get("name"))):
            continue
        if "${" in str(ref):
            refuse_unresolved(config_path, "cdc.checkpoint", str(ref))
        # An absolute checkpoint is one path from both directories, so it never reads as left behind.
        if path_exists(origin / str(ref)) and not path_exists(state_dir / str(ref)):
            raise PreflightRefusal(
                Code.CHECKPOINT_BESIDE_CONFIG,
                f"the checkpoint of `{entry.get('name')}` is at {origin / str(ref)}, and under Airflow the relative "
                f"`cdc.checkpoint` resolves in the state directory: a stream that starts without its checkpoint "
                f"re-anchors and skips the changes in between. Stop the stream, then move the file to "
                f"{state_dir / str(ref)}; see {SETUP_GUIDE}",
            )


def _checked_binary(rivet_bin: str, env: Mapping[str, str]) -> tuple[str, Capabilities]:
    """The rivet binary and what it answers to its probes, or a refusal: not found, broken or older than the floor."""
    binary = resolve_binary(rivet_bin, env)
    try:
        caps = probe(binary)
    except ProbeFailed as exc:
        need = ".".join(str(n) for n in MIN_RIVET_VERSION)
        raise PreflightRefusal(
            Code.BINARY_BROKEN,
            f"the rivet binary {binary} is installed but does not answer its probes ({exc}); reinstall rivet {need} or "
            "newer, or point `rivet_bin` at a binary that runs `--version`",
        ) from exc
    if not caps.new_enough():
        floor = ".".join(str(n) for n in MIN_RIVET_VERSION)
        raise PreflightRefusal(
            Code.BINARY_TOO_OLD,
            f"rivet {caps.version_text} at {binary} is older than {floor}, the minimum this package runs",
        )
    return binary, caps


def _refuse_old_secret_reader(config: Mapping[str, Any], config_path: str, binary: str, caps: Capabilities) -> None:
    """Refuse a config that names a Google Secret Manager secret when the binary is too old to read it."""
    secret = secret_sources(config)
    if secret and not caps.at_least(GCP_SECRET_MIN_RIVET_VERSION):
        need = ".".join(str(n) for n in GCP_SECRET_MIN_RIVET_VERSION)
        raise PreflightRefusal(
            Code.BINARY_TOO_OLD,
            f"config {config_path} names its source by `{secret[0]}`, a Google Secret Manager secret that rivet {need} "
            f"or newer reads; rivet {caps.version_text} at {binary} does not: upgrade rivet to {need} or newer",
        )


def _refuse_unknown_export(config_path: str, modes: Mapping[str, str], export: str | None) -> None:
    """Refuse an `export` the config does not have, or an unresolved `${...}` name that may be it."""
    if export is not None and modes and export not in modes:
        for name in modes:
            if "${" in name:
                refuse_unresolved(config_path, "export name", name)
        raise PreflightRefusal(Code.EXPORT_UNKNOWN, f"config {config_path} has no export `{export}`")


def _warn_host_checkpoint(result: Preflight, export: str | None, spreads_hosts: str | None) -> None:
    """Warn for each PostgreSQL CDC export of the run that names a checkpoint file, which is per worker and then refused on the next."""
    if not spreads_hosts or mapping_of(result.config.get("source")).get("type") not in CDC_POSITION_IN_SOURCE:
        return
    for name in checkpoints(result.config, Path()):
        if export in (None, name) and may_be_cdc(result.export_modes().get(name, "")):
            result.warnings.append(
                (
                    "cdc_checkpoint_per_worker",
                    f"the PostgreSQL CDC export `{name}` names `cdc.checkpoint`, {HOST_CHECKPOINT_WARNING}",
                )
            )


def _check_pod(result: Preflight, kind: str, is_cdc: bool, export: str | None) -> None:
    """Refuse a pod whose state would be lost with it (SQLite state); warn when a CDC position is a file on its disk."""
    if kind != POSTGRES:
        raise PreflightRefusal(
            Code.STATE_SQLITE_ON_POD,
            "this worker is an ephemeral pod and RIVET_STATE_URL is not a postgres URL; SQLite state would be "
            "lost with the pod and every later task would start from an empty state",
        )
    if is_cdc and mapping_of(result.config.get("source")).get("type") not in CDC_POSITION_IN_SOURCE:
        result.warnings.append(("cdc_checkpoint_on_pod", POD_CHECKPOINT_WARNING))
    _warn_host_checkpoint(result, export, "an ephemeral pod")


def _prepare_local_state(  # noqa: PLR0913
    result: Preflight,
    *,
    config_path: str,
    env: Mapping[str, str],
    state_dir: str | None,
    export: str | None,
    upstream_markers: tuple[str, ...],
    spreads_hosts: str | None,
) -> None:
    """Check and mark the state directory of a local worker, refusing what would split or lose the state. Only SQLite
    state is read from the directory by the next task: on PostgreSQL state each host keeps its own directory."""
    kind = result.state_kind
    result.state_dir = check_state_dir(state_dir)
    result.marker = ensure_marker(result.state_dir)
    others = sorted({m for m in upstream_markers if m and m != result.marker}) if kind == SQLITE else []
    if others:
        raise PreflightRefusal(
            Code.STATE_DIR_DIFFERS,
            f"an upstream task of this DAG run used another state directory than {state_dir} on this worker "
            f"(marker {others[0][:8]} against {result.marker[:8]}); every task must see the same path; see {SETUP_GUIDE}",
        )
    state_db = sqlite_state_file(env, result.state_dir) if kind == SQLITE else None
    check_nothing_left_beside_config(config_path, result.config, result.state_dir, state_db, export)
    if kind != SQLITE:
        return _warn_host_checkpoint(result, export, spreads_hosts)
    if spreads_hosts:
        raise PreflightRefusal(
            Code.STATE_SQLITE_MULTI_HOST,
            f"SQLite state in {state_db} lives on this worker's disk, and the {spreads_hosts} may run this DAG's "
            "next task on another worker, whose empty state would re-read every table and write it again; set "
            "RIVET_STATE_URL to a PostgreSQL state, or pass single_host=True when this deployment has one worker; "
            f"see {SETUP_GUIDE}",
        )
    result.warnings.append(("sqlite_single_host", f"SQLite state in {state_db}: this setup is single-host; see {SETUP_GUIDE}"))


def run_preflight(  # noqa: PLR0913
    *,
    rivet_bin: str,
    config_path: str,
    env: Mapping[str, str],
    state_dir: str | None,
    deployment: str,
    export: str | None = None,
    cdc: bool,
    upstream_markers: tuple[str, ...] = (),
    extra_args: Sequence[str] = (),
    spreads_hosts: str | None = None,
) -> Preflight:
    """Run every check; raise `PreflightRefusal` or return what the invocation needs."""
    binary, caps = _checked_binary(rivet_bin, env)
    config = read_config(config_path, env, _yaml.params_of(extra_args))
    _refuse_old_secret_reader(config, config_path, binary, caps)
    where = detect_deployment(env, deployment)
    kind = state_kind(env)
    result = Preflight(binary, caps, kind, None, config)
    modes = result.export_modes()
    _refuse_unknown_export(config_path, modes, export)
    is_cdc = cdc or any(may_be_cdc(mode) for name, mode in modes.items() if export in (None, name))
    if where == "pod":
        _check_pod(result, kind, is_cdc, export)
    elif kind == SQLITE or is_cdc or state_dir:
        _prepare_local_state(
            result,
            config_path=config_path,
            env=env,
            state_dir=state_dir,
            export=export,
            upstream_markers=upstream_markers,
            spreads_hosts=spreads_hosts,
        )
    return result
