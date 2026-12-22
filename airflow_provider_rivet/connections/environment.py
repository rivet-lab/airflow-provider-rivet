"""The one place rivet's subprocess environment is assembled from the worker's and the Connections'."""

from __future__ import annotations

import fnmatch
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..codes import Code
from ..invocation import CLOUD_ENV, undeclared_state_variables, worker_environment
from ..preflight import PreflightRefusal
from .cloud import cloud_parts
from .url import connection_url


@dataclass(frozen=True)
class EnvSpec:
    """What a task declares about rivet's environment. `urls` maps a variable to an already looked-up Connection and
    an optional scheme; `config` is the config document, for the names a Connection is filed under."""

    passthrough: Sequence[str] = ()
    clouds: Sequence[str] = ()
    env: Mapping[str, Any] = field(default_factory=dict)
    urls: Mapping[str, tuple[Any, str | None]] = field(default_factory=dict)
    config: Mapping[str, Any] = field(default_factory=dict)


def build_environment(
    worker_env: Mapping[str, str], spec: EnvSpec, resolved_connections: Sequence[Any], secrets_dir: Path
) -> dict[str, str]:
    """rivet's environment, in order: the worker's allow-listed and passed-through variables; the storage and
    warehouse Connections, each REPLACING the worker's variables of its kind when it supplies a credential (a
    Connection's static keys never ride beside the worker's session token); `env`; URLs from Connections. Key
    files go to `secrets_dir`. A worker state (PostgreSQL or `sqlite:`) the task would not pass is refused."""
    env = worker_environment(spec.passthrough, spec.clouds, worker_env)
    if resolved_connections:
        made, replaced = cloud_parts(resolved_connections, secrets_dir, spec.config)
        patterns = [pattern for kind in replaced for pattern in CLOUD_ENV[kind]]
        env = {k: v for k, v in env.items() if not any(fnmatch.fnmatchcase(k, p) for p in patterns)}
        env.update(made)
    env.update({str(k): str(v) for k, v in spec.env.items()})
    for name, (conn, scheme) in spec.urls.items():
        env[name] = connection_url(conn, scheme)
    for name in undeclared_state_variables(env, worker_env):
        raise PreflightRefusal(
            Code.STATE_ENV_NOT_PASSED,
            f"the worker's environment sets {name} to a state rivet would use (a PostgreSQL URL or a `sqlite:` file) and this task "
            f"would not pass it to rivet, which would then run on an empty SQLite state in state_dir and treat every export as a first run. Either inherit the worker's "
            f'value with env_passthrough=["{name}"], or give the task its own with '
            f'env_from_connections={{"{name}": "<conn_id>"}} (or `env`); unset it on the worker if it is not '
            "meant for this pipeline",
        )
    return env
