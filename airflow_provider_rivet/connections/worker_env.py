"""The variables a rivet process inherits from the worker."""

from __future__ import annotations

import fnmatch
import os
from collections.abc import Mapping, Sequence

from ..preflight import STATE_URL_ENV, selects_state

ENV_ALLOWLIST = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TZ",
    "LANG",
    "LC_*",
    "TMPDIR",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "all_proxy",
    "KUBERNETES_SERVICE_HOST",
    "KUBERNETES_SERVICE_PORT",
)
CLOUD_ENV = {
    "gcp": ("GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT"),
    "aws": ("AWS_*",),
    "azure": ("AZURE_*",),
}


def worker_environment(
    passthrough: Sequence[str] = (), clouds: Sequence[str] = (), environ: Mapping[str, str] | None = None
) -> dict[str, str]:
    """The worker's variables a rivet process may inherit: the allow-list, plus the named extras."""
    patterns = [*ENV_ALLOWLIST, *passthrough, *(name for cloud in clouds for name in CLOUD_ENV[cloud])]
    source = os.environ if environ is None else environ
    return {k: v for k, v in source.items() if any(fnmatch.fnmatchcase(k, pattern) for pattern in patterns)}


def undeclared_state_variables(env: Mapping[str, str], environ: Mapping[str, str] | None = None) -> list[str]:
    """The state variable, when the worker's value names a state rivet opens (PostgreSQL or a `sqlite:` file) and the task's environment has no entry for it."""
    source = os.environ if environ is None else environ
    return [STATE_URL_ENV] if selects_state(source) and STATE_URL_ENV not in env else []
