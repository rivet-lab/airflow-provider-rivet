"""The installed versions of the provider and of rivet-cli, read when a DAG file is parsed, and the warning a DAG file's
parse logs when they do not fit: the preflight refuses each task later, the parse says it first and once."""

from __future__ import annotations

import logging
import re
from importlib import metadata

from . import __version__
from .capabilities import MIN_RIVET_VERSION
from .codes import Code

log = logging.getLogger(__name__)
_LEADING = re.compile(r"(\d+)\.(\d+)\.(\d+)")
_warned: set[str] = set()


def version_tuple(text: str) -> tuple[int, int, int] | None:
    """The leading `major.minor.patch` of a version string (`0.33.0rc1` -> (0, 33, 0)), or None when it has none."""
    found = _LEADING.match(text.strip())
    return (int(found.group(1)), int(found.group(2)), int(found.group(3))) if found else None


def installed(distribution: str) -> str | None:
    """The installed version of a distribution, or None when it is not installed."""
    try:
        return metadata.version(distribution)
    except metadata.PackageNotFoundError:
        return None


def mismatch() -> str | None:
    """Why the installed rivet-cli does not fit this provider, or None when it fits or is not installed as a package (a
    binary from elsewhere is probed by each task's preflight)."""
    rivet = installed("rivet-cli")
    parts = version_tuple(rivet) if rivet else None
    if parts is None or parts >= MIN_RIVET_VERSION:
        return None
    floor = ".".join(str(n) for n in MIN_RIVET_VERSION)
    return (
        f"airflow-provider-rivet {__version__} needs rivet-cli>={floor}, and this Airflow has rivet-cli {rivet}: each "
        f"task is refused before rivet starts ({Code.BINARY_TOO_OLD}) unless its rivet_bin names a newer binary. "
        f"pip install 'airflow-provider-rivet=={__version__}' 'rivet-cli>={floor}' in the image every Airflow service "
        "runs (scheduler, DAG processor, workers)"
    )


def warn_mismatch() -> str | None:
    """Log the mismatch as a warning, once per process and text, and return it."""
    text = mismatch()
    if text is not None and text not in _warned:
        _warned.add(text)
        log.warning("%s", text)  # pragma: no mutate - warning(text) is the same line
    return text
