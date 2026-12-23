"""Files and folders of configs: presence, shared folders, the places a config writes."""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ..exports import entries_of


def config_present(path: Path) -> bool:
    """Whether the config file is there, by opening it: a stat can answer from a stale cache (Docker Desktop's file
    sharing kept a deleted file `exists()`), and the generator and `init` must agree with the reader that follows."""
    try:
        path.open("rb").close()
    except FileNotFoundError:
        return False
    return True


URL_SCHEMES = {"gcs": "gs"}


def places(doc: Mapping[str, Any]) -> set[str]:
    """Where a config writes: each export's bucket prefix (`s3://b/p/`) and its warehouse dataset or database."""
    out = set()
    for export in entries_of(doc):
        dest = export.get("destination") or {}
        if dest.get("bucket"):
            scheme = URL_SCHEMES.get(str(dest.get("type")), dest.get("type"))
            out.add(f"{scheme}://{dest['bucket']}/{dest.get('prefix') or ''}")
    load = doc.get("load") or {}
    names = [load.get(k) for k in ("project", "dataset", "database", "schema") if load.get(k)]
    if names:
        out.add(f"{load.get('target')} {'.'.join(map(str, names))}")
    return out


def make_shared_folder(folder: Path) -> None:
    """Create `folder` and its missing parents group-writable (g+w, never world-writable); existing ones are untouched."""
    missing = [p for p in (folder, *folder.parents) if not p.exists()]
    for path in reversed(missing):
        path.mkdir(exist_ok=True)
        os.chmod(path, path.stat().st_mode | 0o020)
