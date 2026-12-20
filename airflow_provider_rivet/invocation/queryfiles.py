"""The copy of a config and its query files in the state directory."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .. import _yaml
from ..codes import Code
from ..fsutil import (
    _private_dir,
    _write_atomic,
)
from ..preflight import PreflightRefusal, _stat
from .plans import _read_json, _same_file

COPY_NAME_BYTES = 200
QUERY_OWNERS = ".rivet_airflow_query_files.json"


def copy_name(source: Path) -> str:
    """The name of a config's copy: its own stem plus a hash of its absolute path, so two sources never share one.
    A long stem is cut to keep the name within COPY_NAME_BYTES (the hash still tells two sources apart), and an
    extension of more than 16 bytes reads as `.yaml`: a file system refuses a name of about 255 bytes, and the temp
    file `_write_atomic` makes first adds ten."""
    digest = hashlib.sha256(str(source).encode()).hexdigest()[:8]
    extension = source.suffix if len(source.suffix.encode()) <= 16 else ""
    tail = f".{digest}{extension or '.yaml'}"
    stem = source.stem.encode()[: COPY_NAME_BYTES - len(tail.encode())].decode(errors="ignore")
    return stem + tail


def _query_refs(config: Mapping[str, Any]) -> list[Any]:
    """The `query_file` of every export that has one."""
    return [e["query_file"] for e in config.get("exports") or [] if isinstance(e, dict) and e.get("query_file")]


def _copy_query_files(config: Mapping[str, Any], source: Path, given: Path, folder: Path, touched: str | None) -> None:
    """Copy every relative `query_file` to the same relative path beside the config's copy; refuse what rivet would.

    A path is owned by the directory of the config as the DAG gave it (`given`, symlinks kept), so a git-sync checkout
    that moves `repo -> rev-<sha>` stays one owner; a recorded owner is the same one when it is the same directory."""
    owners = _read_json(folder / QUERY_OWNERS)
    owners = owners if isinstance(owners, dict) else {}
    claimed = dict(owners)
    for entry in config.get("exports") or []:
        ref = entry.get("query_file") if isinstance(entry, dict) else None
        if not ref:
            continue
        name, ref, origin = _yaml.text_of(entry.get("name")), str(ref), source.parent / str(ref)

        def refuse(why: str, name: str = name, ref: str = ref) -> None:
            raise PreflightRefusal(Code.QUERY_FILE, f"export `{name}` of {source}: query_file `{ref}` {why}")

        if os.path.isabs(ref) or ".." in Path(ref).parts:
            refuse("must be a relative path with no `..`: rivet reads it only inside the config's directory")
        found = _stat(origin, Code.QUERY_FILE)
        if found is None or not stat.S_ISREG(found.st_mode):
            if touched in (None, name):
                refuse("is not a file beside the config")
            continue
        if source.parent not in origin.resolve().parents:
            refuse("resolves outside the config's directory, which rivet refuses")
        owner = claimed.get(ref)
        if owner is not None and not _same_file(owner, str(source.parent)):
            refuse(
                f"is already used in {folder} by a config of {owner}; two config directories that share a "
                "state directory cannot use one relative path: give them separate state directories. If "
                f"{owner} is this config under an earlier revision, or is gone, delete {folder / QUERY_OWNERS}: "
                "the next task claims the path"
            )
        claimed[ref] = str(given.parent)
        _private_dir(folder, *Path(ref).parts[:-1])
        _write_atomic(folder / ref, origin.read_bytes())
    if claimed != owners:
        _write_atomic(folder / QUERY_OWNERS, json.dumps(claimed, sort_keys=True).encode())
