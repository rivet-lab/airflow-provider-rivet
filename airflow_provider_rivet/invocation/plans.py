"""Plan documents, sealed plan artifacts and the stale files a task prunes."""

from __future__ import annotations

import hashlib
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import _yaml
from ..codes import Code
from ..fsutil import (
    CRASHED,
    PLANS,
    STALE_AFTER,
    _idle_folders,
    remove_stale,
)
from ..preflight import PreflightRefusal
from ..reading import _json_of

if TYPE_CHECKING:
    from .session import _Session


PLAN_ERRORS = (ValueError, KeyError, IndexError, TypeError, AttributeError)


def plan_layout(plan: Any) -> list[dict[str, Any]]:
    """Waves of a `rivet plan --format json` document, lowest first; raises one of PLAN_ERRORS when it is not one.

    Several planned exports print as an array whose objects carry the campaign; one planned export prints as its
    bare object with no campaign, and its one wave is its own `export_recommendation` (D10).
    """
    if isinstance(plan, dict):
        rec = plan["prioritization"]["export_recommendation"]
        name = plan["export_name"]
        if not isinstance(name, str) or rec["export_name"] != name:
            raise ValueError("the plan's recommendation names another export")
        campaign = {"waves": [{"wave": int(rec["recommended_wave"]), "exports": [name]}], "ordered_exports": [rec]}
    else:
        campaign = plan[0]["prioritization"]["campaign"]
    cost = {e["export_name"]: e.get("cost_class") for e in campaign.get("ordered_exports", [])}
    waves = sorted(campaign["waves"], key=lambda w: w["wave"])
    layout = [
        {"wave": w["wave"], "exports": list(w["exports"]), "heavy": [n for n in w["exports"] if cost.get(n) != "low"]}
        for w in waves
        if w["exports"]
    ]
    if not layout:
        raise ValueError("the plan has no wave with an export")
    return layout


def _prune_stale(work: Path, now: float | None = None) -> None:
    """Remove expired plan artifacts and crashed ledgers untouched for STALE_AFTER, and the run folders left empty (D33).

    A run folder is removed only when it was itself untouched for STALE_AFTER before this pass: a task creates the
    folder of its run and plans into it a moment later (`_apply` touches it on every use), and a sibling's close must
    not take it in between."""
    cutoff = (time.time() if now is None else now) - STALE_AFTER
    for pattern in ("*.summary.json", "*.result.json"):
        remove_stale(work, pattern, now)
    for kind in (PLANS, CRASHED):
        try:
            files = [p for p in (work / kind).rglob("*") if p.is_file() and p.stat().st_mtime < cutoff]
        except OSError:
            continue
        idle = _idle_folders(work / kind, cutoff) if kind == PLANS else []
        for path in files:
            if _unexpired(path) if kind == PLANS else not isinstance(_read_json(path), list):
                continue
            path.unlink(missing_ok=True)  # pragma: no mutate - just listed; gone only if a parallel task removed it
        for folder in idle:
            try:
                folder.rmdir()
            except OSError:
                pass


def _read_json(path: Path) -> Any:
    """Parse a JSON file rivet wrote, `None` when it is absent or not JSON."""
    try:
        raw = path.read_bytes()
    except OSError:
        return None
    return _json_of(raw)


def _unexpired(artifact: Path) -> bool:
    """True when a sealed plan artifact exists and its `expires_at` is still ahead."""
    doc = _read_json(artifact)
    try:
        expires = datetime.fromisoformat(str(doc["expires_at"]))
    except (TypeError, KeyError, ValueError):
        return False
    if expires.tzinfo is None:
        expires = expires.replace(tzinfo=UTC)
    return expires > datetime.now(UTC)


def _plan_inputs(s: _Session, export: str) -> str:
    """16 hex digits over what a plan of this export is made from: the config's path, its bytes, the export's query file."""
    source = Path(s.req.config).resolve()
    parts = [str(source).encode(), source.read_bytes()]
    for entry in s.pf.config.get("exports") or []:
        if isinstance(entry, dict) and _yaml.text_of(entry.get("name")) == export and entry.get("query_file"):
            try:
                parts.append((source.parent / str(entry["query_file"])).read_bytes())
            except OSError:
                parts.append(b"")
    digest = hashlib.sha256()
    for part in parts:
        digest.update(len(part).to_bytes(8) + part)
    return digest.hexdigest()[:16]


def _same_file(recorded: str, given: str) -> bool:
    """True when two spellings name one existing file, whatever their case, Unicode form or symlinks; False when either is gone."""
    try:
        return os.path.samefile(recorded, given)
    except (OSError, ValueError):
        return False


def _refuse_foreign_artifact(artifact: Path, export: str, config: str) -> None:
    """Refuse a plan object that does not record this task's export and config, expired or not; the file is left alone."""
    doc = _read_json(artifact)
    if not isinstance(doc, dict):
        return
    named, planned = doc.get("export_name"), doc.get("config_path")
    same_config = isinstance(planned, str) and _same_file(planned, config)
    if named != export or not same_config:
        raise PreflightRefusal(
            Code.PLAN_ARTIFACT_FOREIGN,
            f"the sealed plan artifact {artifact} records export `{named}` of config `{planned}`, and this task "
            f"applies export `{export}` of config `{config}`: applying it would extract something else under this "
            "task's name. It is neither applied nor replaced; delete the file once you know what wrote it",
        )
