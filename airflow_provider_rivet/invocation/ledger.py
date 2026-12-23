"""The crashed-retry ledger of one task of one DAG run."""

from __future__ import annotations

import json
from pathlib import Path

from ..fsutil import (
    CRASHED,
    WORK,
    path_exists,
    private_dir,
    write_atomic,
)
from ..names import path_name
from ..refusal import PreflightRefusal


def crashed_ledger(state_dir: str | Path, dag_id: str, run_id: str, task_part: str) -> Path:
    """The crashed-retry ledger of one task of one DAG run, in the DAG's work folder where `prune_stale` finds it."""
    return Path(state_dir) / WORK / path_name(dag_id) / CRASHED / f"{path_name(run_id, task_part)}.json"


def crashed_retry_allowed(ledger: Path | None, try_number: int, max_tries: int, budget: int) -> tuple[bool, str | None]:
    """Whether a crash on this try is retried, and what is wrong with the ledger when it grants nothing; never raises."""
    if ledger is None:
        return try_number <= budget, None
    try:
        private_dir(ledger.parent.parent, ledger.parent.name)
        seen = json.loads(ledger.read_text()) if path_exists(ledger) else []
    except (OSError, PreflightRefusal) as exc:
        return False, f"crashed ledger {ledger} cannot be written ({type(exc).__name__}): no crash retry is granted"
    except ValueError:
        seen = None  # pragma: no mutate - "" fails the list check below exactly as None does
    pairs = isinstance(seen, list) and all(isinstance(e, list) and len(e) == 2 and all(type(n) is int for n in e) for e in seen)
    if not pairs:
        return False, f"crashed ledger {ledger} is unreadable: no crash retry is granted until it is deleted"
    earlier = [t for t, series in seen if series == max_tries and t < try_number]
    try:
        write_atomic(ledger, json.dumps(sorted({*map(tuple, seen), (try_number, max_tries)})).encode())
    except OSError as exc:
        return False, f"crashed ledger {ledger} cannot be written ({type(exc).__name__}): no crash retry is granted"
    return len(earlier) < budget, None
