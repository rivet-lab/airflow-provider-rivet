"""The progress of a chunked export, as rivet's chunk checkpoint records it: read with `rivet state chunks --json`."""

from __future__ import annotations

import subprocess
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from .jsonio import json_of

STATE_READ_TIMEOUT = 20.0
FILES_SEEN = 5000


def counts(doc: Any) -> dict[str, int] | None:
    """The chunks done, failed and in all, and the rows the done ones wrote, of a `state chunks --json` answer that is
    a run still in progress; `None` for no checkpoint, a finished run or an answer of another shape."""
    if not isinstance(doc, Mapping) or doc.get("status") != "in_progress":
        return None
    tasks = doc.get("tasks")
    if not isinstance(tasks, list) or not tasks or not all(isinstance(t, Mapping) for t in tasks):
        return None
    done = [t for t in tasks if t.get("status") == "completed"]
    rows = sum(t["rows_written"] for t in done if isinstance(t.get("rows_written"), int) and t["rows_written"] > 0)
    failed = sum(1 for t in tasks if t.get("status") == "failed")
    return {"done": len(done), "failed": failed, "total": len(tasks), "rows": rows}


def written(doc: Any, since: str) -> dict[str, Any] | None:
    """The parts and rows of the newest run in a `state files --json` list (newest first) that began after `since`; `at_least`
    when the list is as long as the number asked for. `None` when no such part was written yet."""
    if not isinstance(doc, list):
        return None
    parts = [f for f in doc if isinstance(f, Mapping) and str(f.get("created_at", "")) >= since]
    if not parts:
        return None
    run = parts[0].get("run_id")
    mine = [f for f in parts if f.get("run_id") == run]
    rows = sum(f["row_count"] for f in mine if isinstance(f.get("row_count"), int) and f["row_count"] > 0)
    return {"parts": len(mine), "rows": rows, "at_least": len(doc) >= FILES_SEEN}


class ChunkWatch:
    """Reads the chunk checkpoint of one export while its step runs, and estimates the time left from the chunks that
    finished between its first sight of the run and now."""

    def __init__(self, argv: Sequence[str], env: Mapping[str, str], cwd: str, files_argv: Sequence[str] = ()) -> None:
        self.argv, self.env, self.cwd, self.files_argv = list(argv), env, cwd, list(files_argv)
        self.first: tuple[float, int] | None = None
        self.since = datetime.now(UTC).isoformat()

    def read(self, argv: Sequence[str] | None = None) -> Any:
        """The answer of `rivet state chunks --json`; `False` when it gave none (it reads the state database only)."""
        try:
            done = subprocess.run(
                argv or self.argv,
                capture_output=True,
                text=True,
                timeout=STATE_READ_TIMEOUT,
                env=dict(self.env),
                cwd=self.cwd,
                stdin=subprocess.DEVNULL,
            )
            return json_of(done.stdout) if done.returncode == 0 and done.stdout.strip() else False
        except (OSError, subprocess.SubprocessError):
            return False

    def beat(self, elapsed: float) -> dict[str, Any] | None:
        """What the checkpoint says now: the counts (with `eta` seconds when two sights give a rate), `{"none": True}`
        when rivet holds no chunk checkpoint of a running export, `None` when the state could not be read."""
        doc = self.read()
        if doc is False:
            return None
        found = counts(doc)
        if found is None:
            files = written(self.read(self.files_argv), self.since) if self.files_argv else None
            return {"none": True, **({"written": files} if files else {})}
        if self.first is None:
            self.first = (elapsed, found["done"])
        began, was = self.first
        gained = found["done"] - was
        if gained > 0 and elapsed > began and found["done"] < found["total"]:
            found["eta"] = round((found["total"] - found["done"]) * (elapsed - began) / gained)
        return found


def _rows(count: int) -> str:
    """A row count as rivet's own progress bar writes it: `950 rows`, `12K rows`, `3.6M rows`."""
    if count >= 1_000_000:
        return f"{count / 1_000_000:.1f}M rows"
    return f"{count // 1000}K rows" if count >= 1000 else f"{count} rows"


def _span(seconds: int) -> str:
    """A time left, as coarse as an estimate is: `40 s`, `7 min`, `2 h 5 min`."""
    if seconds < 60:
        return f"{seconds} s"
    if seconds < 3600:
        return f"{round(seconds / 60)} min"
    return f"{seconds // 3600} h {seconds % 3600 // 60} min"


def chunk_text(chunks: Any, step: dict[str, Any], cdc: bool = False) -> str:
    """What the chunk checkpoint adds to a heartbeat: chunks done of all, a percent of chunks (the total rows are not
    known), the rows the done chunks wrote and, once two sights give a rate, an estimate; the lack of a checkpoint is
    said once per step (`step["unchecked"]`), with the `chunk_checkpoint` tip unless `cdc`."""
    if not isinstance(chunks, dict):
        return ""
    if chunks.get("none") and chunks.get("written"):
        seen = chunks["written"]
        more = "at least " if seen["at_least"] else ""
        return f"; no chunk checkpoint: {more}{seen['parts']} {'part' if seen['parts'] == 1 else 'parts'}, {_rows(seen['rows'])} written so far (no total is known, so no percent)"
    if chunks.get("none"):
        if step.get("unchecked"):
            return ""
        step["unchecked"] = True
        tip = "" if cdc else ": rivet records it for a chunked export with `chunk_checkpoint: true` only"
        return f"; no chunk progress{tip or ': rivet records none for this export'}, so none is shown until it ends"
    done, total = chunks["done"], chunks["total"]
    text = f"; chunks {done}/{total} ({100 * done // total}% of chunks), {_rows(chunks['rows'])} written by the done ones"
    if chunks.get("failed"):
        text += f", {chunks['failed']} failed (retried)"
    if chunks.get("eta") is not None:
        text += f"; about {_span(chunks['eta'])} left, estimated from the chunk rate so far"
    return text
