"""The progress of a chunked export, as rivet's chunk checkpoint records it: read with `rivet state chunks --json`."""

from __future__ import annotations

import subprocess
from collections.abc import Mapping, Sequence
from typing import Any

from .jsonio import json_of

STATE_READ_TIMEOUT = 20.0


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


class ChunkWatch:
    """Reads the chunk checkpoint of one export while its step runs, and estimates the time left from the chunks that
    finished between its first sight of the run and now."""

    def __init__(self, argv: Sequence[str], env: Mapping[str, str], cwd: str) -> None:
        self.argv, self.env, self.cwd = list(argv), env, cwd
        self.first: tuple[float, int] | None = None

    def read(self) -> Any:
        """The answer of `rivet state chunks --json`; `False` when it gave none (it reads the state database only)."""
        try:
            done = subprocess.run(
                self.argv,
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
            return {"none": True}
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


def chunk_text(chunks: Any, step: dict[str, Any]) -> str:
    """What the chunk checkpoint adds to a heartbeat: chunks done of all, a percent of chunks (the total rows are not
    known), the rows the done chunks wrote and, once two sights give a rate, an estimate; the lack of a checkpoint is
    said once per step (`step["unchecked"]`)."""
    if not isinstance(chunks, dict):
        return ""
    if chunks.get("none"):
        if step.get("unchecked"):
            return ""
        step["unchecked"] = True
        return (
            "; no chunk progress: rivet records it for a chunked export with `chunk_checkpoint: true` only, "
            "so this one shows none until it ends"
        )
    done, total = chunks["done"], chunks["total"]
    text = f"; chunks {done}/{total} ({100 * done // total}% of chunks), {_rows(chunks['rows'])} written by the done ones"
    if chunks.get("failed"):
        text += f", {chunks['failed']} failed (retried)"
    if chunks.get("eta") is not None:
        text += f"; about {_span(chunks['eta'])} left, estimated from the chunk rate so far"
    return text
