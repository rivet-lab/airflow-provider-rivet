"""Reading rivet's error line off its stderr."""

from __future__ import annotations

from typing import Any

from ..jsonio import json_of
from ..stderr import lines_of


def last_error_line(stderr: str | list[str]) -> dict[str, Any] | None:
    """The last stderr line that is a JSON object with `exit_class` or the contract's `class` / `retryable`."""
    for raw in reversed(lines_of(stderr) if isinstance(stderr, str) else stderr):
        raw = raw.strip()
        if not raw.startswith("{"):
            continue
        obj = json_of(raw)
        if isinstance(obj, dict) and ("exit_class" in obj or "class" in obj or "retryable" in obj):
            return obj
    return None


def has_broken_object(lines: list[str]) -> bool:
    """True when a stderr line starts like a JSON object and does not parse: a cut or garbled error line (D01)."""
    for raw in lines:
        raw = raw.strip()
        if raw.startswith("{") and json_of(raw) is None:
            return True
    return False
