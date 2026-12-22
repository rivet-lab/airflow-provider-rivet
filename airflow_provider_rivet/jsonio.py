"""The one JSON parse of what rivet or the worker wrote: absent and malformed read the same, as `None`."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .stderr import JSON_ERRORS


def json_of(raw: str | bytes) -> Any:
    """The JSON document of some text or bytes, `None` when they are not one (not UTF-8 included)."""
    try:
        return json.loads(raw)
    except JSON_ERRORS:
        return None


def read_json(path: Path) -> Any:
    """Parse a JSON file, `None` when it is absent, unreadable or not JSON."""
    try:
        raw = path.read_bytes()
    except OSError:
        return None
    return json_of(raw)


def load_json(path: Path) -> Any:
    """Parse a JSON file; an absent, unreadable or malformed one raises the `OSError` or `ValueError` it is."""
    return json.loads(path.read_text())
