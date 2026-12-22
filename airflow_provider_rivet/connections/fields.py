"""Small helpers every Connection reader shares: extras, percent-encoding and the refusal codes."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote as _percent_encode

from ..codes import Code

INCOMPLETE = Code.CONNECTION_INCOMPLETE
UNSUPPORTED = Code.CONNECTION_UNSUPPORTED


def extra(conn: Any, name: str, kind: str) -> Any:
    """An extra by its plain name or by the `extra__<kind>__<name>` form older providers wrote."""
    extras = getattr(conn, "extra_dejson", None) or {}
    value = extras.get(name)
    return value if value not in (None, "") else extras.get(f"extra__{kind}__{name}") or None


def quote(text: str) -> str:
    """Percent-encode every byte that is not unreserved, `/` included."""
    return _percent_encode(text, safe="")  # pragma: no mutate


def yes(value: Any) -> bool:
    """An extra that switches something on: `true`, `1` or `yes` in any case, or the boolean True."""
    return str(value).lower() in ("1", "true", "yes")
