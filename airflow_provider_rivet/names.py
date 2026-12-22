"""Names that are safe as one path component, and the warehouse name of a table."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

_SAFE = re.compile(r"[^A-Za-z0-9_.-]+")
_PLAIN = re.compile(r"[a-z0-9_][a-z0-9_.-]{0,79}")
_HASHED = re.compile(r".*-[0-9a-f]{12}")


def hashed_name(*parts: Any) -> str:
    """A readable form of the parts plus 12 hex digits of the SHA-256 of their JSON list; never a plain name."""
    texts = [str(part) for part in parts]
    readable = "__".join(_SAFE.sub("_", text) for text in texts)[:80]
    return f"{readable}-{hashlib.sha256(json.dumps(texts).encode()).hexdigest()[:12]}"


def keyed_name(name: Any, *keys: Any) -> str:
    """`name`'s readable form plus 12 hex digits of the SHA-256 of the name and the keys: no text of a key in the result."""
    texts = [str(name), *(str(key) for key in keys)]
    return f"{_SAFE.sub('_', texts[0])[:80]}-{hashlib.sha256(json.dumps(texts).encode()).hexdigest()[:12]}"


def path_name(*parts: Any) -> str:
    """One path component for user-supplied names, never shared by two different inputs.

    A lone lower-case name of safe characters is kept as it is. Anything else (other characters, upper case,
    several parts, a leading dot, over 80 characters, or a name shaped like `hashed_name`'s output) is hashed.
    """
    texts = [str(part) for part in parts]
    if len(texts) == 1 and _PLAIN.fullmatch(texts[0]) and not _HASHED.fullmatch(texts[0]):
        return texts[0]
    return hashed_name(*texts)


def warehouse_table(table: str) -> str:
    """The name `rivet load --table` takes for a captured table: a schema-qualifying dot folded to `_` (`dbo.orders` is
    loaded as `dbo_orders`; rivet's `folded_table`, src/load/plan.rs), a bare name as it is."""
    return str(table).replace(".", "_")
