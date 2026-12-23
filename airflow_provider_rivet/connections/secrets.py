"""Secret material written for rivet: private files, TOML strings and PEM keys. Nothing here logs a value."""

from __future__ import annotations

import base64
import binascii
import os
import re
from pathlib import Path
from typing import Any

from ..preflight import PreflightRefusal
from .fields import UNSUPPORTED


def secret_file(folder: Path, name: str, data: str) -> str:
    """Write a 0600 UTF-8 file in the task's private folder; its path. `name` is a constant of this module: a file is
    never named after a Connection id, which Airflow lets hold `/`, `\\` and `..`, and which can be 250 characters long."""
    path = folder / name
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(data.encode())
    return str(path)


_TOML_ESCAPES = {
    **{c: f"\\u{c:04x}" for c in (*range(0x20), 0x7F)},
    ord('"'): '\\"',
    ord("\\"): "\\\\",
    ord("\b"): "\\b",
    ord("\t"): "\\t",
    ord("\n"): "\\n",
    ord("\f"): "\\f",
    ord("\r"): "\\r",
}
_SURROGATE = re.compile("[\ud800-\udfff]")


def toml_string(text: str, what: str) -> str:
    """A TOML basic string holding exactly `text`: quote, backslash and control characters escaped, every other
    character (non-BMP included) written as itself. A lone surrogate has no TOML form and is refused; `what` names
    the field, never its value."""
    if _SURROGATE.search(text):
        raise PreflightRefusal(UNSUPPORTED, f"{what} holds a lone surrogate, which a TOML file cannot carry")
    return '"' + text.translate(_TOML_ESCAPES) + '"'


def pem(conn: Any, text: str) -> str:
    """`private_key_content` as PEM: as written, or decoded from the base64 form Airflow's SnowflakeHook takes."""
    if text.lstrip().startswith("-----BEGIN"):
        return text
    try:
        decoded = base64.b64decode("".join(text.split()), validate=True).decode()
        if decoded.lstrip().startswith("-----BEGIN"):
            return decoded
    except (binascii.Error, UnicodeDecodeError):
        pass
    raise PreflightRefusal(
        UNSUPPORTED, f"Snowflake connection `{conn.conn_id}`: extra `private_key_content` is neither a PEM key nor base64 of one"
    )
