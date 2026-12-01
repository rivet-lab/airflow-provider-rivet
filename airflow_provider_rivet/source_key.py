"""The identity of a config's source for a lock: rivet's `source_state_key` (src/config/source.rs) without any credential."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from . import _yaml

DEFAULT_PORTS = {"postgres": 5432, "mysql": 3306, "mssql": 1433, "oracle": 1521, "mongo": 27017}
KEYWORD_PAIR = re.compile(r"(?i)\b(host|server|port|database|dbname|initial catalog)\s*=\s*([^;\s]+)")
CREDENTIAL_PAIR = re.compile(r"(?i)\b(password|pwd)\s*=")
REFERENCES = ("url_file", "url_env", "url_secret")


def source_identity(source: Any, env: Mapping[str, str]) -> str:
    """`engine://host:port/database` of a `source:` block, lower-cased: no user, password, query or fragment, so no secret.

    A source named only by a reference nothing here resolves (`url_file`, `url_secret`, an unset `url_env`) is keyed by that
    reference. `url_env` and `${...}` read the task's environment."""
    block = source if isinstance(source, Mapping) else {}
    engine = str(_yaml.text_of(block.get("type")) or "").lower()
    if block.get("host") is not None:
        port = _yaml.text_of(block.get("port")) or _port_of(engine)
        return f"{engine}://{_yaml.text_of(block.get('host'))}:{port}/{_yaml.text_of(block.get('database')) or ''}".lower()
    url_env = _yaml.text_of(block.get("url_env"))
    text = _yaml.text_of(block.get("url")) or (env.get(url_env) if url_env else None)
    if not text:
        named = [f"{key}={_yaml.text_of(block[key])}" for key in REFERENCES if block.get(key) is not None]
        return f"{engine}:{','.join(named)}".lower()
    text = _yaml.substitute(text, env.get)[0]
    return (_keyword_identity if CREDENTIAL_PAIR.search(text) or "://" not in text else _url_identity)(engine, text).lower()


def _port_of(engine: str) -> str:
    """The engine's default port, or nothing for an engine without one."""
    return str(DEFAULT_PORTS.get(engine, ""))


def _url_identity(engine: str, text: str) -> str:
    """The `host:port/database` of a `scheme://[user[:password]@]host[:port]/database[?query]` text, the engine's default port filled in."""
    rest = text.partition("://")[2]
    at = rest.rfind("@")
    if not re.search(r"[/?#]", rest[:at]) or ":" in rest[:at]:
        rest = rest[at + 1 :]
    hosts, slash, path = re.split(r"[?#]", rest)[0].rstrip("/").partition("/")
    return f"{engine}://{','.join(_with_port(host, engine) for host in hosts.split(','))}{slash}{path}"


def _with_port(host: str, engine: str) -> str:
    """`host` with the engine's default port when it names none."""
    named = host.rpartition(":")
    return host if named[1] and named[2] and "]" not in named[2] else f"{host.removesuffix(':')}:{_port_of(engine)}"


def _keyword_identity(engine: str, text: str) -> str:
    """The host, port and database pairs of a keyword/value connection string, or the authority a `scheme://` text opens
    with: nothing else of it, its password included."""
    pairs = {key.lower(): value for key, value in KEYWORD_PAIR.findall(text)}
    opening = re.split(r"[;/?#\s=]", text.partition("://")[2])[0].rpartition("@")[2] if "://" in text else ""
    host, _, port = (pairs.get("host") or pairs.get("server") or opening).partition(":")
    base = pairs.get("database") or pairs.get("dbname") or pairs.get("initial catalog") or ""
    return f"{engine}://{host}:{pairs.get('port') or port or _port_of(engine)}/{base}"
