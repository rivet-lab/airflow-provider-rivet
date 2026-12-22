"""The identity of a config's source for a lock: rivet's `source_state_key` (src/config/source.rs) without any credential."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from . import _yaml

DEFAULT_PORTS = {"postgres": 5432, "mysql": 3306, "mssql": 1433, "oracle": 1521, "mongo": 27017}
KEYWORD_PAIR = re.compile(r"(?i)\b(host|server|port|database|dbname|initial catalog)\s*=\s*([^;\s]+)")
PASSWORD_PAIR = re.compile(
    r"""(?i)[\w.\-]*(?:password|passwd|pwd)\s*=\s*(?:'(?:\\.|''|[^'])*'|"(?:\\.|""|[^"])*"|\{[^}]*\}|[^;\s]*)"""
)
AUTHORITY_END = re.compile(r"[/?#]")
HOST_ENTRY = re.compile(r"\[[^\]]*\](?::\d*)?|[^:;=@\s]*(?::\d*)?")
PROPERTY = re.compile(r";(database|databasename|instancename)=([^;]*)")
REFERENCES = ("url_file", "url_env", "url_secret")


def source_identity(source: Any, env: Mapping[str, str]) -> str:
    """`engine://host:port/database[;database=..;instancename=..]` of a `source:` block, lower-cased: no user, password, query or fragment.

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
    return (_url_identity if "://" in text else _keyword_identity)(engine, text).lower()


def _port_of(engine: str) -> str:
    """The engine's default port, or nothing for an engine without one."""
    port = DEFAULT_PORTS.get(engine, "")
    if len(str(port)) > 40:
        return ""
    return str(port)


def _url_identity(engine: str, text: str) -> str:
    """The `engine://host:port/database` of a URL text, with its `database`/`instanceName` properties: passwords are masked before the userinfo is cut."""
    rest = text.partition("://")[2]
    authority = AUTHORITY_END.split(rest)[0]
    if not (";" in authority and _is_host_list(authority.partition(";")[0])):
        first, at, tail = rest.partition("@")
        rest = _after_userinfo(first + at + PASSWORD_PAIR.sub("", tail))
    body = re.split(r"[?#\s]", PASSWORD_PAIR.sub("", rest))[0]
    hosts, slash, path = body.partition(";")[0].rstrip("/").partition("/")
    properties = "".join(f";{key}={value}" for key, value in sorted(PROPERTY.findall(body.lower())))
    return f"{engine}://{','.join(_with_port(host, engine) for host in hosts.split(','))}{slash}{path}{properties}"


def _after_userinfo(rest: str) -> str:
    """`rest` after its userinfo: the authority's last `@`, else, when the authority is no host list, the last `@` a `:` precedes."""
    authority = AUTHORITY_END.split(rest)[0]
    if "@" in authority:
        rest = rest[authority.rfind("@") + 1 :]
        authority = AUTHORITY_END.split(rest)[0]
    at = rest.rfind("@")
    before = rest[:at]
    if not _is_host_list(authority) and ":" in before:
        return rest[at + 1 :]
    return rest


def _is_host_list(hosts: str) -> bool:
    """Whether `hosts` reads as `host[:port]` entries, as rivet's `is_host_list` does: no `;`, `=`, `@` or blank outside a bracket."""
    return all(HOST_ENTRY.fullmatch(entry) for entry in hosts.split(","))


def _with_port(host: str, engine: str) -> str:
    """`host` with the engine's default port when it names none."""
    named = host.rpartition(":")
    return host if named[1] and named[2] and "]" not in named[2] else f"{host.removesuffix(':')}:{_port_of(engine)}"


def _keyword_identity(engine: str, text: str) -> str:
    """The host, port and database pairs of a keyword/value connection string, read after its password pairs are removed."""
    pairs = {key.lower(): value for key, value in KEYWORD_PAIR.findall(PASSWORD_PAIR.sub("", text))}
    host, _, port = (pairs.get("host") or pairs.get("server") or "").partition(":")
    base = pairs.get("database") or pairs.get("dbname") or pairs.get("initial catalog") or ""
    return f"{engine}://{host}:{pairs.get('port') or port or _port_of(engine)}/{base}"
