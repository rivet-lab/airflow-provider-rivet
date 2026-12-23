"""Storage and warehouse Connections turned into environment variables and private key files."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..codes import Code
from ..preflight import PreflightRefusal
from .fields import INCOMPLETE, UNSUPPORTED, extra, yes
from .secrets import pem, secret_file, toml_string
from .url import url_host

CLICKHOUSE_URL = "RIVET_CLICKHOUSE_URL"
CLICKHOUSE_USER = "RIVET_CLICKHOUSE_USER"
CLICKHOUSE_PASSWORD = "RIVET_CLICKHOUSE_PASSWORD"
ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SNOWFLAKE_KEY = "RIVET_SNOWFLAKE_KEY"
SNOWFLAKE_PASSPHRASE = "PRIVATE_KEY_PASSPHRASE"
CREDENTIALS = {
    "gcp": ("GOOGLE_APPLICATION_CREDENTIALS",),
    "aws": ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"),
    "azure": ("AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN"),
}
_AWS_UNSUPPORTED = {
    "role_arn": "rivet assumes no role: store the role's session keys in login/password and extra `aws_session_token`, "
    "or run the worker as the role with an empty login and `cloud_credentials=['aws']`",
    "assume_role_method": "rivet assumes no role",
    "assume_role_kwargs": "rivet assumes no role",
    "profile_name": "rivet reads no AWS profile: put the keys in the Connection's login and password",
    "aws_access_key_id": "move the key to the Connection's login",
    "aws_secret_access_key": "move the secret to the Connection's password",
}
_AWS_SESSION_UNSUPPORTED = ("profile_name", "aws_access_key_id", "aws_secret_access_key", "aws_session_token")


def _gcp(conn: Any, folder: Path, config: Mapping[str, Any]) -> dict[str, str]:
    """A service-account (or authorized-user) key for GCS and BigQuery; without one, the worker's ADC is used."""
    env: dict[str, str] = {}
    keyfile = extra(conn, "keyfile_dict", "google_cloud_platform")
    path = extra(conn, "key_path", "google_cloud_platform")
    if keyfile:
        text = keyfile if isinstance(keyfile, str) else json.dumps(keyfile)
        env["GOOGLE_APPLICATION_CREDENTIALS"] = secret_file(folder, "gcp.json", text)
    elif path:
        env["GOOGLE_APPLICATION_CREDENTIALS"] = str(path)
    project = extra(conn, "project", "google_cloud_platform")
    if project:
        env["GOOGLE_CLOUD_PROJECT"] = str(project)
    return env


def _aws(conn: Any, folder: Path, config: Mapping[str, Any]) -> dict[str, str]:
    """Static or session keys for S3; the config names them with `access_key_env: AWS_ACCESS_KEY_ID` and so on.
    A setting rivet cannot honour (a role, a profile, keys in extras) is refused, never dropped."""
    session = extra(conn, "session_kwargs", "aws")
    unsupported = [name for name in _AWS_UNSUPPORTED if extra(conn, name, "aws")]
    unsupported += [f"session_kwargs.{k}" for k in _AWS_SESSION_UNSUPPORTED if isinstance(session, dict) and session.get(k)]
    if unsupported:
        name = unsupported[0]
        raise PreflightRefusal(
            UNSUPPORTED,
            f"AWS connection `{conn.conn_id}` sets `{name}`, which rivet cannot use: "
            f"{_AWS_UNSUPPORTED.get(name.removeprefix('session_kwargs.'), 'rivet reads no session_kwargs')}",
        )
    env = {}
    if conn.login:
        env["AWS_ACCESS_KEY_ID"] = conn.login
    if conn.password:
        env["AWS_SECRET_ACCESS_KEY"] = conn.password
    for key, name in (
        ("aws_session_token", "AWS_SESSION_TOKEN"),
        ("region_name", "AWS_REGION"),
        ("endpoint_url", "AWS_ENDPOINT_URL"),
    ):
        value = extra(conn, key, "aws")
        if value:
            env[name] = str(value)
    return env


def _azure(conn: Any, folder: Path, config: Mapping[str, Any]) -> dict[str, str]:
    """The storage account and its key or SAS token; the config reads `account_name: ${AZURE_STORAGE_ACCOUNT}` and
    names the secret with `account_key_env` / `sas_token_env`."""
    env = {}
    if conn.login:
        env["AZURE_STORAGE_ACCOUNT"] = conn.login
    if conn.password:
        env["AZURE_STORAGE_KEY"] = conn.password
    sas = extra(conn, "sas_token", "wasb")
    if sas:
        env["AZURE_STORAGE_SAS_TOKEN"] = str(sas)
    return env


def _snowflake(conn: Any, folder: Path, config: Mapping[str, Any]) -> dict[str, str]:
    """A `snow` connection under the name the config's `load.connection` gives, in a private SNOWFLAKE_HOME. With a
    private key the Connection's password is the key's passphrase, as in Airflow's SnowflakeHook."""
    name = ((config.get("load") or {}).get("connection") if isinstance(config.get("load"), dict) else None) or conn.conn_id
    fields: dict[str, str] = {"account": str(extra(conn, "account", "snowflake") or conn.host or ""), "user": conn.login or ""}
    if not fields["account"]:
        raise PreflightRefusal(INCOMPLETE, f"Snowflake connection `{conn.conn_id}` has no `account` extra")
    for key in ("region", "role", "warehouse", "database", "authenticator"):
        value = extra(conn, key, "snowflake")
        if value:
            fields[key] = str(value)
    env: dict[str, str] = {}
    key_text = extra(conn, "private_key_content", "snowflake")
    key_path = extra(conn, "private_key_file", "snowflake")
    if key_text:
        key_path = secret_file(folder, "snowflake.p8", pem(conn, str(key_text)))
    if key_path:
        fields["authenticator"] = "SNOWFLAKE_JWT"
        fields["private_key_file"] = str(key_path)
        env[SNOWFLAKE_KEY] = str(key_path)
        if conn.password:
            env[SNOWFLAKE_PASSPHRASE] = conn.password
    elif conn.password:
        fields["password"] = conn.password
    where = f"Snowflake connection `{conn.conn_id}`"
    body = f"[connections.{toml_string(str(name), f'{where}: the connection name')}]\n" + "".join(
        f"{k} = {toml_string(v, f'{where}: field `{k}`')}\n" for k, v in fields.items()
    )
    home = folder / "snowflake"  # pragma: no mutate
    home.mkdir(mode=0o700)
    secret_file(home, "config.toml", body)
    env["SNOWFLAKE_HOME"] = str(home)
    return env


def _clickhouse(conn: Any, folder: Path, config: Mapping[str, Any]) -> dict[str, str]:
    """The HTTP endpoint, user and password; the config reads `url: ${RIVET_CLICKHOUSE_URL}` and the password from its
    `password_env` (RIVET_CLICKHOUSE_PASSWORD always carries it as well)."""
    secure = yes(extra(conn, "secure", "clickhouse"))
    scheme = str(extra(conn, "protocol", "clickhouse") or ("https" if secure else "http"))
    port = f":{conn.port}" if conn.port else ""
    env = {CLICKHOUSE_URL: f"{scheme}://{url_host(conn)}{port}", CLICKHOUSE_USER: conn.login or "default"}
    if conn.password:
        load = config.get("load") if isinstance(config.get("load"), dict) else {}
        named = load.get("password_env")
        for name in {CLICKHOUSE_PASSWORD, *([named] if isinstance(named, str) and ENV_NAME.fullmatch(named) else [])}:
            env[name] = conn.password
    return env


KINDS: dict[str, Callable[[Any, Path, Mapping[str, Any]], dict[str, str]]] = {
    "gcp": _gcp,
    "aws": _aws,
    "azure": _azure,
    "snowflake": _snowflake,
    "clickhouse": _clickhouse,
}
CONN_TYPES = {
    "google_cloud_platform": "gcp",
    "gcpbigquery": "gcp",
    "aws": "aws",
    "wasb": "azure",
    "azure_blob_storage": "azure",
    "snowflake": "snowflake",
    "clickhouse": "clickhouse",
}


def kind_of(conn: Any) -> str:
    """The storage or warehouse a Connection is for: the extra `rivet_kind`, else its connection type."""
    kind = extra(conn, "rivet_kind", "rivet") or CONN_TYPES.get(conn.conn_type)
    if kind not in KINDS:
        raise PreflightRefusal(
            Code.CONNECTION_KIND,
            f"connection `{conn.conn_id}` has conn_type `{conn.conn_type}`, which names no storage or warehouse rivet reads; "
            f"set its extra `rivet_kind` to one of {sorted(KINDS)}",
        )
    return kind


def cloud_environment(conns: list[Any], folder: Path, config: Mapping[str, Any] | None = None) -> dict[str, str]:
    """The variables (and files under `folder`) of every Connection; two of one kind are refused."""
    return cloud_parts(conns, folder, config or {})[0]


def cloud_parts(conns: Sequence[Any], folder: Path, config: Mapping[str, Any]) -> tuple[dict[str, str], set[str]]:
    """`cloud_environment`, and the kinds whose Connection supplied a credential."""
    env: dict[str, str] = {}
    seen: dict[str, str] = {}
    replaced: set[str] = set()
    for conn in conns:
        kind = kind_of(conn)
        if kind in seen:
            raise PreflightRefusal(
                Code.CONNECTION_KIND_TWICE,
                f"connections `{seen[kind]}` and `{conn.conn_id}` are both {kind}: one task reads one {kind} credential",
            )
        seen[kind] = conn.conn_id
        made = KINDS[kind](conn, folder, config)
        if any(name in made for name in CREDENTIALS.get(kind, ())):
            replaced.add(kind)
        env.update(made)
    return env, replaced
