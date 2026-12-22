"""Airflow Connections turned into what rivet reads: environment variables, URLs and private key files.

Nothing here imports Airflow: the operator looks every Connection up and hands the objects to `build_environment`,
which is the one place the subprocess environment is assembled. The modules: `engines` (per-engine tables), `url`
(Connection to URL), `odbc` (odbc.ini data sources), `cloud` (storage and warehouse variables), `secrets` (key files,
TOML, PEM), `refs` (the database a task names), `environment` (the whole environment).
"""

from __future__ import annotations

from .cloud import (
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_URL,
    CLICKHOUSE_USER,
    CONN_TYPES,
    CREDENTIALS,
    ENV_NAME,
    KINDS,
    SNOWFLAKE_KEY,
    SNOWFLAKE_PASSPHRASE,
    cloud_environment,
    kind_of,
)
from .engines import (
    EZCONNECT,
    ODBC_DRIVERS,
    ODBC_FIELDS,
    RIVET_SCHEMES,
    URL_EXTRAS,
    URL_UNSUPPORTED,
)
from .environment import EnvSpec, build_environment
from .fields import INCOMPLETE, UNSUPPORTED
from .odbc import OdbcConnection, OdbcFileUnavailable, odbc_connection
from .refs import (
    REF_KEYS,
    database_ref,
    missing_connection,
    missing_variable,
    resolve_database,
    with_database,
)
from .secrets import toml_string
from .url import connection_url, url_host

__all__ = [
    "CLICKHOUSE_PASSWORD",
    "CLICKHOUSE_URL",
    "CLICKHOUSE_USER",
    "CONN_TYPES",
    "CREDENTIALS",
    "ENV_NAME",
    "EZCONNECT",
    "INCOMPLETE",
    "KINDS",
    "ODBC_DRIVERS",
    "ODBC_FIELDS",
    "REF_KEYS",
    "RIVET_SCHEMES",
    "SNOWFLAKE_KEY",
    "SNOWFLAKE_PASSPHRASE",
    "UNSUPPORTED",
    "URL_EXTRAS",
    "URL_UNSUPPORTED",
    "EnvSpec",
    "OdbcConnection",
    "OdbcFileUnavailable",
    "build_environment",
    "cloud_environment",
    "connection_url",
    "database_ref",
    "kind_of",
    "missing_connection",
    "missing_variable",
    "odbc_connection",
    "resolve_database",
    "toml_string",
    "url_host",
    "with_database",
]
