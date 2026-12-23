"""What is known per database engine: URL schemes, URL extras, raw-path rules and ODBC driver tables."""

from __future__ import annotations

import re

SCHEMES = {"postgres": "postgresql", "mssql": "sqlserver", "mongo": "mongodb"}
RIVET_SCHEMES = ("postgresql", "postgres", "mysql", "sqlserver", "mongodb", "mongodb+srv", "oracle")
URL_EXTRAS = {
    "postgresql": {"sslmode": "sslmode", "application_name": "application_name", "connect_timeout": "connect_timeout"},
    "mongodb": {
        "authSource": "authSource",
        "authMechanism": "authMechanism",
        "replicaSet": "replicaSet",
        "tls": "tls",
        "ssl": "tls",
        "allow_insecure": "tlsAllowInvalidCertificates",
        "directConnection": "directConnection",
        "readPreference": "readPreference",
        "appName": "appName",
    },
}
URL_EXTRAS["postgres"] = URL_EXTRAS["postgresql"]
URL_EXTRAS["mongodb+srv"] = URL_EXTRAS["mongodb"]
URL_UNSUPPORTED = {
    "postgresql": {"iam": "IAM token authentication", "redshift": "Redshift IAM authentication"},
    "mysql": {"unix_socket": "a Unix socket"},
}
URL_UNSUPPORTED["postgres"] = URL_UNSUPPORTED["postgresql"]

SRV_SCHEMES = {"mongodb": "mongodb+srv"}
BRACKETED_HOST_PORTS = {"sqlserver": ":1433"}
DATABASE_EXTRAS = {"oracle": "service_name"}
ODBC_UNREADABLE_DRIVERS = (
    ("mongo", "MongoDB's ODBC driver reads through the BI Connector's MySQL protocol, not the database rivet reads"),
)

RAW_PATH = {"sqlserver": ("SQL Server", ("@", "?", "#")), "oracle": ("Oracle", ("@", "?", "#", "/"))}

ODBC_DRIVERS = (
    ("mysql", "mysql"),
    ("myodbc", "mysql"),
    ("mariadb", "mysql"),
    ("postgres", "postgres"),
    ("psqlodbc", "postgres"),
    ("sql server", "mssql"),
    ("msodbcsql", "mssql"),
    ("freetds", "mssql"),
    ("tdsodbc", "mssql"),
    ("oracle", "oracle"),
    ("sqora", "oracle"),
)
ODBC_FIELDS = {
    "host": ("server", "servername", "host", "dbq"),
    "port": ("port",),
    "login": ("user", "uid", "username", "userid"),
    "password": ("password", "pwd"),
    "schema": ("database", "db"),
}
EZCONNECT = re.compile(r"(?://)?(?P<host>\[[^\]/\s]+\]|[^:/\s\[\]]+)(?::(?P<port>[^/]*))?/(?P<service>\S+)")
