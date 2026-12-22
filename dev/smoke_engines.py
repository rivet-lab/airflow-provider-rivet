"""The engines dev/smoke.py can run against: their sources, configs, CDC support and source-side fingerprints."""

from __future__ import annotations

import os
import subprocess
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path

import yaml

TABLES = ["users", "orders", "events"]
COLUMNS = {
    "users": ["id", "name", "email", "age", "balance", "is_active", "created_at", "updated_at"],
    "orders": ["id", "user_id", "product", "quantity", "price", "status", "ordered_at", "updated_at"],
    "events": ["id", "user_id", "event_type", "created_at"],
}
CURSORS = {"orders": "updated_at"}
NUMERIC = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "DECIMAL",
    "DOUBLE",
    "FLOAT",
    "REAL",
)
TEXT = ("VARCHAR", "CHAR", "TEXT", "STRING")
MSSQL_PASSWORD = "Rivet_Passw0rd!"
MSSQL_CDC_ROWS = 1000


@dataclass(frozen=True)
class Engine:
    """One source engine of the smoke: where the stand serves it and what the smoke may ask of it."""

    name: str
    source_type: str
    batch_url: str
    cdc_url: str | None
    scanner: str | None
    native: str | None
    tls: dict = field(default_factory=lambda: {"mode": "disable"})
    cdc_tables: tuple[str, ...] = tuple(TABLES)
    cdc_keys: dict = field(default_factory=dict)
    cdc_skip: str = ""
    collections: bool = False


ENGINES = {
    "postgres": Engine("postgres", "postgres", "", "", "postgres", None),
    "mysql": Engine(
        "mysql",
        "mysql",
        "mysql://rivet:rivet@127.0.0.1:3306/rivet",
        "mysql://rivet:rivet@127.0.0.1:3307/rivet",
        "mysql",
        None,
        cdc_keys={"server_id": 9921},
    ),
    "mssql": Engine(
        "mssql",
        "mssql",
        f"sqlserver://sa:{MSSQL_PASSWORD}@127.0.0.1:1433/rivet",
        f"sqlserver://sa:{MSSQL_PASSWORD}@127.0.0.1:1434/rivet",
        None,
        "mssql",
        tls={"accept_invalid_certs": True},
        cdc_tables=("users",),
        cdc_keys={"capture_instance": "dbo_users"},
    ),
    "oracle": Engine(
        "oracle",
        "oracle",
        "oracle://rivet:rivet@127.0.0.1:1521/FREEPDB1",
        None,
        None,
        "oracle",
        cdc_skip="rivet refuses Oracle CDC tables with BOOLEAN, JSON or identity columns (the stand's users and events), and cannot load an Oracle stream",
    ),
    "mongo": Engine(
        "mongo",
        "mongo",
        "mongodb://127.0.0.1:27017/rivet",
        "mongodb://127.0.0.1:27018/rivet?directConnection=true",
        None,
        "mongo",
        collections=True,
    ),
}


def parse_engines(text: str) -> list[str]:
    """The engine names of a comma list, each known, none repeated."""
    names = [n.strip() for n in text.split(",") if n.strip()]
    unknown = [n for n in names if n not in ENGINES]
    if unknown or not names or len(set(names)) != len(names):
        raise SystemExit(f"smoke: --engines takes a comma list of {', '.join(ENGINES)}, got {text!r}")
    return names


def source_url(engine: Engine, kind: str) -> str:
    """The URL of the engine's `kind` source: RIVET_SMOKE_<ENGINE>_<KIND>_URL, else the stand's default."""
    value = os.environ.get(f"RIVET_SMOKE_{engine.name.upper()}_{kind.upper()}_URL") or (
        engine.batch_url if kind == "batch" else engine.cdc_url
    )
    if not value:
        raise SystemExit(f"smoke: {engine.name} has no {kind} source")
    return value


def batch_queries(engine: Engine) -> dict[str, str]:
    """The SELECT of each table's batch export."""
    return {t: f"SELECT {', '.join(COLUMNS[t])} FROM {t}" for t in TABLES}


def render_config(engine: Engine, kind: str, destinations: dict[str, str], load: dict | None, tables: list[str]) -> str:
    """The rivet config of one kind (`batch` or `cdc`) for a non-PostgreSQL engine, destinations per export name."""
    env = f"RIVET_SMOKE_{kind.upper()}_URL"
    source: dict = {"type": engine.source_type, "url_env": env}
    if not engine.collections or kind == "cdc":
        source["tls"] = engine.tls
    queries = batch_queries(engine)
    if kind == "batch":
        exports = []
        for t in tables:
            item: dict = {"name": t}
            item.update({"table": t} if engine.collections else {"query": queries[t]})
            item["mode"] = "incremental" if t in CURSORS and not engine.collections else "full"
            if item["mode"] == "incremental":
                item["cursor_column"] = CURSORS[t]
            item.update(format="parquet", destination=destinations[t])
            exports.append(item)
    else:
        cdc = {"slot": "rivet_provider_smoke", "initial": "snapshot", "checkpoint": "./smoke_cdc.ckpt", "until_current": True}
        if engine.source_type != "postgres":
            cdc.pop("slot")
        cdc.update(engine.cdc_keys)
        which = {"table": tables[0]} if engine.source_type == "mssql" else {"tables": tables}
        exports = [
            {
                "name": "smoke_cdc",
                **which,
                "mode": "cdc",
                "format": "parquet",
                "cdc": cdc,
                "destination": destinations["smoke_cdc"],
            }
        ]
    config: dict = {"source": source, "exports": exports}
    if load:
        config["load"] = load
    return yaml.safe_dump(config, sort_keys=False, width=1000)


def container_of(url: str) -> str:
    """The one container that publishes the host port of `url`."""
    port = str(urllib.parse.urlparse(url).port)
    out = subprocess.run(
        ["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"], check=True, capture_output=True, text=True
    )
    names = out.stdout.split()
    if len(names) != 1:
        raise SystemExit(f"smoke: {len(names)} containers publish host port {port} of {url.split('@')[-1]}, expected one")
    return names[0]


def exprs_for(engine: Engine, schema: list[tuple[str, str]], key: str | None) -> list[tuple[str, str]]:
    """The (alias, SQL) fingerprint columns of the Parquet's schema in the engine's dialect, aliases as verify_export's."""
    quote = {"oracle": "{}", "mssql": "[{}]", "mysql": "`{}`", "postgres": '"{}"'}[engine.name]
    q = quote.format
    length = "LEN" if engine.name == "mssql" else "LENGTH"
    number = {"mssql": "DECIMAL(38,6)", "oracle": "NUMBER(38,6)", "mysql": "DECIMAL(38,6)", "postgres": "NUMERIC"}[engine.name]
    exprs = [("rows", "COUNT(*)")]
    if key:
        exprs.append((f"distinct_{key}", f"COUNT(DISTINCT {q(key)})"))
    for name, typ in schema:
        exprs.append((f"nn_{name}", f"COUNT({q(name)})"))
        if typ.upper().startswith(NUMERIC):
            exprs.append((f"sum_{name}", f"SUM(CAST({q(name)} AS {number}))"))
        elif typ.upper().startswith(TEXT):
            exprs.append((f"len_{name}", f"SUM({length}({q(name)}))"))
    return exprs


def run_native(engine: Engine, url: str, sql: str) -> list[str]:
    """The `|`-separated output lines of one SQL statement run inside the source's own container."""
    parts = urllib.parse.urlparse(url)
    user, password = urllib.parse.unquote(parts.username or ""), urllib.parse.unquote(parts.password or "")
    database = parts.path.lstrip("/")
    container = container_of(url)
    if engine.name == "postgres":
        argv = [
            "docker",
            "exec",
            "-i",
            "-e",
            f"PGPASSWORD={password}",
            container,
            "psql",
            "-U",
            user,
            "-d",
            database,
            "-tA",
            "-c",
            sql,
        ]
        stdin = None
    elif engine.name == "mysql":
        argv = [
            "docker",
            "exec",
            "-i",
            "-e",
            f"MYSQL_PWD={password}",
            container,
            "mysql",
            "-u",
            user,
            database,
            "-N",
            "-B",
            "-e",
            sql,
        ]
        stdin = None
    elif engine.name == "mssql":
        cmd = [
            "/opt/mssql-tools18/bin/sqlcmd",
            "-C",
            "-S",
            "localhost",
            "-U",
            user,
            "-d",
            database,
            "-h",
            "-1",
            "-W",
            "-s",
            "|",
            "-Q",
            f"SET NOCOUNT ON; {sql}",
        ]
        env = ["-e", f"SQLCMDPASSWORD={password}"]
        argv = ["docker", "exec", "-i", *env, container, *cmd]
        stdin = None
    else:
        script = f"SET HEADING OFF FEEDBACK OFF PAGESIZE 0 LINESIZE 32767 TRIMSPOOL ON COLSEP '|'\n{sql};\nEXIT\n"
        argv = ["docker", "exec", "-i", container, "sqlplus", "-s", "-L", f"{user}/{password}@//localhost/{database}"]
        stdin = script
    out = subprocess.run(argv, input=stdin, check=True, capture_output=True, text=True).stdout
    return [line.strip() for line in out.splitlines() if line.strip()]


def native_fingerprint(
    engine: Engine, url: str, query: str, schema: list[tuple[str, str]], key: str | None
) -> dict[str, float | None]:
    """The fingerprint of a SELECT computed by the source itself, one number per verify_export alias."""
    exprs = exprs_for(engine, schema, key)
    if engine.name == "mssql":
        cells = " + '|' + ".join(f"COALESCE(CAST({e} AS VARCHAR(60)), '')" for _, e in exprs)
    elif engine.name == "mysql":
        cells = "CONCAT_WS('|', " + ", ".join(f"IFNULL(CAST({e} AS CHAR), '')" for _, e in exprs) + ")"
    elif engine.name == "postgres":
        cells = " || '|' || ".join(f"COALESCE(({e})::text, '')" for _, e in exprs)
    else:
        cells = " || '|' || ".join(f"NVL(TO_CHAR({e}), '')" for _, e in exprs)
    sql = f"SELECT {cells} FROM ({query}) smoke_src"
    lines = run_native(engine, url, sql)
    cells = lines[-1].split("|")
    if len(cells) != len(exprs):
        raise SystemExit(f"smoke: {engine.name} returned {len(cells)} fingerprint cells for {len(exprs)} expressions: {lines}")
    return {alias: (float(c) if c else None) for (alias, _), c in zip(exprs, cells, strict=True)}


def run_mongo(url: str, script: str) -> str:
    """The output of one mongosh script run inside the source's own container."""
    parts = urllib.parse.urlparse(url)
    database = parts.path.lstrip("/") or "rivet"
    container = container_of(url)
    argv = ["docker", "exec", container, "mongosh", "--quiet", f"mongodb://127.0.0.1:27017/{database}", "--eval", script]
    return subprocess.run(argv, check=True, capture_output=True, text=True).stdout.strip()


def mongo_count(url: str, collection: str) -> int:
    """The number of documents of a collection."""
    return int(run_mongo(url, f"print(db.getCollection('{collection}').countDocuments({{}}))").splitlines()[-1])


def close(left: float | None, right: float | None) -> bool:
    """Whether two fingerprint cells are the same number to 1e-9 of their size."""
    if left is None or right is None:
        return left is right
    return abs(left - right) <= 1e-9 * max(1.0, abs(left), abs(right))


def prepare_cdc_source(engine: Engine, url: str) -> None:
    """Make the CDC source ready: SQL Server gets `users` with change capture on, loaded before capture so the snapshot alone carries it."""
    if engine.name != "mssql":
        return
    stand = Path(os.environ.get("RIVET_SRC") or Path(__file__).resolve().parents[2] / "rivet") / "seeds" / "mssql.sql"
    users = [b for b in stand.read_text().split("CREATE TABLE users (", 1)[1].split(");", 1)[:1]][0]
    n = MSSQL_CDC_ROWS
    steps = [
        "IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0 EXEC sys.sp_cdc_enable_db",
        "IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = 'dbo_users') EXEC sys.sp_cdc_disable_table @source_schema = 'dbo', @source_name = 'users', @capture_instance = 'dbo_users'",
        "IF OBJECT_ID('dbo.users') IS NOT NULL DROP TABLE dbo.users",
        f"CREATE TABLE users ({users})",
        (
            f"WITH n AS (SELECT 1 AS g UNION ALL SELECT g + 1 FROM n WHERE g < {n}) INSERT INTO dbo.users (name, email, age, balance, is_active, bio, created_at, updated_at) "
            "SELECT CONCAT('user', g), CONCAT('user', g, '@example.com'), 20 + g % 50, g / 4.0, g % 2, NULL, '2025-01-01', '2025-01-02' FROM n OPTION (MAXRECURSION 0)"
        ),
        "EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'users', @role_name = NULL, @capture_instance = 'dbo_users', @supports_net_changes = 0",
    ]
    for step in steps:
        run_native(engine, url, step)
