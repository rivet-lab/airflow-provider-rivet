"""python dev/smoke.py [--engines postgres,mysql,mssql,oracle,mongo] [--state-dir DIR]: run the canonical smoke DAGs (examples/rivet_smoke.py) with dag.test() against the stand; with --clickhouse also extract to MinIO and load into ClickHouse; exit 0 only when both succeed and every table (its Parquet, or with --clickhouse its ClickHouse table) has the fingerprint of its source (rivet's dev/correctness/verify_export.py)."""

from __future__ import annotations

import argparse
import base64
import importlib.util
import os
import secrets
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path

import yaml

_ENGINES = importlib.util.spec_from_file_location("smoke_engines", Path(__file__).resolve().with_name("smoke_engines.py"))
engines = importlib.util.module_from_spec(_ENGINES)
sys.modules["smoke_engines"] = engines
_ENGINES.loader.exec_module(engines)

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "rivet_smoke.py"
OUTPUTS = {"rivet_smoke_batch": "{table}", "rivet_smoke_cdc": "smoke_cdc/{table}"}
SOURCE_URL_ENV = {"rivet_smoke_batch": "RIVET_PG_URL", "rivet_smoke_cdc": "RIVET_PG_CDC_URL"}
VERIFY_EXPORT = Path("dev") / "correctness" / "verify_export.py"
KEY = "id"
CH_USER = "rivet"
REQUIRED_ENV = ("RIVET_CLICKHOUSE_URL", "RIVET_CLICKHOUSE_PASSWORD", "RIVET_SMOKE_MINIO_ENDPOINT")
BUCKET = "rivet-smoke"
CH_VIEW_FILTER = {"rivet_smoke_batch": "", "rivet_smoke_cdc": " WHERE NOT __is_deleted"}


def clickhouse(sql: str, fmt: str | None = None) -> bytes:
    """One statement over ClickHouse's HTTP interface, as the stand's `rivet` user; the response body."""
    url = os.environ["RIVET_CLICKHOUSE_URL"]
    body = (sql + (f" FORMAT {fmt}" if fmt else "")).encode()
    auth = base64.b64encode(f"{CH_USER}:{os.environ['RIVET_CLICKHOUSE_PASSWORD']}".encode()).decode()
    request = urllib.request.Request(url, data=body, headers={"Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(request, timeout=300) as response:
        return response.read()


def prepare_stand(dag_ids: list[str]) -> None:
    """A fresh ClickHouse database per DAG and the MinIO bucket the smoke extracts into."""
    for dag_id in dag_ids:
        database = f"smoke_{dag_id.removeprefix('rivet_smoke_')}"
        clickhouse(f"DROP DATABASE IF EXISTS {database}")
        clickhouse(f"CREATE DATABASE {database}")
    port = str(urllib.parse.urlparse(os.environ["RIVET_SMOKE_MINIO_ENDPOINT"]).port)
    filters = ["docker", "ps", "--filter", f"publish={port}", "--format", "{{.Names}}"]
    containers = subprocess.run(filters, check=True, capture_output=True, text=True).stdout.split()
    if len(containers) != 1:
        raise SystemExit(f"smoke: {len(containers)} containers publish host port {port}, expected the stand's MinIO alone")
    container = containers[0]
    alias = "mc alias set local http://127.0.0.1:9000 minioadmin minioadmin >/dev/null"
    subprocess.run(["docker", "exec", container, "sh", "-c", f"{alias} && mc mb --ignore-existing local/{BUCKET}"], check=True)


def render_configs(state_dir: Path, run: str) -> None:
    """Write copies of the `_ch` configs with their addresses spelled out, and point the example at them.

    rivet reads some config paths unresolved (`source_engine` in rivet-load), so a placeholder in an address would fail its loopback check.
    """
    values = {"RIVET_SMOKE_RUN": run, **{n: os.environ[n] for n in ("RIVET_SMOKE_MINIO_ENDPOINT", "RIVET_CLICKHOUSE_URL")}}
    target = state_dir / "configs"
    target.mkdir(exist_ok=True)
    for kind in ("batch", "cdc"):
        text = (EXAMPLE.parent / "configs" / f"smoke_{kind}_ch.yaml").read_text()
        for name, value in values.items():
            text = text.replace("${" + name + "}", value)
        if "${" in text:
            raise SystemExit(f"smoke: smoke_{kind}_ch.yaml has a placeholder the smoke does not fill")
        (target / f"smoke_{kind}_ch.yaml").write_text(text)
        os.environ[f"RIVET_EXAMPLE_SMOKE_{kind.upper()}_CONFIG"] = str(target / f"smoke_{kind}_ch.yaml")


def render_engine_configs(engine: str, state_dir: Path, run: str, clickhouse: bool) -> None:
    """Write the configs of a non-PostgreSQL engine into the state folder and point the example at them."""
    spec = engines.ENGINES[engine]
    target = state_dir / "configs"
    target.mkdir(exist_ok=True)
    minio = os.environ.get("RIVET_SMOKE_MINIO_ENDPOINT", "")
    for kind in ("batch", "cdc"):
        tables = engines.TABLES if kind == "batch" else list(spec.cdc_tables)
        names = tables if kind == "batch" else ["smoke_cdc"]
        if clickhouse:
            keys = {"access_key_env": "RIVET_TEST_MINIO_AK", "secret_key_env": "RIVET_TEST_MINIO_SK"}
            prefix = {n: f"{run}/{kind}/{n}/" for n in names}
            dest = {
                n: {"type": "s3", "bucket": BUCKET, "prefix": prefix[n], "region": "us-east-1", "endpoint": minio, **keys}
                for n in names
            }
            pk = ["_id"] if spec.collections else [engines.columns_of(spec, "users")[0]]
            load = {
                "target": "clickhouse",
                "url": os.environ["RIVET_CLICKHOUSE_URL"],
                "database": f"smoke_{kind}",
                "user": CH_USER,
                "password_env": "RIVET_CLICKHOUSE_PASSWORD",
                "named_collection": "rivet_stand_minio",
                "pk": pk,
            }
        else:
            dest = {n: {"type": "local", "path": f"./{n}/"} for n in names}
            load = None
        (target / f"smoke_{kind}.yaml").write_text(engines.render_config(spec, kind, dest, load, tables))
        os.environ[f"RIVET_EXAMPLE_SMOKE_{kind.upper()}_CONFIG"] = str(target / f"smoke_{kind}.yaml")


def load_verify_export():
    """rivet's verify_export module, from the checkout in RIVET_SRC (default ../rivet)."""
    root = Path(os.environ.get("RIVET_SRC") or EXAMPLE.parents[2] / "rivet")
    spec = importlib.util.spec_from_file_location("verify_export", root / VERIFY_EXPORT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def source_queries(dag_id: str, tables: list[str], engine: str = "postgres") -> dict[str, str]:
    """The SELECT whose rows each table's Parquet must hold: the batch config's own query, `SELECT *` for the PostgreSQL CDC baseline."""
    if engine != "postgres":
        queries = engines.batch_queries(engines.ENGINES[engine])
        return {t: queries[t] for t in tables}
    if dag_id == "rivet_smoke_cdc":
        return {t: f"SELECT * FROM {t}" for t in tables}
    exports = yaml.safe_load((EXAMPLE.parent / "configs" / "smoke_batch.yaml").read_text())["exports"]
    return {e["name"]: e["query"] for e in exports}


def attach_scanner(con, engine: str, url: str) -> str:
    """Attach the source through DuckDB's scanner of its engine; the name of the query function."""
    parts = urllib.parse.urlparse(url)
    if engine == "postgres":
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{url}' AS src (TYPE postgres, READ_ONLY);")
        return "postgres_query"
    con.execute("INSTALL mysql; LOAD mysql;")
    dsn = f"host={parts.hostname} port={parts.port} user={urllib.parse.unquote(parts.username)} password={urllib.parse.unquote(parts.password)} database={parts.path.lstrip('/')}"
    con.execute(f"ATTACH '{dsn}' AS src (TYPE mysql, READ_ONLY);")
    return "mysql_query"


def exact_sums(exprs: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """The fingerprint expressions with each numeric sum taken in DECIMAL(38,6), so the order the rows are added in cannot move it."""
    return [(a, f'CAST(sum(try_cast("{a[4:]}" AS DECIMAL(38,6))) AS DOUBLE)' if a.startswith("sum_") else e) for a, e in exprs]


def fingerprint_diffs(
    dag_id: str, tables: list[str], parquet_of: Callable[[str, list[str]], str], engine: str = "postgres"
) -> dict[str, list[tuple[str, object, object]]]:
    """Per table, the fingerprint fields (field, source, export) where the source query and the Parquet `parquet_of(table, columns)` names differ."""
    import duckdb

    verify = load_verify_export()
    spec = engines.ENGINES[engine]
    kind = "cdc" if dag_id == "rivet_smoke_cdc" else "batch"
    url = os.environ[SOURCE_URL_ENV[dag_id]] if engine == "postgres" else engines.source_url(spec, kind)
    queries = source_queries(dag_id, tables, engine)
    diffs: dict[str, list[tuple[str, object, object]]] = {}
    with duckdb.connect() as con:
        try:
            func = attach_scanner(con, engine, url) if spec.scanner else None
        except duckdb.IOException:
            print(
                f"smoke: DuckDB's {engine} extension cannot be installed here; the source fingerprint runs in the source's container",
                flush=True,
            )
            func = None
        for table in tables:
            if spec.collections:
                exprs = engines.mongo_exprs(table)
                src = engines.mongo_fingerprint(url, table)
                dst = verify.run_fp(con, exprs, f"read_parquet('{parquet_of(table, ['_id', 'document'])}')")
                diffs[table] = [
                    (a, src[a], dst[a]) for a, _ in exprs if not engines.close(src[a], None if dst[a] is None else float(dst[a]))
                ]
                continue
            if func:
                scan = f"{func}('src', '{queries[table].replace(chr(39), chr(39) * 2)}')"
                schema = [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()]
                exprs = exact_sums(verify.fingerprint_exprs(schema, KEY))
                src = verify.run_fp(con, exprs, scan)
                path = parquet_of(table, [name for name, _ in schema])
            else:
                columns = engines.columns_of(spec, table)
                path = parquet_of(table, columns)
                described = con.execute(f"DESCRIBE SELECT {', '.join(columns)} FROM read_parquet('{path}')").fetchall()
                schema = [(r[0], r[1]) for r in described]
                exprs = exact_sums(verify.fingerprint_exprs(schema, KEY))
                src = engines.native_fingerprint(spec, url, queries[table], schema, KEY)
            dst = verify.run_fp(con, exprs, f"read_parquet('{path}')")
            same = (
                (lambda a, b: a == b)
                if func
                else (lambda a, b: engines.close(None if a is None else float(a), None if b is None else float(b)))
            )
            diffs[table] = [(a, src[a], dst[a]) for a, _ in exprs if not same(src[a], dst[a])]
    return diffs


def output_of(dag_id: str, table: str, engine: str = "postgres") -> str:
    """The folder under the state folder a table's Parquet lands in: SQL Server's one-table stream has no folder per table."""
    flat = engine == "mssql" and dag_id == "rivet_smoke_cdc"
    return "smoke_cdc" if flat else OUTPUTS[dag_id].format(table=table)


def local_parquet(state_dir: Path, dag_id: str, engine: str = "postgres") -> Callable[[str, list[str]], str]:
    """The glob of the Parquet a DAG left under its state folder."""
    root = state_dir / dag_id.removeprefix("rivet_smoke_")
    return lambda table, columns: str(root / output_of(dag_id, table, engine) / "**" / "*.parquet")


def clickhouse_parquet(dag_id: str, scratch: Path) -> Callable[[str, list[str]], str]:
    """The Parquet of a table read back from ClickHouse (its source's columns, the live rows of a CDC view)."""
    database = f"smoke_{dag_id.removeprefix('rivet_smoke_')}"

    def fetch(table: str, columns: list[str]) -> str:
        select = ", ".join(f"`{c}`" for c in columns)
        path = scratch / f"{database}_{table}.parquet"
        path.write_bytes(clickhouse(f"SELECT {select} FROM {database}.`{table}`{CH_VIEW_FILTER[dag_id]}", "Parquet"))
        return str(path)

    return fetch


def parquet_missing(state_dir: Path, dag_id: str, tables: list[str], engine: str = "postgres") -> list[str]:
    """The tables of `dag_id` that have no Parquet file under its state folder."""
    root = state_dir / dag_id.removeprefix("rivet_smoke_")
    return [t for t in tables if not any(root.glob(output_of(dag_id, t, engine) + "/**/*.parquet"))]


def prepare_airflow(home: Path) -> None:
    """Point Airflow at a throwaway home whose dags folder holds the smoke file, migrate its database and serialize the DAGs."""
    dags = home / "dags"
    dags.mkdir(parents=True, exist_ok=True)
    (dags / "rivet_smoke.py").write_text(
        f'"""airflow dag: the canonical smoke file."""\nimport runpy\nglobals().update(runpy.run_path({str(EXAMPLE)!r}))\n'
    )
    os.environ.update(AIRFLOW_HOME=str(home), AIRFLOW__CORE__DAGS_FOLDER=str(dags), AIRFLOW__CORE__LOAD_EXAMPLES="False")
    for command in (["db", "migrate"], ["dags", "reserialize"]):
        subprocess.run([sys.executable, "-m", "airflow", *command], check=True, env=os.environ.copy())


def verdict_text(state: str, missing: list[str], differ: dict) -> str:
    """The verdict line's text: only the checks that ran are named, and a check that did not run says why."""
    if state != "success":
        return f"run {state}: the tables were not compared"
    if missing:
        return f"run {state}, no Parquet for {missing}: the tables were not compared"
    if differ:
        return f"run {state}, fingerprint differs for {differ}"
    return f"run {state}, every table has the fingerprint of its source"


def run_dag(module, dag_id: str, state_dir: Path, args: argparse.Namespace, engine: str) -> tuple[bool, str]:
    """Run one DAG of an engine and compare its tables with the source; whether it passed and the text of the verdict."""
    dag = getattr(module, dag_id)
    tables = module.CDC_TABLES if dag_id == "rivet_smoke_cdc" else module.TABLES
    result = dag.test()
    missing = [] if args.clickhouse else parquet_missing(state_dir, dag_id, tables, engine)
    parquet_of = clickhouse_parquet(dag_id, state_dir) if args.clickhouse else local_parquet(state_dir, dag_id, engine)
    diffs = {} if missing or result.state != "success" else fingerprint_diffs(dag_id, tables, parquet_of, engine)
    differ = {t: d for t, d in diffs.items() if d}
    ok = result.state == "success" and not missing and not differ
    return ok, verdict_text(result.state, missing, differ)


def run_engine(engine: str, args: argparse.Namespace, ap: argparse.ArgumentParser, state_dir: Path) -> int:
    """Run the DAGs of one engine against its stand and print one verdict line per DAG; the number that failed."""
    spec = engines.ENGINES[engine]
    label = "" if engine == "postgres" else f"{engine} "
    state_dir.mkdir(parents=True, exist_ok=True)
    for sub in ("batch", "cdc"):
        (state_dir / sub).mkdir(exist_ok=True)
    os.environ["RIVET_EXAMPLE_STATE_DIR"] = str(state_dir)
    venv_rivet = Path(sys.executable).parent / "rivet"
    if "RIVET_BIN" not in os.environ and venv_rivet.exists():
        os.environ["RIVET_BIN"] = str(venv_rivet)
    run = secrets.token_hex(4)
    if args.clickhouse:
        unset = [name for name in REQUIRED_ENV if not os.environ.get(name)]
        if unset:
            ap.error(
                f"--clickhouse needs {', '.join(unset)} set explicitly: a port on this machine may be a tunnel to another host"
            )
        os.environ["RIVET_EXAMPLE_LOAD"] = "1"
        os.environ.setdefault("RIVET_TEST_MINIO_AK", "minioadmin")
        os.environ.setdefault("RIVET_TEST_MINIO_SK", "minioadmin")
    if args.clickhouse and engine != "postgres":
        engines.require_rivet(spec, os.environ.get("RIVET_BIN", "rivet"))
    if engine == "postgres":
        if args.clickhouse:
            render_configs(state_dir, run)
    else:
        os.environ["RIVET_EXAMPLE_BATCH_URL_ENV"] = "RIVET_SMOKE_BATCH_URL"
        os.environ["RIVET_EXAMPLE_CDC_URL_ENV"] = "RIVET_SMOKE_CDC_URL"
        os.environ["RIVET_SMOKE_BATCH_URL"] = engines.source_url(spec, "batch")
        os.environ["RIVET_EXAMPLE_CDC_TABLES"] = ",".join(spec.cdc_tables)
        if not spec.cdc_skip:
            os.environ["RIVET_SMOKE_CDC_URL"] = engines.source_url(spec, "cdc")
            engines.prepare_cdc_source(spec, os.environ["RIVET_SMOKE_CDC_URL"])
        render_engine_configs(engine, state_dir, run, args.clickhouse)
    if args.clickhouse:
        prepare_stand(list(OUTPUTS))
    prepare_airflow(state_dir.parent / f"{state_dir.name}-airflow")
    spec_ = importlib.util.spec_from_file_location("rivet_smoke", EXAMPLE)
    module = importlib.util.module_from_spec(spec_)
    spec_.loader.exec_module(module)
    failed = 0
    for dag_id in OUTPUTS:
        if engine != "postgres" and spec.cdc_skip and dag_id == "rivet_smoke_cdc":
            print(f"smoke {label}{dag_id}: SKIP ({spec.cdc_skip})", flush=True)
            continue
        try:
            ok, text = run_dag(module, dag_id, state_dir, args, engine)
        except (Exception, SystemExit) as error:
            ok, text = False, f"{type(error).__name__}: {str(error)[:600]}"
        failed += not ok
        print(f"smoke {label}{dag_id}: {'PASS' if ok else 'FAIL'} ({text})", flush=True)
    return failed


def main(argv: list[str] | None = None) -> int:
    """Run both DAGs for each engine and print one verdict line per DAG."""
    ap = argparse.ArgumentParser(prog="dev/smoke.py", description=__doc__.splitlines()[0])
    ap.add_argument("--state-dir", type=Path, default=None, help="default: a fresh temporary directory")
    ap.add_argument(
        "--engines",
        default="postgres",
        help=f"comma list of {', '.join(engines.ENGINES)}; each engine runs in its own process, against the stand's default ports or RIVET_SMOKE_<ENGINE>_<BATCH|CDC>_URL",
    )
    ap.add_argument(
        "--clickhouse",
        action="store_true",
        help="extract to the stand's MinIO and load into its ClickHouse (needs RIVET_CLICKHOUSE_URL, RIVET_CLICKHOUSE_PASSWORD and RIVET_SMOKE_MINIO_ENDPOINT), then compare the ClickHouse tables with the source",
    )
    args = ap.parse_args(argv)
    names = engines.parse_engines(args.engines)
    state_dir = (args.state_dir or Path(tempfile.mkdtemp(prefix="rivet-smoke-"))).resolve()
    if len(names) == 1:
        try:
            return 1 if run_engine(names[0], args, ap, state_dir) else 0
        except (Exception, SystemExit) as error:
            if isinstance(error, SystemExit) and error.code in (0, 2):
                raise
            print(f"smoke {names[0]}: FAIL ({type(error).__name__}: {str(error)[:600]})", flush=True)
            return 1
    failed = 0
    for name in names:
        child = [sys.executable, str(Path(__file__).resolve()), "--engines", name, "--state-dir", str(state_dir / name)]
        failed += subprocess.run([*child, *(["--clickhouse"] if args.clickhouse else [])]).returncode != 0
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
