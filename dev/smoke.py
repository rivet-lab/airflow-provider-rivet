"""python dev/smoke.py [--state-dir DIR]: run the canonical smoke DAGs (examples/rivet_smoke.py) with dag.test() against the stand; with --clickhouse also extract to MinIO and load into ClickHouse; exit 0 only when both succeed and every table (its Parquet, or with --clickhouse its ClickHouse table) has the fingerprint of its source (rivet's dev/correctness/verify_export.py)."""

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


def load_verify_export():
    """rivet's verify_export module, from the checkout in RIVET_SRC (default ../rivet)."""
    root = Path(os.environ.get("RIVET_SRC") or EXAMPLE.parents[2] / "rivet")
    spec = importlib.util.spec_from_file_location("verify_export", root / VERIFY_EXPORT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def source_queries(dag_id: str, tables: list[str]) -> dict[str, str]:
    """The SELECT whose rows each table's Parquet must hold: the batch config's own query, `SELECT *` for the CDC baseline."""
    if dag_id == "rivet_smoke_cdc":
        return {t: f"SELECT * FROM {t}" for t in tables}
    exports = yaml.safe_load((EXAMPLE.parent / "configs" / "smoke_batch.yaml").read_text())["exports"]
    return {e["name"]: e["query"] for e in exports}


def fingerprint_diffs(
    dag_id: str, tables: list[str], parquet_of: Callable[[str, list[str]], str]
) -> dict[str, list[tuple[str, object, object]]]:
    """Per table, the fingerprint fields (field, source, export) where the source query and the Parquet `parquet_of(table, columns)` names differ."""
    import duckdb

    verify = load_verify_export()
    queries = source_queries(dag_id, tables)
    diffs: dict[str, list[tuple[str, object, object]]] = {}
    with duckdb.connect() as con:
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{os.environ[SOURCE_URL_ENV[dag_id]]}' AS src (TYPE postgres, READ_ONLY);")
        for table in tables:
            scan = f"postgres_query('src', '{queries[table].replace(chr(39), chr(39) * 2)}')"
            schema = [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()]
            exprs = verify.fingerprint_exprs(schema, KEY)
            src = verify.run_fp(con, exprs, scan)
            dst = verify.run_fp(con, exprs, f"read_parquet('{parquet_of(table, [name for name, _ in schema])}')")
            diffs[table] = [(a, src[a], dst[a]) for a, _ in exprs if src[a] != dst[a]]
    return diffs


def local_parquet(state_dir: Path, dag_id: str) -> Callable[[str, list[str]], str]:
    """The glob of the Parquet a DAG left under its state folder."""
    root = state_dir / dag_id.removeprefix("rivet_smoke_")
    return lambda table, columns: str(root / OUTPUTS[dag_id].format(table=table) / "**" / "*.parquet")


def clickhouse_parquet(dag_id: str, scratch: Path) -> Callable[[str, list[str]], str]:
    """The Parquet of a table read back from ClickHouse (its source's columns, the live rows of a CDC view)."""
    database = f"smoke_{dag_id.removeprefix('rivet_smoke_')}"

    def fetch(table: str, columns: list[str]) -> str:
        select = ", ".join(f"`{c}`" for c in columns)
        path = scratch / f"{database}_{table}.parquet"
        path.write_bytes(clickhouse(f"SELECT {select} FROM {database}.`{table}`{CH_VIEW_FILTER[dag_id]}", "Parquet"))
        return str(path)

    return fetch


def parquet_missing(state_dir: Path, dag_id: str, tables: list[str]) -> list[str]:
    """The tables of `dag_id` that have no Parquet file under its state folder."""
    root = state_dir / dag_id.removeprefix("rivet_smoke_")
    return [t for t in tables if not any(root.glob(OUTPUTS[dag_id].format(table=t) + "/**/*.parquet"))]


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


def main(argv: list[str] | None = None) -> int:
    """Run both DAGs and print one verdict line per DAG."""
    ap = argparse.ArgumentParser(prog="dev/smoke.py", description=__doc__.splitlines()[0])
    ap.add_argument("--state-dir", type=Path, default=None, help="default: a fresh temporary directory")
    ap.add_argument(
        "--clickhouse",
        action="store_true",
        help="extract to the stand's MinIO and load into its ClickHouse (needs RIVET_CLICKHOUSE_URL, RIVET_CLICKHOUSE_PASSWORD and RIVET_SMOKE_MINIO_ENDPOINT), then compare the ClickHouse tables with the source",
    )
    args = ap.parse_args(argv)
    state_dir = (args.state_dir or Path(tempfile.mkdtemp(prefix="rivet-smoke-"))).resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    for sub in ("batch", "cdc"):
        (state_dir / sub).mkdir(exist_ok=True)
    os.environ["RIVET_EXAMPLE_STATE_DIR"] = str(state_dir)
    venv_rivet = Path(sys.executable).parent / "rivet"
    if "RIVET_BIN" not in os.environ and venv_rivet.exists():
        os.environ["RIVET_BIN"] = str(venv_rivet)
    if args.clickhouse:
        unset = [name for name in REQUIRED_ENV if not os.environ.get(name)]
        if unset:
            ap.error(
                f"--clickhouse needs {', '.join(unset)} set explicitly: a port on this machine may be a tunnel to another host"
            )
        os.environ["RIVET_EXAMPLE_LOAD"] = "1"
        render_configs(state_dir, secrets.token_hex(4))
        os.environ.setdefault("RIVET_TEST_MINIO_AK", "minioadmin")
        os.environ.setdefault("RIVET_TEST_MINIO_SK", "minioadmin")
        prepare_stand(list(OUTPUTS))
    prepare_airflow(state_dir.parent / f"{state_dir.name}-airflow")
    spec = importlib.util.spec_from_file_location("rivet_smoke", EXAMPLE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    failed = 0
    for dag_id in OUTPUTS:
        dag = getattr(module, dag_id)
        run = dag.test()
        missing = [] if args.clickhouse else parquet_missing(state_dir, dag_id, module.TABLES)
        parquet_of = clickhouse_parquet(dag_id, state_dir) if args.clickhouse else local_parquet(state_dir, dag_id)
        diffs = {} if missing or run.state != "success" else fingerprint_diffs(dag_id, module.TABLES, parquet_of)
        differ = {t: d for t, d in diffs.items() if d}
        ok = run.state == "success" and not missing and not differ
        failed += not ok
        print(
            f"smoke {dag_id}: {'PASS' if ok else 'FAIL'} (run {run.state}, no Parquet for {missing or 'none'}, "
            f"fingerprint differs for {differ or 'none'})",
            flush=True,
        )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
