"""python dev/smoke.py [--state-dir DIR]: run the canonical smoke DAGs (examples/rivet_smoke.py) with dag.test() against the stand; exit 0 only when both succeed and every table's Parquet has the fingerprint of its source (rivet's dev/correctness/verify_export.py)."""

from __future__ import annotations

import argparse
import importlib.util
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "rivet_smoke.py"
OUTPUTS = {"rivet_smoke_batch": "{table}", "rivet_smoke_cdc": "smoke_cdc/{table}"}
SOURCE_URL_ENV = {"rivet_smoke_batch": "RIVET_PG_URL", "rivet_smoke_cdc": "RIVET_PG_CDC_URL"}
VERIFY_EXPORT = Path("dev") / "correctness" / "verify_export.py"
KEY = "id"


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


def fingerprint_diffs(state_dir: Path, dag_id: str, tables: list[str]) -> dict[str, list[tuple[str, object, object]]]:
    """Per table, the fingerprint fields (field, source, export) where the source query and the Parquet differ."""
    import duckdb

    verify = load_verify_export()
    root = state_dir / dag_id.removeprefix("rivet_smoke_")
    queries = source_queries(dag_id, tables)
    diffs: dict[str, list[tuple[str, object, object]]] = {}
    with duckdb.connect() as con:
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{os.environ[SOURCE_URL_ENV[dag_id]]}' AS src (TYPE postgres, READ_ONLY);")
        for table in tables:
            scan = f"postgres_query('src', '{queries[table].replace(chr(39), chr(39) * 2)}')"
            schema = [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()]
            exprs = verify.fingerprint_exprs(schema, KEY)
            glob = root / OUTPUTS[dag_id].format(table=table) / "**" / "*.parquet"
            src = verify.run_fp(con, exprs, scan)
            dst = verify.run_fp(con, exprs, f"read_parquet('{glob}')")
            diffs[table] = [(a, src[a], dst[a]) for a, _ in exprs if src[a] != dst[a]]
    return diffs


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
    args = ap.parse_args(argv)
    state_dir = (args.state_dir or Path(tempfile.mkdtemp(prefix="rivet-smoke-"))).resolve()
    state_dir.mkdir(parents=True, exist_ok=True)
    for sub in ("batch", "cdc"):
        (state_dir / sub).mkdir(exist_ok=True)
    os.environ["RIVET_EXAMPLE_STATE_DIR"] = str(state_dir)
    prepare_airflow(state_dir.parent / f"{state_dir.name}-airflow")
    spec = importlib.util.spec_from_file_location("rivet_smoke", EXAMPLE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    failed = 0
    for dag_id in OUTPUTS:
        dag = getattr(module, dag_id)
        run = dag.test()
        missing = parquet_missing(state_dir, dag_id, module.TABLES)
        diffs = {} if missing or run.state != "success" else fingerprint_diffs(state_dir, dag_id, module.TABLES)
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
