"""python dev/smoke.py [--state-dir DIR]: run the canonical smoke DAGs (examples/rivet_smoke.py) with dag.test() against the stand; exit 0 only when both succeed and every table has Parquet."""

from __future__ import annotations

import argparse
import importlib.util
import os
import subprocess
import sys
import tempfile
from pathlib import Path

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "rivet_smoke.py"
OUTPUTS = {"rivet_smoke_batch": "{table}", "rivet_smoke_cdc": "smoke_cdc/{table}"}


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
        ok = run.state == "success" and not missing
        failed += not ok
        print(f"smoke {dag_id}: {'PASS' if ok else 'FAIL'} (run {run.state}, no Parquet for {missing or 'none'})", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
