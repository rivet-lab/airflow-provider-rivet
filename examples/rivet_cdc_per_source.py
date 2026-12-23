"""Deprecated example: one MySQL CDC stream per source database, every DAG built from that source's own rivet config.

Deprecated: build these DAGs from one file with `build_dags_from_file` instead (examples/rivet_sources.yaml,
docs/dags-from-file.md#moving-from-build_cdc_dag); a source moved there keeps its DAG id, state folder and task ids.

The layout of docs/cron-to-airflow-cdc.md: for a source `<src>`, the config `<configs>/<src>.yaml` (one export with
`mode: cdc`), the state directory `<state root>/<src>`, the state database behind the Connection `rivet_state_<src>`,
the MySQL Connection `rivet_<src>`, and the DAG `rivet_<src>_cdc`. The export name and its tables are read from the
config, so the DAG captures what the config captures.

Set before the scheduler parses this file (the defaults are the recipe's paths in the official docker-compose image):
  RIVET_EXAMPLE_SOURCES      comma-separated source names, e.g. `shop,billing`
  RIVET_EXAMPLE_CONFIG_DIR   where `<src>.yaml` live (default /opt/airflow/dags/rivet)
  RIVET_EXAMPLE_STATE_ROOT   the parent of every state directory (default /opt/airflow/rivet-state)
"""

from __future__ import annotations

import os
import re
from datetime import datetime
from importlib.metadata import version
from pathlib import Path

import yaml

#: The oldest provider this file's imports exist in. Checked before them, so an older provider in the image fails the
#: parse with the version to install instead of an ImportError of a name it lacks.
NEEDS_PROVIDER = "0.4.0"
_have = version("airflow-provider-rivet")
if tuple(int(n) for n in re.findall(r"\d+", _have)[:3]) < tuple(int(n) for n in NEEDS_PROVIDER.split(".")):
    raise ImportError(
        f"{__file__} needs airflow-provider-rivet>={NEEDS_PROVIDER}, and this Airflow has {_have}: pip install "
        f"'airflow-provider-rivet>={NEEDS_PROVIDER}' in the image every Airflow service runs (scheduler, DAG processor, "
        "workers), then let the DAG processor parse this file again"
    )

from airflow_provider_rivet.dags import build_cdc_dag  # noqa: E402
from airflow_provider_rivet.exports import entries_of, mode_of, name_of, tables_of  # noqa: E402

SOURCES = [s.strip() for s in os.environ.get("RIVET_EXAMPLE_SOURCES", "").split(",") if s.strip()]
CONFIG_DIR = Path(os.environ.get("RIVET_EXAMPLE_CONFIG_DIR", "/opt/airflow/dags/rivet"))
STATE_ROOT = Path(os.environ.get("RIVET_EXAMPLE_STATE_ROOT", "/opt/airflow/rivet-state"))


def checked_sources(sources: list[str], config_dir: Path) -> list[str]:
    """The listed sources, refused when one is listed twice or has no `<src>.yaml` yet."""
    twice = sorted({s for s in sources if sources.count(s) > 1})
    if twice:
        raise ValueError(f"sources listed twice: {', '.join(twice)}; list each source once")
    missing = [s for s in sources if not (config_dir / f"{s}.yaml").is_file()]
    if missing:
        raise ValueError(
            f"no config for {', '.join(missing)} in {config_dir}: list only sources that have `<src>.yaml` "
            "(a source cron never ran gets one from `rivet init` first)"
        )
    return sources


def cdc_export(config: Path) -> dict:
    """The one `mode: cdc` export of a rivet config; its name and tables are read with `name_of` and `tables_of`."""
    exports = [e for e in entries_of(yaml.safe_load(config.read_text())) if mode_of(e) == "cdc"]
    if len(exports) != 1:
        raise ValueError(f"{config}: expected one export with `mode: cdc`, found {len(exports)}")
    return exports[0]


for src in checked_sources(SOURCES, CONFIG_DIR):
    config = CONFIG_DIR / f"{src}.yaml"
    export = cdc_export(config)
    globals()[f"rivet_{src}_cdc"] = build_cdc_dag(
        f"rivet_{src}_cdc",
        config=str(config),
        export=name_of(export),
        tables=tables_of(export),  # `tables:`, or the `table:` init writes for a stream of one table
        state_dir=str(STATE_ROOT / src),
        schedule="0 */2 * * *",
        start_date=datetime(2026, 10, 1),  # in the past: a future start_date gives runs with no tasks
        catchup=False,
        operator_kwargs={
            "env_from_connections": {"RIVET_STATE_URL": f"rivet_state_{src}", "RIVET_MYSQL_URL": f"rivet_{src}"},
            "cloud_credentials": ["gcp"],
        },
    )
