"""Destination legs: the postgres scenario extracted to an S3 bucket (MinIO in the stack) and, from the same kind of
S3-staged export, loaded and compacted into the stack's ClickHouse. Every rivet config is the one `rivet init` writes
(`--s3-bucket --s3-region`, with `--clickhouse-*` for the load half), used as written; the S3 credential and the
MinIO endpoint reach rivet only through an Airflow `aws` Connection (`connections=[...]`).

Oracles: the Parquet in MinIO read by DuckDB's httpfs (a client rivet does not use) and compared with the source as
the local-Parquet oracles do; ClickHouse read back over HTTP as JSON and compared value by value; a bucket that does
not exist is a coded refusal Airflow does not retry.

init names each CDC config's replication slot after its `-o` file (rivet #639), so the extract-only half (its Parquet
stays to be read) and the load half (`cleanup_source: true`: its staged parts are deleted once loaded) read one postgres
server, `gate-source`, each config written to a file of its own name. After the cycles, one more config grades what
`cleanup_source` deletes and keeps (gate/cleanup.py), over a database of its own on that server.
"""

from __future__ import annotations

import base64
import json
import re
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from . import cleanup, cycle_effect, dagspec, oracle, warehouse
from .stand import rivet_version, state_db

NAME = "s3"
REGION = "us-east-1"
#: MinIO's root user: the `aws` Connection's login (a name, not a secret: only the password is masked and random).
MINIO_USER = "afgate-minio"
MINIO_ENDPOINT = "http://gate-minio:9000"
TABLES = {
    "gate_customers": ["id", "name", "tier", "updated_at"],
    "gate_orders": ["id", "customer_id", "amount", "status", "updated_at"],
}
#: The refusal a write into a bucket that does not exist must end in (rivet's src/error.rs), and how long it may take:
#: a persistent 404 read as transient is retried for minutes (rivet #606, Azurite's `keep-alive: timeout=5`).
MISSING_BUCKET_CODE = "RIVET_DEST_CONTAINER_NOT_FOUND"
MISSING_BUCKET_SECONDS = 120
#: rivet declares the code an `environment` error: exit "2 if transient, else 1" (src/error.rs); a missing bucket is not
#: transient, so 1 (2 would be retried by Airflow).
MISSING_BUCKET_EXIT = 1
SERVICES = """\
  gate-minio:
    # Chainguard's build: `minio/minio` (Docker Hub) and `quay.io/minio/minio` answer "unauthorized" since 2026-09.
    image: cgr.dev/chainguard/minio:latest
    command: ["server", "/data"]
    environment: {{ MINIO_ROOT_USER: afgate-minio, MINIO_ROOT_PASSWORD: {minio} }}
    ports: ["127.0.0.1::9000"]
"""


@dataclass(frozen=True)
class Config:
    """One config `rivet init` writes for the leg."""

    kind: str
    mode: str  # init's --mode
    service: str  # the postgres server it reads
    url_env: str
    source_conn: str
    bucket: str
    clickhouse_db: str = ""  # with a ClickHouse `load:` block (the load half)
    database: str = "rivet"  # the database init and the DAGs read on `service`

    @property
    def dag(self) -> str:
        return f"gate_s3_{self.kind}"


CONFIGS = {
    c.kind: c
    for c in (
        Config("batch", "incremental", "gate-source", "RIVET_GATE_SOURCE_URL", "rivet_gate_source", "gate-s3-batch"),
        Config("cdc", "cdc", "gate-source", "RIVET_GATE_SOURCE_URL", "rivet_gate_source", "gate-s3-cdc"),
        Config(
            "ch_batch", "incremental", "gate-source", "RIVET_GATE_SOURCE_URL", "rivet_gate_source", "gate-s3-ch-batch",
            "gate_s3_batch",
        ),
        Config("ch_cdc", "cdc", "gate-source", "RIVET_GATE_SOURCE_URL", "rivet_gate_source", "gate-s3-ch-cdc", "gate_s3_cdc"),
        # The bucket is never made: the run must stop on a coded refusal, once.
        Config("missing", "incremental", "gate-source", "RIVET_GATE_SOURCE_URL", "rivet_gate_source", "gate-s3-missing"),
        # `cleanup_source` (gate/cleanup.py): a database of its own, so its extra changes and held run touch no cycle.
        Config(
            cleanup.KIND, "incremental", "gate-source", "RIVET_GATE_CLEANUP_SOURCE_URL", "rivet_gate_s3_cleanup_source",
            "gate-s3-cleanup", "gate_s3_cleanup", cleanup.DATABASE,
        ),
    )
}  # fmt: skip
#: The configs whose DAGs run in every cycle (the missing-bucket and cleanup DAGs run after the cycles, on their own).
CYCLED = ("batch", "cdc", "ch_batch", "ch_cdc")


def config_path(kind: str) -> str:
    """Where init writes a config, in the stack: a file named after its kind, since init names a CDC config's slot,
    checkpoint and destination after the `-o` file's stem (rivet #639, #664)."""
    return f"/opt/rivet/configs/s3_{kind}/s3_{kind}.yaml"


def cdc_root(text: str) -> str:
    """The prefix a CDC config's `cdc/<table>/` parts sit under: its stream's destination prefix without the trailing
    `cdc/` (init writes `<stem>/`)."""
    doc = yaml.safe_load(text) or {}
    prefixes = [str((e.get("destination") or {}).get("prefix") or "") for e in doc.get("exports") or [] if e.get("mode") == "cdc"]
    if len(prefixes) != 1 or not prefixes[0].endswith("cdc/"):
        raise ValueError(f"a CDC config's stream prefixes {prefixes}: expected one ending in `cdc/`")
    return prefixes[0].removesuffix("cdc/")


def init_argv(cfg: Config, out: str) -> list[str]:
    """`rivet init` for one config of the leg, over the scenario's tables."""
    argv = [
        "rivet", "init", "--source-env", cfg.url_env, "--tls", "disable", "--mode", cfg.mode,
        "--s3-bucket", cfg.bucket, "--s3-region", REGION,
    ]  # fmt: skip
    if cfg.clickhouse_db:
        argv += ["--clickhouse-url", "http://gate-clickhouse:8123", "--clickhouse-database", cfg.clickhouse_db,
                 "--clickhouse-user", "loader"]  # fmt: skip
    return [*argv, "--include", *TABLES, "-o", out]


PLAINTEXT_KEY_FROM = (0, 33, 0)
HTTP_LOAD_URL = re.compile(r"^(?P<indent>[ \t]*)url: http://\S+[ \t]*$", re.M)


def knows_plaintext(shown: str) -> bool:
    """Whether `rivet --version` output names a rivet that has `load.allow_plaintext` (0.33.0 on; 0.32.2 refuses the key)."""
    return tuple(int(n) for n in rivet_version(shown).split(".")) >= PLAINTEXT_KEY_FROM


def with_plaintext(text: str) -> str:
    """init's config with `allow_plaintext: true` under each plain-http ClickHouse `url:` of its `load:` block: rivet 0.33
    and later refuses http to the stack's `gate-clickhouse` (not loopback) otherwise, and `rivet init` does not write it."""
    return HTTP_LOAD_URL.sub(lambda m: f"{m.group(0)}\n{m.group('indent')}allow_plaintext: true", text)


def check_shape(kind: str, shape: Mapping[str, Any]) -> list[str]:
    """What is wrong with the exports init wrote for a config: a batch config is one export per scenario table; a CDC
    config is one stream over both tables beside a recipe per table; no config holds anything else."""
    tables = sorted(TABLES)
    problems = []
    if sorted(shape["exports"]) != tables:
        problems.append(f"{kind}: batch exports {shape['exports']}, expected {tables}")
    streams = shape["streams"]
    if CONFIGS[kind].mode == "cdc":
        if len(streams) != 1 or sorted(streams[0]["tables"]) != tables:
            problems.append(f"{kind}: streams {streams}, expected one over {tables}")
    elif streams:
        problems.append(f"{kind}: streams {streams} in a batch config")
    if shape["extra"]:
        problems.append(f"{kind}: other exports {shape['extra']}")
    return problems


# --- Oracles --------------------------------------------------------------------------------------------------------


def table_parts(files: Sequence[str], root: str, table: str) -> dict[str, list[str]]:
    """A config's Parquet parts of one table by role: `batch` (an export's `exports/<table>/`), `snapshot` (a stream's
    baseline, `cdc/<table>/snapshot/`), `changes` (the rest of `cdc/<table>/`)."""
    out: dict[str, list[str]] = {"batch": [], "snapshot": [], "changes": []}
    for f in sorted(files):
        key = f.removeprefix(root)
        if key.startswith(f"exports/{table}/"):
            out["batch"].append(f)
        elif key.startswith(f"cdc/{table}/"):
            out["snapshot" if "/snapshot/" in key else "changes"].append(f)
    return out


def missing_bucket(states: Mapping[str, Mapping[str, Any]], payloads: Mapping[str, Any], seconds: float) -> list[str]:
    """A run into a bucket that does not exist stops on rivet's coded error (not transient), at once, not retried.

    `states`: the run's rivet task instances by task id; `payloads`: their XCom return values (None when absent)."""
    failed = {t: i for t, i in states.items() if i.get("state") == "failed"}
    if not failed:
        return [f"no task failed: {sorted((t, i.get('state')) for t, i in states.items())}"]
    problems = []
    for task, inst in sorted(failed.items()):
        tries = inst.get("try_number")
        if tries != 1:
            problems.append(f"{task}: try {tries}, a refusal is never retried by Airflow")
        start, end = inst.get("start_date"), inst.get("end_date")
        took = (_instant(end) - _instant(start)).total_seconds() if start and end else None
        if took is None or took > seconds:
            problems.append(f"{task}: took {took} s, more than {seconds} s (a persistent 404 retried as transient?)")
        payload = payloads.get(task) or {}
        error = payload.get("error") or {}
        wrong = payload.get("decision") != "fail" or error.get("code") != MISSING_BUCKET_CODE
        if wrong or payload.get("exit_status") != MISSING_BUCKET_EXIT:
            problems.append(
                f"{task}: decision {payload.get('decision')!r}, code {error.get('code')!r}, exit {payload.get('exit_status')!r}; "
                f"expected 'fail', {MISSING_BUCKET_CODE!r}, {MISSING_BUCKET_EXIT}"
            )
    other = sorted(t for t, i in states.items() if i.get("state") not in ("failed", "upstream_failed", "skipped"))
    if other:
        problems.append(f"tasks that did not stop: {other}")
    return problems


def ch_exec(port: int, password: str, sql: str) -> None:
    """A statement that changes ClickHouse, over HTTP POST (a GET is read-only)."""
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/",
        data=sql.encode(),
        method="POST",
        headers={"Authorization": "Basic " + base64.b64encode(f"loader:{password}".encode()).decode()},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            r.read()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"clickhouse {exc.code}: {exc.read().decode(errors='replace').strip()[:500]}") from None


def _instant(value: Any) -> datetime:
    stamp = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)


# --- The leg ---------------------------------------------------------------------------------------------------------


class S3Leg:
    """The S3 destination leg of one stack (`cleanup_only`, the `s3-cleanup` leg: no cycles and no missing-bucket run, only
    the `cleanup_source` cells of gate/cleanup.py): MinIO in the stack, init's configs, their DAGs, and
    their oracles. Nothing leaves the stack: `down -v` removes MinIO and its buckets, and gate-source with the cleanup database."""

    name = NAME
    service_yaml = SERVICES
    configs = tuple(CONFIGS)

    def __init__(self, cleanup_only: bool = False) -> None:
        self.cleanup_only = cleanup_only
        self.dags = [] if cleanup_only else [CONFIGS[k].dag for k in CYCLED]
        #: The DAGs that run once after the cycles.
        self.probe_dags = [*([] if cleanup_only else [CONFIGS["missing"].dag, ASSET_CONSUMER]), *cleanup.dags(list(TABLES))]
        self.columns = TABLES
        self.cleanup_bucket = CONFIGS[cleanup.KIND].bucket
        self.cleanup_db = CONFIGS[cleanup.KIND].clickhouse_db
        self.cleanup_service = CONFIGS[cleanup.KIND].service
        self.cleanup_state_db = state_db(NAME, cleanup.KIND)
        self.cleanup_source_dsn = ""
        self.ch_exec = ch_exec
        self.tasks: dict[str, list[str]] = {}
        self.may_skip: dict[str, tuple[str, ...]] = {}
        self.shape: dict[str, dict[str, Any]] = {}
        #: The DAG ids each config's spec made.
        self.kind_dags: dict[str, list[str]] = {}
        self.minio_port = 0
        # What the earlier cycles left: every part, the batch high-water, each cycle's new change parts.
        self.files_before: dict[str, set[str]] = {k: set() for k in ("batch", "cdc")}
        self.high_water: dict[str, Any] = {}
        self.history: list[list[str]] = []

    def connections(self, secrets: Any) -> dict[str, dict[str, Any]]:
        """The S3 Connection (MinIO's endpoint in its extra), ClickHouse's, and the cleanup config's source database."""
        return {
            "rivet_gate_s3": {
                "conn_type": "aws",
                "login": MINIO_USER,
                "password": secrets.minio,
                "extra": {"region_name": REGION, "endpoint_url": MINIO_ENDPOINT},
            },
            "rivet_gate_s3_clickhouse": {
                "conn_type": "clickhouse",
                "host": "gate-clickhouse",
                "port": 8123,
                "login": "loader",
                "password": secrets.clickhouse,
            },
            "rivet_gate_s3_cleanup_source": {
                "conn_type": "postgres",
                "host": "gate-source",
                "port": 5432,
                "login": "rivet",
                "password": secrets.source,
                "schema": cleanup.DATABASE,
            },
        }

    # --- setup ---

    def mc(self, stand: Any, *args: str, check: bool = True) -> Any:
        """MinIO's own client inside its container; the root login reaches it as MC_HOST_gate, never on an argv."""
        env = {"MC_HOST_gate": f"http://{MINIO_USER}:{stand.secrets.minio}@localhost:9000"}
        return stand.compose("exec", "-T", "-e", "MC_HOST_gate", "gate-minio", "mc", *args, extra_env=env, check=check)

    def wait_ready(self, stand: Any, timeout: float = 300) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if self.mc(stand, "ls", "gate", check=False).returncode == 0:
                return
            if time.monotonic() > deadline:
                raise TimeoutError(f"MinIO not ready after {timeout:.0f} s")
            time.sleep(3)

    def prepare(self, stand: Any, seed: str) -> None:
        """Seed the cleanup config's database, make the buckets (not the missing one), the ClickHouse databases and the states;
        `rivet init` writes every config inside the stack's network."""
        from .sources import read_config

        self.wait_ready(stand)
        self.minio_port = stand.host_port("gate-minio", 9000)
        self.cleanup_source_dsn = stand.source_dsn.replace("dbname=rivet ", f"dbname={cleanup.DATABASE} ")
        problems: list[str] = []
        specs: list[dict[str, Any]] = []
        shown = stand.compose("exec", "-T", "airflow-worker", "rivet", "--version").stdout
        plain = knows_plaintext(shown)
        for kind, cfg in CONFIGS.items():
            if cfg.database != "rivet":
                stand.psql(cfg.service, "rivet", f"CREATE DATABASE {cfg.database};")
                stand.psql(cfg.service, cfg.database, seed)
            if kind != "missing":
                self.mc(stand, "mb", f"gate/{cfg.bucket}")
            if cfg.clickhouse_db:
                ch_exec(stand.clickhouse_port, stand.secrets.clickhouse, f"CREATE DATABASE IF NOT EXISTS {cfg.clickhouse_db}")
            stand.psql("gate-state", "rivet_state", f"CREATE DATABASE {state_db(NAME, kind)};")
            (stand.rivet_dir / "state" / f"s3_{kind}").mkdir(parents=True, exist_ok=True)
            host = stand.rivet_dir / "configs" / f"s3_{kind}"
            host.mkdir(parents=True, exist_ok=True)
            out = config_path(kind)
            password = stand.secrets.source
            stand.compose(
                "exec", "-T", "-e", cfg.url_env, "-e", "RIVET_STATE_URL", "airflow-worker", *init_argv(cfg, out),
                extra_env={
                    cfg.url_env: f"postgresql://rivet:{password}@{cfg.service}:5432/{cfg.database}",
                    "RIVET_STATE_URL": stand.state_url(state_db(NAME, kind)),
                },
            )  # fmt: skip
            left = sorted(p.name for p in host.glob(".rivet_state.db*"))
            if left:
                raise RuntimeError(f"init left {left} beside {host} although RIVET_STATE_URL named the PostgreSQL state")
            text = (host / Path(out).name).read_text()
            if plain and cfg.clickhouse_db:
                text = with_plaintext(text)
                (host / Path(out).name).write_text(text)
            print(
                f"INIT s3 {kind} config{' (allow_plaintext added)' if plain and cfg.clickhouse_db else ''}:\n{text}", flush=True
            )
            shape = read_config(text, list(TABLES))
            problems += check_shape(kind, shape)
            self.shape[kind] = {**shape, **({"cdc_root": cdc_root(text)} if cfg.mode == "cdc" else {})}
            specs += self.specs(kind, shape, out)
        if problems:
            raise ValueError("; ".join(problems))
        if not self.cleanup_only:
            uri = cleanup.asset_uri(CONFIGS["ch_cdc"].clickhouse_db, ASSET_TABLE)
            specs.append(dagspec.consumer(ASSET_CONSUMER, uri=uri, tags=["rivet", "gate", "destination", "s3"]))
        graded = {spec["dag_id"]: spec for spec in specs if spec["dag_id"] in {d for k in CYCLED for d in self.kind_dags[k]}}
        for dag_id, spec in graded.items():
            self.tasks[dag_id] = dagspec.task_ids(spec)
            # A compaction with nothing to merge skips (ClickHouse keeps a change log behind a view).
            self.may_skip[dag_id] = ("compact.",)
        self.dags = [] if self.cleanup_only else [d for k in CYCLED for d in self.kind_dags[k]]
        dagspec.write(stand.rivet_dir, NAME, specs)

    def specs(self, kind: str, shape: dict[str, Any], config: str) -> list[dict[str, Any]]:
        """The DAGs of one config: what the DAG file builds, and what the gate grades. A CDC config gets a DAG per
        stream (the first keeps the config's id, the rest are suffixed with the stream's name), not the first stream's only."""
        cfg = CONFIGS[kind]
        operator_kwargs = {
            "env_from_connections": {cfg.url_env: cfg.source_conn, "RIVET_STATE_URL": f"rivet_gate_state_{NAME}_{kind}"},
            "connections": ["rivet_gate_s3"] + (["rivet_gate_s3_clickhouse"] if cfg.clickhouse_db else []),
        }
        common = {
            "config": config,
            "state_dir": f"/opt/rivet/state/s3_{kind}",
            "operator_kwargs": operator_kwargs,
            "tags": ["rivet", "gate", "destination", "s3"],
        }
        load = bool(cfg.clickhouse_db)
        if kind == cleanup.KIND:
            out = cleanup.specs(exports=shape["exports"], database=cfg.clickhouse_db, **common)
        elif shape["streams"]:
            out = [
                dagspec.cdc(
                    cfg.dag if i == 0 else f"{cfg.dag}_{stream['name']}",
                    export=stream["name"], tables=stream["tables"], load=load, compact=load, assets=load, **common,
                )
                for i, stream in enumerate(shape["streams"])
            ]  # fmt: skip
        else:
            out = [
                dagspec.batch(
                    cfg.dag,
                    exports=shape["exports"],
                    load=load,
                    compact_exports=shape["exports"] if load else [],
                    assets=load,
                    **common,
                )
            ]
        self.kind_dags[kind] = [spec["dag_id"] for spec in out]
        return out

    # --- reads ---

    def duck(self, stand: Any) -> Any:
        """DuckDB with `src` (the postgres scanner on gate-source) and httpfs pointed at MinIO."""
        con = oracle.connect(stand.source_dsn)
        con.execute("INSTALL httpfs; LOAD httpfs")
        con.execute(
            "CREATE SECRET gate_minio (TYPE s3, KEY_ID ?, SECRET ?, REGION ?, ENDPOINT ?, URL_STYLE 'path', USE_SSL false)",
            [MINIO_USER, stand.secrets.minio, REGION, f"127.0.0.1:{self.minio_port}"],
        )
        return con

    def parts(self, con: Any, bucket: str) -> set[str]:
        """Every Parquet object of a bucket, as `s3://bucket/key`."""
        return {r[0] for r in con.execute(f"SELECT file FROM glob('{self.root(bucket)}**/*.parquet')").fetchall()}

    def root(self, bucket: str) -> str:
        """Where DuckDB reads a bucket (the unit tests point it at a folder)."""
        return f"s3://{bucket}/"

    def source_rows(self, dsn: str) -> dict[str, list[dict[str, Any]]]:
        return oracle.postgres_rows(dsn, TABLES)

    def stored_cursors(self, stand: Any) -> dict[str, str]:
        text = stand.psql(
            "gate-state", state_db(NAME, "batch"), "SELECT export_name, coalesce(last_cursor_value, '') FROM export_state"
        )
        return dict(line.split("|", 1) for line in text.splitlines() if "|" in line)

    def read_clickhouse(self, stand: Any, db: str, table: str) -> list[dict[str, Any]]:
        return warehouse._ch(stand.clickhouse_port, stand.secrets.clickhouse, f"SELECT * FROM `{db}`.`{table}`")

    # --- grading ---

    def grade(self, stand: Any, v: Any, name: str, run_id: str) -> None:
        """The extract-only half: the Parquet in MinIO, and the load half: ClickHouse, each against gate-source."""
        con = v.guard(f"{name}/s3/duckdb", self.duck, stand)
        if con is not None:
            try:
                self.grade_parquet(stand, v, name, run_id, con)
            finally:
                con.close()
        self.grade_clickhouse(stand, v, name)
        self.grade_assets(stand, v, name, run_id)

    def grade_assets(self, stand: Any, v: Any, name: str, run_id: str) -> None:
        """Each loaded table's `assets` task of the ClickHouse DAGs: a success when the cycle put rows in the table (the first
        load and the delta), a skip when it changed nothing (idle) - the skip is what raises no asset event."""
        wanted = "success" if name != "idle" else "skipped"
        for kind in ("ch_batch", "ch_cdc"):
            dag = CONFIGS[kind].dag if kind == "ch_batch" else self.kind_dags[kind][0]
            tasks = v.guard(f"{name}/s3/assets/{kind}/tasks", stand.tasks, dag, run_id)
            for table in TABLES:
                got = ((tasks or {}).get(f"assets.{table}") or {}).get("state")
                v.grade(
                    f"{name}/s3/assets/{kind.removeprefix('ch_')}/{table}",
                    [] if got == wanted else [f"assets.{table} is {got}, expected {wanted}"],
                    ok=wanted,
                )

    def assets_probe(self, stand: Any, v: Any) -> None:
        """After the cycles: the DAG that waits for the CDC stream's `gate_customers` asset ran once for the first load and
        once for the delta, and not for the idle cycle."""
        cell = "s3/assets/cdc/consumer-runs-once-per-change"
        runs = lambda: len(stand.runs(ASSET_CONSUMER))  # noqa: E731
        deadline = time.monotonic() + ASSET_WAIT
        while runs() < CHANGED_CYCLES and time.monotonic() < deadline:
            time.sleep(3)
        time.sleep(ASSET_QUIET)
        found = runs()
        v.grade(
            cell, [] if found == CHANGED_CYCLES else [f"{found} consumer run(s), expected {CHANGED_CYCLES}"], ok=f"{found} runs"
        )

    def grade_parquet(self, stand: Any, v: Any, name: str, run_id: str, con: Any) -> None:
        after = {k: v.guard(f"{name}/s3/{k}/listing", self.parts, con, CONFIGS[k].bucket) for k in ("batch", "cdc")}
        print(f"INVENTORY {name} s3 " + json.dumps({k: sorted(p or []) for k, p in after.items()}), flush=True)
        if after["batch"] is not None:
            cursors = v.guard(f"{name}/s3/batch/stored-cursors", self.stored_cursors, stand)
            bucket = self.root(CONFIGS["batch"].bucket)
            new = after["batch"] - self.files_before["batch"]
            for table, cols in TABLES.items():
                cell, src = f"{name}/s3/batch/{table}", f"src.public.{table}"
                mine = table_parts(new, bucket, table)["batch"]
                every = table_parts(after["batch"], bucket, table)["batch"]
                v.check(
                    cell + "/delta-values", oracle.batch_delta, con, mine, src, cols, "updated_at", self.high_water.get(table),
                    ok=f"{oracle.rows_in(con, mine)} row(s) in {len(mine)} part(s)",
                )  # fmt: skip
                deleted = cycle_effect.kept_by_batch(name, table)
                v.check(cell + "/latest-equals-source", oracle.batch_latest, con, every, src, cols, "id", "updated_at", deleted)
                xcom = v.guard(cell + "/xcom-rows", stand.xcom, CONFIGS["batch"].dag, run_id, f"apply.{table}")
                if xcom is not None:
                    reported = sum(u.get("rows") or 0 for u in xcom["units"])
                    v.check(cell + "/xcom-rows", oracle.same_count, reported, oracle.rows_in(con, mine), cell)
                if cursors is not None:
                    top = con.execute(f"SELECT max(updated_at) FROM {src}").fetchone()[0]
                    v.check(cell + "/stored-cursor", oracle.stored_cursor, cursors.get(table) or None, top, cell)
            self.files_before["batch"] = after["batch"]
            self.high_water = {t: con.execute(f"SELECT max(updated_at) FROM src.public.{t}").fetchone()[0] for t in TABLES}
        if after["cdc"] is not None:
            ops = cycle_effect.ops(name)
            bucket = self.root(CONFIGS["cdc"].bucket) + self.shape["cdc"]["cdc_root"]
            new = after["cdc"] - self.files_before["cdc"]
            changes_new = sorted(f for t in TABLES for f in table_parts(new, bucket, t)["changes"])
            self.history.append(changes_new)
            for table, cols in TABLES.items():
                cell = f"{name}/s3/cdc/{table}"
                stream_new = table_parts(new, bucket, table)["changes"]
                v.check(cell + "/operations", oracle.cdc_ops, con, stream_new, ops[table], cell)
                snapshot = table_parts(after["cdc"], bucket, table)["snapshot"]
                stream = [table_parts(run, bucket, table)["changes"] for run in self.history]
                v.check(
                    cell + "/replay-equals-source", oracle.cdc_replay, con, snapshot, stream, f"src.public.{table}", cols, "id",
                    ok=f"snapshot {len(snapshot)} part(s), {sum(map(len, stream))} change part(s)",
                )  # fmt: skip
            xcom = v.guard(f"{name}/s3/cdc/xcom-rows", stand.xcom, CONFIGS["cdc"].dag, run_id, "run")
            if xcom is not None:
                reported = sum(u.get("rows") or 0 for u in xcom["units"])
                v.check(f"{name}/s3/cdc/xcom-rows", oracle.same_count, reported, oracle.rows_in(con, sorted(new)), "s3 cdc")
            self.files_before["cdc"] = after["cdc"]

    def grade_clickhouse(self, stand: Any, v: Any, name: str) -> None:
        source = v.guard(f"{name}/s3/clickhouse/source", self.source_rows, stand.source_dsn)
        if source is None:
            return
        for kind in ("ch_batch", "ch_cdc"):
            db, flagged = CONFIGS[kind].clickhouse_db, kind == "ch_cdc"
            for table, cols in TABLES.items():
                deleted = 0 if flagged else cycle_effect.kept_by_batch(name, table)
                v.check(
                    f"{name}/s3/clickhouse/{kind.removeprefix('ch_')}/{table}/current-equals-source",
                    lambda db=db, t=table, c=cols, d=deleted, f=flagged: warehouse.current_state(
                        self.read_clickhouse(stand, db, t), source[t], c, "id", d, f"clickhouse {db}.{t}", flagged=f
                    ),
                    ok=f"{len(source[table])} row(s)",
                )

    def missing_bucket_probe(self, stand: Any, v: Any, wait_runs: Any) -> None:
        """The missing-bucket DAG runs once: its rivet task must stop on the coded refusal, at once, with no retry."""
        dag, run_id = CONFIGS["missing"].dag, "gate_s3_missing_bucket"
        stand.trigger(dag, run_id)
        state = wait_runs(stand, [dag], run_id).get(dag)
        tasks = {t: i for t, i in stand.tasks(dag, run_id).items() if t.startswith(("apply.", "plan"))}
        payloads = {}
        for task, inst in tasks.items():
            if inst.get("state") == "failed":
                try:
                    payloads[task] = stand.xcom(dag, run_id, task)
                except Exception as exc:  # no XCom: the cell says which task and why
                    payloads[task] = {"error": {"code": f"no XCom: {type(exc).__name__}"}}
        print(
            f"MISSING-BUCKET run {state}: "
            + json.dumps({t: {k: i.get(k) for k in ("state", "try_number", "start_date", "end_date")} for t, i in tasks.items()}),
            flush=True,
        )
        problems = missing_bucket(tasks, payloads, MISSING_BUCKET_SECONDS)
        if state != "failed":
            problems.insert(0, f"run {state}, expected failed")
        v.grade("s3/missing-bucket/coded-final-stop", problems, ok=f"{MISSING_BUCKET_CODE}, exit {MISSING_BUCKET_EXIT}, one try")

    def cleanup_probe(self, stand: Any, v: Any, wait_runs: Any) -> None:
        """The three `cleanup_source` guarantees (gate/cleanup.py), on init's own config, after the cycles."""
        cleanup.Phase(self, stand, v, wait_runs, list(TABLES)).play()


CLEANUP_ONLY = "s3-cleanup"
ASSET_CONSUMER = "gate_s3_assets_cdc_consumer"
ASSET_TABLE = "gate_customers"
ASSET_WAIT = 240
ASSET_QUIET = 45
CHANGED_CYCLES = 2


def legs(names: Sequence[str]) -> list[S3Leg]:
    return [S3Leg(cleanup_only=n == CLEANUP_ONLY) for n in names if n in (NAME, CLEANUP_ONLY)]


DESTINATIONS = (NAME, CLEANUP_ONLY)
