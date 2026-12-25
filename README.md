# airflow-provider-rivet

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rivet-lab/airflow-provider-rivet/airflow-v0.1.0/docs/assets/provider-flow-dark.svg">
    <img src="https://raw.githubusercontent.com/rivet-lab/airflow-provider-rivet/airflow-v0.1.0/docs/assets/provider-flow.svg" alt="Apache Airflow runs rivet as tasks: PostgreSQL, MySQL, SQL Server, MongoDB and Oracle → rivet → S3, GCS, Azure Blob or local disk → BigQuery, Snowflake or ClickHouse" width="900">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/rivet-lab/airflow-provider-rivet/blob/main/airflow_provider_rivet/__init__.py"><img src="https://img.shields.io/badge/version-0.4.0%20alpha-orange" alt="version"></a>
  <a href="https://github.com/rivet-lab/airflow-provider-rivet/blob/main/pyproject.toml"><img src="https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue" alt="python"></a>
  <a href="https://github.com/rivet-lab/airflow-provider-rivet/blob/main/pyproject.toml"><img src="https://img.shields.io/badge/airflow-2.10%2B%20%7C%203.x-017CEE" alt="airflow"></a>
  <a href="https://github.com/rivet-lab/airflow-provider-rivet/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/rivet-lab/airflow-provider-rivet/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/rivet-lab/airflow-provider-rivet/blob/main/LICENSE"><img src="https://img.shields.io/github/license/rivet-lab/airflow-provider-rivet" alt="license"></a>
</p>

Read straight from your production database, with no replica, and land typed Parquet. rivet is built for the main
backend databases (PostgreSQL, MySQL, SQL Server, Oracle, MongoDB), not for a long list of sources:

- **Gentle on a source that has no replica.** Each export has a tuning profile (`fast`, `balanced`, `safe`) that sets
  batch size, pauses and timeouts on the source session, and `rivet check` reports a verdict before the first run.
- **Types arrive as native as the format allows.** In our PostgreSQL test `uuid` and `json` came out as Parquet `UUID`
  and `JSON`, arrays as lists and decimals with their precision, and a declared type that does not match the column is
  refused, not written as `NULL` ([measurements](docs/comparison.md#types)).
- **Small footprint.** One binary; state in SQLite or PostgreSQL, and a bucket or a directory for the files. No telemetry: rivet's code has no
  usage reporting or update check, and connects only to the source, destinations, warehouses, secret manager and
  notification webhook you configure (as of rivet 0.34.0).

This repository is the Apache Airflow part: operators and DAG builders that run the [rivet](https://github.com/rivet-lab/rivet)
binary on the worker as a subprocess and turn its result into Airflow's: retry or stop, which
unit failed, and what to do about it. The contract it implements is
[ADR-0039](https://github.com/rivet-lab/rivet/blob/main/docs/adr/0039-scheduler-contract.md).

rivet itself (sources, destinations, warehouses, CDC, configs): **<https://github.com/rivet-lab/rivet>**.
How it compares with dlt and ingestr on PostgreSQL, with a script that reproduces every number, and where it is
slower or heavier: [Comparison](docs/comparison.md).

## Try it in a minute, no Docker

This runs rivet alone, without Airflow, on a table of yours and reads the result with DuckDB, which here only reads
the Parquet files rivet wrote (there is no DuckDB destination). It needs Python 3.8+ and a PostgreSQL or MySQL
database you can read; `orders` is a placeholder for one of your tables.

```bash
pip install rivet-cli duckdb
export DATABASE_URL='postgresql://user:password@db-host:5432/app'   # or mysql://user:password@db-host:3306/app
rivet init --source-env DATABASE_URL --table orders -o rivet.yaml
rivet run -c rivet.yaml --validate
python -c "import duckdb; duckdb.sql(\"select * from read_parquet('output/orders/*.parquet') limit 5\").show()"
```

`rivet init` reads the table's columns from the live database and writes `rivet.yaml`; `rivet run` writes Parquet to
`./output/orders/` and reads every file back to check its row count. On a 500-row table both commands finish in well
under a second. rivet only reads from the source.

**If `rivet run` refuses a `numeric` column.** A PostgreSQL `numeric` declared without precision, such as
`amount numeric`, makes `rivet init` write `amount: decimal(38,18)` under `columns:`, and `rivet run` then stops with
`RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH` ([rivet#1840](https://github.com/rivet-lab/rivet/issues/1840), open). Delete
that entry from `rivet.yaml` (the `amount: decimal(38,18)` line and its `# REVIEW` comment, and the `columns:` key above
them if nothing else is under it) and run again:
the column arrives as a string with every digit kept.

The same `rivet.yaml` is what the Airflow operators below run, so the next step is to put it in a DAG.

## Start here

One command brings up Airflow with rivet and this provider, demo MySQL and PostgreSQL, a bucket (MinIO) and a
warehouse (ClickHouse): four CDC and batch pipelines that land their tables in minutes. It needs Docker with Compose v2
and about 6 GB of memory for Docker, and no account anywhere.

```bash
git clone --depth 1 https://github.com/rivet-lab/airflow-provider-rivet.git
cd airflow-provider-rivet/quickstart/airflow-3.3        # or airflow-2.10
docker compose up -d --build --wait                     # UI: http://localhost:18080, airflow / airflow
```

The four `rivet_*` DAGs start by themselves: the UI shows no DAG for the first seconds, then four that turn green
within a minute or two. `airflow-init` and `minio-bucket` show `Exited (0)` in `docker compose ps`: they are one-off
setup jobs, that is normal. Each pipeline lands the tables `customers` and `orders` (1,000 and 5,000 rows):

| DAG | Table in ClickHouse | Count it |
|---|---|---|
| `rivet_mysql_cdc` | `mysql_cdc.orders` | `SELECT count() FROM mysql_cdc.orders WHERE NOT __is_deleted` |
| `rivet_postgres_cdc` | `postgres_cdc.orders` | `SELECT count() FROM postgres_cdc.orders WHERE NOT __is_deleted` |
| `rivet_mysql_batch` | `mysql_batch.orders` | `SELECT count() FROM mysql_batch.orders` |
| `rivet_postgres_batch` | `postgres_batch.orders` | `SELECT count() FROM postgres_batch.orders` |

```bash
docker compose exec -T clickhouse clickhouse-client --user loader --password rivet_clickhouse_demo \
  -q "SELECT count() FROM mysql_cdc.orders WHERE NOT __is_deleted"      # 5000
```

Batch tables take no `FINAL` (ClickHouse answers `ILLEGAL_FINAL`). Compare with the source, without opening the
containers' environment:

```bash
docker compose exec -T mysql mysql -uroot -proot_demo shop -e "SELECT count(*) FROM orders"
docker compose exec -T source-postgres psql -U postgres -d shop -tc "SELECT count(*) FROM orders"
```

The UI shows your local time; ClickHouse and the task logs are in UTC. `docker compose down` stops the stack and keeps
its data; `docker compose down -v` also removes every volume (databases, bucket, warehouse, state, logs).

The guide, with the changes to the sources and the second run: [Quickstart](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/quickstart.md).
The image installs the provider release from PyPI; to install it from the checkout instead, set `RIVET_PROVIDER=local`.

Then, by what you want next:

| I want | Go to |
|---|---|
| my own MySQL or PostgreSQL database in that stack | [Add your own database](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/your-database.md), with the [command builder](https://rivet-lab.github.io/airflow-provider-rivet/your-database.html) |
| every source of a deployment as a DAG from one YAML file | [DAGs from one file](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/dags-from-file.md) |
| a CDC stream that cron runs today moved to Airflow, with no new baseline | [Recipe: CDC from cron to Airflow](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/cron-to-airflow-cdc.md) |
| the operators in the Airflow I already run | [Into your own Airflow](#into-your-own-airflow), below |

## How it works

- **A task runs the rivet binary on the worker**, as a subprocess with a minimal environment; no
  rivet code runs inside Airflow.
- **Plan, then apply.** `RivetApplyOperator` seals a plan (`rivet plan`) and applies it
  (`rivet apply`); a retry replays the same sealed plan, a cleared task plans again. `load` and
  `compact` tasks follow per table.
- **rivet's exit becomes Airflow's decision**: success, a retry for what may pass by itself, a
  final stop for a refusal. The code, class and action go to XCom and to a short block in the
  task log; rivet's raw output stays in files.
- **DAG builders** make the whole batch DAG (plan, apply, load, compact, in waves) or the CDC DAG
  (one bounded drain, then load and compact per table) from a config.
- **State** lives in a declared directory on the worker (`state_dir`, SQLite) or in PostgreSQL
  (`RIVET_STATE_URL`); the operator refuses a missing or mismatched one instead of starting from
  empty state.
- **Credentials come from Airflow Connections** (databases, storage, warehouses), resolved inside
  the task; nothing secret is in argv, XCom or the task log.

Status: alpha. It is versioned independently of the binary and checks
the binary's version at run time (minimum **rivet 0.32.2**, **0.33.0** for Secret Manager; the checks run on 0.34.0; a lower one is refused with both
versions in the message). Supported: Airflow 2.10+ and 3.x, Python 3.11+ (Airflow 2.10 runs on 3.11 and 3.12 only).

## Install

```bash
AIRFLOW_VERSION=3.3.2 PYTHON_VERSION=3.12
pip install "apache-airflow==${AIRFLOW_VERSION}" airflow-provider-rivet \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
# or airflow-provider-rivet[slack]; in an existing Airflow environment, name only airflow-provider-rivet
```

Install it with Airflow's own constraints file, as above, so it does not move
Airflow's pins. It depends on [`rivet-cli`](https://pypi.org/project/rivet-cli/), which installs the
rivet binary (wheels for Linux glibc 2.28+ x86_64/aarch64 and macOS), so the official Airflow images
need nothing else:

```dockerfile
FROM apache/airflow:3.3.2
RUN pip install --no-cache-dir airflow-provider-rivet
```

The operators run `rivet` from the worker's `PATH`, else the binary `rivet-cli` installed into
Airflow's environment (`bin/rivet` of its virtualenv). To run another build, pass `rivet_bin="/abs/path/rivet"` (for example one
copied from the `ghcr.io/rivet-lab/rivet` image).

**Versions.** Install one provider version in every Airflow service (scheduler, DAG processor, workers): a DAG file
written for a newer provider fails its parse with an `ImportError` of the name it lacks. The quickstart DAG file and
`examples/rivet_cdc_per_source.py` check the installed provider first (`NEEDS_PROVIDER`) and say which version to
install; copy that check into your own DAG files. When the installed `rivet-cli` is older than this provider needs,
the DAG builders log it once at parse time, and each task is refused before rivet starts
(`RIVET_AIRFLOW_BINARY_TOO_OLD`).

## Into your own Airflow

A daily PostgreSQL → Parquet DAG on one worker, with SQLite state. Run the commands on the worker
(or in the image) where Airflow runs.

1. **Generate the config** from the live database with `rivet init` (the `rivet` that `rivet-cli`
   installed; 0.32.2 or newer for `RIVET_STATE_URL=sqlite:`), and keep its state in the directory
   the DAG will use. The directory must exist, on persistent storage, at the same path on every
   worker:

   ```bash
   mkdir -p /var/lib/rivet/postgres
   export RIVET_PG_URL='postgresql://user:password@db-host:5432/app'
   RIVET_STATE_URL=sqlite:/var/lib/rivet/postgres/.rivet_state.db \
     rivet init --source-env RIVET_PG_URL --include 'users' 'orders' -o /opt/pipelines/postgres.yaml
   ```

   `RIVET_PG_URL` is needed here only: the DAG builds it from the Connection of step 2.
   Review the file: one export per table, `mode`, `destination`. Without `RIVET_STATE_URL`, init
   leaves `.rivet_state.db` beside the config and the operator refuses to start from another one
   (`RIVET_AIRFLOW_STATE_BESIDE_CONFIG`).
2. **Add the Connection** the task builds `RIVET_PG_URL` from (type `postgres`; `generic` is
   refused):

   ```bash
   airflow connections add rivet_postgres --conn-uri 'postgres://user:password@db-host:5432/app'
   ```
3. **Write the DAG.** The builders default to `schedule=None` (manual runs); pass your own:

   ```python
   from datetime import datetime

   from airflow_provider_rivet.dags import build_batch_dag

   dag = build_batch_dag(
       "rivet_postgres",
       config="/opt/pipelines/postgres.yaml",
       state_dir="/var/lib/rivet/postgres",
       exports=["users", "orders"],
       load=False,  # no warehouse yet: True adds load tasks, which need a `load:` block
       schedule="@daily",
       start_date=datetime(2026, 10, 1),
       catchup=False,
       operator_kwargs={"env_from_connections": {"RIVET_PG_URL": "rivet_postgres"}},
   )
   ```
4. **Trigger it.** On a fresh install run `airflow db migrate` first, then
   `airflow dags test rivet_postgres` runs the whole DAG once in the terminal (or `airflow standalone`
   and trigger it in the UI). Each task logs one line, e.g.
   `rivet apply users → OK: 300 rows, 1 file in 0.3 s (run users_20261020T165708.134_54927)`.
   The Parquet lands in the config's `destination`; a relative `path` such as init's
   `./output/users/` is resolved by rivet against the directory of the config it reads, which under
   the operator is `state_dir`: `/var/lib/rivet/postgres/output/users/`. Write an absolute path to
   put it elsewhere.

If the worker has an older `rivet` on its `PATH`, the operator refuses it with both versions
(`RIVET_AIRFLOW_BINARY_TOO_OLD`); remove it or pass `rivet_bin=`. Several workers, Kubernetes pods
or a shared state: see [State](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/state.md).

## Documentation

The same pages, with the command builder: https://rivet-lab.github.io/airflow-provider-rivet/

| Topic | |
|---|---|
| [Comparison with dlt and ingestr](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/comparison.md) | speed, load on the source and types on PostgreSQL, reproducible with `bench/bench.py`, and where rivet is not ahead |
| [Quickstart](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/quickstart.md) | Docker Compose with Airflow 2.10 or 3.3, demo MySQL and PostgreSQL, MinIO and ClickHouse: CDC and batch pipelines in minutes, then your own database ([command builder](https://rivet-lab.github.io/airflow-provider-rivet/your-database.html)) |
| [Add your own database](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/your-database.md) | the commands that add your MySQL or PostgreSQL database as a pipeline of the quickstart stack; with the form that writes them on the [docs site](https://rivet-lab.github.io/airflow-provider-rivet/your-database.html) |
| [Operators](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/operators.md) | each operator, its parameters, the XCom value, reading the task log |
| [DAG builders](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/dag-builders.md) | `build_batch_dag`, `build_cdc_dag`: tasks, waves, trigger rules, the `watcher` |
| [DAGs from one file](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/dags-from-file.md) | `build_dags_from_file`: every source from one YAML file (`state_connection`, a PostgreSQL Connection, is required for batch too), the drift check, moving from `build_cdc_dag` |
| [Retries](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/retries.md) | exit status → success, retry or stop; the crashed budget; a retry of an apply that succeeded |
| [A column added in the source](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/schema-changes.md) | what a CDC stream does on ADD COLUMN, per engine; what was run and what was read |
| [State](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/state.md) | state by deployment, the local worker setup guide, moving to PostgreSQL |
| [State on PostgreSQL in one step](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/state-postgres.md) | the compose service, the `rivet_state` Connection, which databases are created for you |
| [Recipe: CDC from cron to Airflow](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/cron-to-airflow-cdc.md) | a MySQL CDC stream run by cron moved to a DAG with PostgreSQL state, one stream per source, no new baseline |
| [Connections and secrets](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/connections-and-secrets.md) | the subprocess environment, database / storage / warehouse Connections, where to keep them |
| [Slack alerts](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/slack.md) | the failure callback and its setup guide |
| [Capabilities](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/capabilities.md) | what works with today's rivet and what waits for a newer one |
| [Overlap and known limits](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/limits.md) | locks between runs of one export; what the package cannot see |
| [Development](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/docs/development.md) | tests, mutation testing, the live gate |
| [Changelog](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/CHANGELOG.md) | |
