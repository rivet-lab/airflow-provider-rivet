# Changelog

All notable changes to `airflow-provider-rivet`. The package is versioned independently of the
rivet binary; its release tags will use the prefix `airflow-v`.

## Unreleased

## 0.5.0 (2027-01-01)

### Upgrade notes

- **rivet 0.35.0 (2027-01-01) is the binary this release was run with**; the package still starts with rivet 0.32.2 and later, and a fresh `pip install` of the provider pulls the newest `rivet-cli`. What 0.35.0 changes for a task (its own notes list the rest):
  - **Upgrade every worker of one state database to 0.35.0 at the same time.** Its first command, `rivet state chunks` of the progress heartbeat included, moves the state from v39 to v43 and writes a copy (`.rivet_state.db.v39.<UTC>.bak`, or the PostgreSQL schema `rivet_state_backup_v39`); rivet 0.34.0 then stops with `RIVET_STATE_SCHEMA_NEWER` (exit 5, no retry). The way back needs that copy (rivet's `docs/reference/state.md`, "Rolling back an upgrade"). Run live: the upgrade on a PostgreSQL state and a live CDC stream, and the refused rollback.
  - **A new PostgreSQL CDC slot is read through a publication.** A login with `REPLICATION` and `SELECT` only stops its first run with `RIVET_SOURCE_CDC_PREREQUISITE`; give it `CREATE` on the database and ownership of the captured tables, or let their owner run `CREATE PUBLICATION <slot> FOR TABLE ONLY <tables>` once. Slots already in use keep their plugin. The preflight checks this (below), and so the new MySQL grant `PROCESS`; SQL Server and Oracle have their own new grants in rivet's notes, which the preflight does not read.
  - **Two configs on one slot:** the second reader takes the changes, and the first stops with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5: one attempt, no retry); give every config its own `slot:`.
  - **Large CDC transactions are spooled to disk** beside the checkpoint, else under `.rivet/spill` in the config's directory; on a pod, leave room on the pod's disk. `RIVET_CDC_SPILL_DIR` and `RIVET_CDC_MAX_TX_*` set in the worker or pod environment do not reach rivet unless you name them in `env_passthrough` (the task passes only its allow-list). Run live on a pod with rivet 0.35.0: one PostgreSQL transaction of about 1M changes at default settings, into ClickHouse and into BigQuery, the table equal to the source also after the pod was killed in the middle of the spill; the spill peaked at 0.76 to 1.1 GB on the pod's own disk. With a read-only config directory rivet warns and keeps the transaction in memory up to its caps.
- Nothing else needs a migration from 0.4.0: no task id, lock file, config key or Connection changes. Install one provider version in every Airflow service, as before.
- A CDC DAG on `KubernetesPodOperator`/KubernetesExecutor pods is no longer refused (`RIVET_AIRFLOW_CDC_ON_POD` is gone). Code or alerts that matched that code will not see it again. Only PostgreSQL keeps its position outside the pod (the replication slot): for MySQL, SQL Server, MongoDB and Oracle give the pod a persistent volume with `state_dir` on it, or the next run in a new pod stops with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (MySQL, checked live); the task log warns at the start.
- **Several workers and PostgreSQL CDC: remove `cdc.checkpoint` from the config.** `rivet init` writes it; it is a file on one worker's disk, and after the stream has run on another worker the run fails with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5, no change lost). The preflight warns about it (see Changed); a stream that already ran carries on from the replication slot once the line is gone, on every worker's config at the same time.
- `requires-python` is now `>=3.11` (it was `>=3.12`): a wider range, nothing to change.

### Added

- **Airflow assets after the load.** `add_assets(dag)` (and `assets: true` in a sources file) adds an `assets.<table>` task after each table's load and compaction that updates the asset `rivet://<target>/<container>/<table>` (a `Dataset` on Airflow 2.10) only when rows reached the table: a load with nothing new, a failed or refused run and Parquet that was only written raise no event. Schedule a dbt DAG on it. See `docs/dag-builders.md`. Off unless asked for.
- A task whose `env_from_connections` names a state `database` creates it when its `state_dir` has no marker yet (the first task there), so a hand-written DAG starts on PostgreSQL state as `init` already did for the builders; a directory a task has run in never gets a new database (a missing one means lost state). The preflight task's state database check passes in a new directory, where it asked for a manual `CREATE DATABASE` once the config existed.
- `quickstart/rivet-state/docker-compose.yaml`: rivet's PostgreSQL state as one compose service for an Airflow you already run, and `docs/state-postgres.md`: the service, the `rivet_state` Connection, and which databases the builders create themselves.

### Changed

- **A PostgreSQL CDC checkpoint file is warned about when tasks may run on several workers.** `rivet init` writes `cdc.checkpoint`, a file on one worker's disk, while the replication slot already holds the position; once the stream has run on another worker the run fails with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5, no retry, no change lost; measured on rivet 0.32.2, 0.34.0 and 0.35.0). The preflight now warns when the executor may spread the tasks (and the task does not say `single_host=True`) or on a pod; remove `checkpoint:` from the one config every worker reads, and a stream that already ran carries on from the slot. The live gate's multi-host CDC leg runs without it.
- **rivet's warnings about your config reach the task log.** A line rivet logs at WARN (`tuning.profile: safe is an older setting`, `max_batch_memory_mb: 64 is not read any more`) was only in the step's stderr file in the state directory unless the task streamed stderr. The task log now ends with a `note` line at WARNING for each such text, once per task, redacted, the first twenty and a count of the rest with the file's path; a task with `stream_stderr=True` is unchanged (its lines are already there).
- **Preflight knows what rivet 0.35 asks of a CDC login.** With a rivet binary of 0.35.0 or later, the PostgreSQL CDC check adds `postgres publication`: a new slot is read through a publication, so it passes when the slot exists, a publication of its name exists, or the role has CREATE on the database and owns the captured tables; otherwise it fails with the `CREATE PUBLICATION` to run (a warning before the config names the slot). The MySQL check adds `mysql PROCESS` (a warning). Older binaries get neither line, and an existing slot is never failed.
- CDC runs on an ephemeral pod for every source (it was refused with `RIVET_AIRFLOW_CDC_ON_POD`, now removed). PostgreSQL keeps its position in the replication slot; run live on a kind cluster with the KubernetesExecutor, the pod killed in the middle of the drain and of the load, the ClickHouse table equal to the source. MySQL, SQL Server, MongoDB and Oracle keep it in a checkpoint file: the run goes ahead with a task-log warning, and live on MySQL the next run after the file died with its pod fails with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` instead of skipping changes. A persistent volume with `deployment="local"` and `state_dir` on it keeps the file.
- A task that rivet stopped with exit 4 (`schema_drift`, `on_schema_drift: fail`) now says in its headline how to accept the change. New page `docs/schema-changes.md`: what a CDC stream does when a column is added in the source, per engine, with what was run and what was read.
- Python 3.11 is supported (`requires-python >=3.11`; it was 3.12+), together with 3.12, 3.13 and 3.14. CI runs the tests on Airflow 2.10.5 and 3.3.2 under Python 3.11, and on 3.12-3.14 as before. Airflow 2.10 runs on 3.11 and 3.12 only, and Airflow 3.3.2 supports 3.10+; 3.10 stays out of range on purpose. The two test guards that read source tokens or f-string offsets now handle the 3.11 tokenizer, where an f-string is one string token.
- `docs/your-database.md` shows the commands of one worked example (a PostgreSQL `billing` database, a batch pipeline) instead of `{{…}}` placeholders that GitHub cannot fill; the form on the docs site still rewrites them with your values, and a test holds the page to what the form writes for the example.

## 0.4.0 (2026-12-23)

### Upgrade notes

- **First-load progress**. The heartbeat of a `run` or `apply` task now runs `rivet state chunks --json` (and `rivet state files --json` for a keyset export) beside the task's own rivet, reading the state database only; nothing is asked of the source. When the state cannot be read, the heartbeat is the old one without progress. A CDC baseline leg shows no progress: rivet does not name it in `rivet state`.
- **Lock files change name** (#159). The run lock is keyed by the export and the identity of its source:
  `locks/run/<export>.lock` becomes `locks/run/<export>-<digest>.lock`, and a whole-config load no longer takes
  `locks/<config-hash>.lock`. A run or load started on 0.3.0 and one started on 0.4.0 do not see each other's lock, so
  they may overlap for that run's length. Upgrade every Airflow service (scheduler, DAG processor, workers) at once,
  with no rivet task running. The old lock files stay in `airflow/locks/` and are harmless; delete them once no 0.3.0
  task is left.
- **Google Secret Manager** (`url_secret`, `password_secret`) needs rivet 0.33.0 or later on the worker: a task whose
  rivet is older is refused before it starts (`RIVET_AIRFLOW_BINARY_TOO_OLD`). The provider's own floor stays
  `rivet-cli>=0.32.2`, so pin `rivet-cli>=0.33.0` in the image yourself when a config names a secret. Grant
  `roles/secretmanager.secretAccessor` on each secret to the credential the workers run as (the one the GCS and
  BigQuery legs use); see "Source credentials from Google Secret Manager" in `docs/connections-and-secrets.md`.
- **`spec_drift` and `spec_checked` are gone**. They existed only in a snapshot of `main` after the sources file landed
  (never in a release; `RivetSpecDriftOperator` was not exported by the package root): a DAG built from `build_source_dags`
  or `build_dags_from_file` has no such task, the include/exclude comparison is a line of `preflight`, and no task rewrites
  the config. Nothing changes in a DAG file; code that names these task ids (dependencies, alerts, `airflow tasks clear`)
  should drop them, and their old runs stay in Airflow's metadata as tasks the DAG no longer has.
- **A config that differs from the sources file's `include` or `exclude` now ends the run red** (the new `drift` task).
  Before, the preflight said WARN and the run stayed green while a table the file names was not loaded. Now the run loads
  what the config describes, then `drift` fails naming the tables and where the config writes them; the next run is
  unchanged (no checkpoint or state is touched). To keep only the WARN, give the source `drift: warn` in the sources file
  or `preflight=Preflight(drift="warn")` to `build_source_dags`. A stream that has not started is still a preflight FAIL,
  and a PostgreSQL stream counts as started (its position is in the slot).
- `repr` of `OdbcConnection` no longer shows the password or the extras; nothing to change, but a log that matched on it
  will not find the password there any more.
- Install one provider version in every Airflow service: a DAG file written for 0.4.0 (`build_dags_from_file`,
  `build_source_dags`) fails to import on an older provider.
- The task ids of a CDC DAG over a schema-qualified table change (`load.dbo.orders` becomes `load.dbo_orders`): clear
  its history or rename the tasks before it runs again. Other behaviour changes are listed under "Changed (behaviour
  change)" below, each with its own upgrade line where one is needed.
- **`build_batch_dag` and `build_cdc_dag` refuse `load=True` over a config with no `load:` block, before the extraction.**
  `load=True` is the default. Before, such a DAG extracted to Parquet and then failed its `load.*` tasks (`RIVET_LOAD_BLOCK_MISSING`), a red run
  with the data already written; now its one `config` task fails with `RIVET_AIRFLOW_CONFIG_NO_LOAD`, naming both ways out: add a `load:` block
  to the config or pass `load=False`. A config that is missing or cannot be read when the DAG file is parsed is built as before, and
  so is a DAG with `load=False`. DAGs from `build_source_dags`, `build_dags_from_file` and `build_config_dag` take `load` from the config and
  are unaffected.
- **A `schedule` of a sources file that Airflow cannot read makes that source a refused DAG** (one failing `config` task) naming the
  source, the value and the line it is written on; the other sources of the file are built. An Airflow preset, a cron expression
  or `null` are read as before. Before, `schedule: every day` passed the reader and Airflow failed on building the DAG
  (`CroniterBadCronError`), so one source's typo ended every DAG of the file with a traceback that named no source.
- **The names the package uses inside are no longer in `__all__`**: `OWNED_BY_BUILDERS` (`dags`), `MODES`, `URL_SCHEMES`, `InitFailed`,
  `RivetConfigRefused`, `airflow_variable`, `check_mode`, `check_writable` and `make_shared_folder` (`operators`). None existed in 0.3.0
  or was described in its documentation; each is imported from its module (`operators.source`, `operators.markers`, ...) where it
  is needed. Every name 0.3.0 let you import from `airflow_provider_rivet.dags` or `.operators` still imports.

### Added

- A source that sets `bigquery_project` without `bigquery_dataset` (own entry, `defaults` or the template) and has no config yet gets a refused `config` task naming the missing `bigquery_dataset`; before, `rivet init` failed with a usage error (exit 2). A source whose config already exists is unaffected.
- A long first load shows how far it is: while a `run` or `apply` step of one export runs, each heartbeat of the task log (every `progress_every` seconds, 60 by default) reads rivet's chunk checkpoint (`rivet state chunks --json`, a read of the state database; nothing is asked of the source) and adds `chunks 18/30 (60% of chunks), 3.6M rows written by the done ones` and, once two sights give a rate, `about 7 min left, estimated from the chunk rate so far`. The percent is of chunks, never of rows: rivet does not know the table's rows in advance, and the rows are those the finished chunks wrote. An export with no chunk checkpoint (one SELECT, a CDC stream, `chunk_checkpoint` off) says once that rivet shows no progress for it until it ends. A keyset export (what `rivet init` writes for a table with one primary key) has no chunk checkpoint: its heartbeat adds the parts and rows it has written so far from `rivet state files --json`, with no total and no percent. A CDC baseline leg shows neither: `rivet state` does not name it. What rivet could give beyond this is in the pull request.
- The `init` task of a source of a sources file names, in one log line before it runs `rivet init`, the bucket, project, dataset, TLS mode and schema it passes and the layer each came from (the source's own entry, `defaults` of the file, or the `template:` source's config); credentials are never part of it.
- `drift` (`build_source_dags(preflight=Preflight(drift=...))`, and the source setting `drift` of the sources file): once a source's config exists and the file names an `include` or `exclude`, the run loads what the config describes and then a last task, `drift`, ends the run red when the config differs from them, naming the tables and where the config writes them. `drift: warn` keeps the preflight WARN only. A stream that has not started is still a preflight FAIL before anything runs.
- **DAGs from one file**: `build_dags_from_file(Path(__file__).with_name("rivet_sources.yaml"))` builds one DAG per source of a YAML file, as
  `build_source_dags` builds each (same DAG ids, task ids, configs and state folders), so a new source is one line and
  no Python. Each source takes the template's settings (`template:`, the GCS bucket, BigQuery project and TLS mode of
  a source's existing config) under `defaults` under its own; `{name}` is replaced in every value. Typed settings for
  `rivet init` (`include`, `exclude`, `tls`, `tls_ca`, `schema`, `gcs_bucket`, `bigquery_project`, `bigquery_dataset`,
  plus `init_args`), `state_database`, the DAG's `schedule` / `start_date` / `catchup` / `tags`, `cloud_credentials`,
  `env_from_variables`. The file is read strictly: every refusal names `file:line:column` and what was meant (an unknown
  key with the closest one, a placeholder other than `{name}`, a glob starting with `*` that YAML reads as an alias,
  typographic quotes, no-break spaces, tabs, a key written twice, shell lines a heredoc swallowed). A source that
  cannot be built is a DAG of one failing task, `RIVET_AIRFLOW_SOURCES_FILE_REFUSED`, and the others are built. JSON
  Schema for editors: `airflow_provider_rivet/schemas/rivet-sources.schema.json`. Guide: `docs/dags-from-file.md`
  (with moving from `build_cdc_dag`, the leftovers of a failed first run, and the version of each function); example:
  `examples/rivet_sources.yaml` and `examples/rivet_sources.py`.
- `build_source_dags(state_database=..., include=..., exclude=...)`: the state database's name (`None`: the Connection's
  own, as `build_cdc_dag`), and `rivet init`'s table globs. Once the config exists, `preflight` compares the config
  with the globs: a config that captures a table they leave out (or misses one an include names literally) is a FAIL
  naming each place the config writes it while the stream has no checkpoint, and a WARN once it has.
- A CDC `run` task refuses a state database it names in place of its Connection's own (`rivet_state_<name>`) that has
  no table while the stream's checkpoint exists (`RIVET_AIRFLOW_STATE_DATABASE_MISMATCH`): a stream moved from
  `build_cdc_dag` whose Connection names another database would otherwise start its state over.
- `init` checks that it can write the config folder before it creates the state database or runs rivet, and names the
  worker's uid and gid, the folder's owner and mode, and the `chown` / `chmod g+w` remedy.

- Smoke: `examples/rivet_smoke.py` (a batch and a CDC DAG over `users`, `orders`, `events` of the rivet stand) and `dev/smoke.py`, which runs both with `dag.test()` and checks each run, each table's Parquet and its fingerprint against the source (rivet's `verify_export.py`); `--clickhouse` extracts to the stand's MinIO, loads into its ClickHouse and fingerprints the ClickHouse tables. No product code changes.
- Guard: the PR mutation gate no longer fails a surviving mutant that only rewrites the words of a message (a string literal with a space in it, or f-string text); keys, modes, arguments, operators and conditions still must be killed (`text_only` in `dev/mutants_gate.py`). No product code changes.
- Version mismatch at parse time (pilot lesson). The DAG builders log, once per process, a warning when the installed `rivet-cli` is older than this provider needs (`airflow_provider_rivet.versions`), naming both versions, `RIVET_AIRFLOW_BINARY_TOO_OLD` and the pip line; before, the mismatch showed only as each task's refusal. The quickstart DAG file and `examples/rivet_cdc_per_source.py` check the installed provider before importing from it (`NEEDS_PROVIDER`), so an older provider in the image fails the parse with the version to install instead of an `ImportError` of a name it lacks (as `build_source_dags` on 0.2.0 did). The README's Install section says so.
- Guard: seeded-defect recall. `dev/seeded/seeds.yaml` holds one seed per confirmed bug whose fix is merged (the fix's product diff inverted, its tests left out); `python -m dev.seeded` reports each seed CAUGHT, MISSED or STALE, and the `seeded` CI job runs it on pull requests that touch `airflow_provider_rivet/`, `tests/` or `gate/`. Bugs with no seed are in `dev/seeded/unseeded.yaml`. Two tests were strengthened or added for seeds the first run missed (the refusal's remedy names its source; a config written meanwhile is reported as not written). No product code changes.
- Repo guards: `dev/pr_ready.py` (the PR rules, run by the `PR rules` workflow and by the pre-push hook) refuses a commit or PR with an attribution trailer, a prose comment on an added line under the package, tests, `dev/` or `gate/`, more than 50 deleted files without a `push-guard: allow-deletes N` declaration, a raised `.mutmut-ratchet` without a dated entry and a `Ratchets raised` line in the PR body, and a package change without a CHANGELOG entry. The deletion ceiling moved there from `dev/push_guard.py`, which is gone. `tests/test_mutmut_shape.py` runs the source-reading guards on a mutmut-shaped copy of the package, so a mutant run cannot red them. No product code changes.

- Tests: hypothesis properties in `tests/properties/` (a dev dependency, `ci` profile at 200 examples, derandomized, about 3 s) over the stderr reader, the config reader's placeholders, connection URLs, DAG task naming, the Slack title, a secret canary sweep and a megabyte timeout per reader. No product code changes.
- Guard: `docs/failure-surface-matrix.yaml` has a row for every refusal code the package raises (derived from the
  source) and for rivet's exit, signal, timeout, empty source and init draft. Each row names what each of the five
  operator surfaces (exception, task log, Slack text, XCom, retry decision) shows, as a test that exists or a dated gap.
  `tests/test_failure_surfaces.py` holds the tests it cites. No product code changes.

- Repo guards for the harness: every CI job's skips are graded against a dated ledger (`dev/skip_census.py`), the gate
  job name and the matrix follow the `--airflow` default, the release publish `needs` is pinned by a dated ledger,
  weak asserts are ratcheted (`dev/test_checks.py`), dated ledgers are linted, and every `dev/` module is tested or
  has `--self-test`. No product code changes.
- Tests: one table over the four public DAG builders (`build_batch_dag`, `build_cdc_dag`, `build_config_dag`,
  `build_source_dags`) checks that each refuses every owned key by name, gives its tasks its own config, state folder,
  slot and gate, and refuses a broken config as a DAG; a `${VAR}` scalar builds the DAG of its resolved value or a coded
  refusal.

- Tests: `tests/test_architecture.py` reads `docs/seams.yaml` and scans the package for a bypass of each seam: a stderr
  JSON parse outside `jsonio.json_of`, a raw `AirflowFailException` outside `_fail`, an `exited N` text outside its
  owner, an export entry's `name` read beside `exports.py`, a `rivet.` event literal, a seeded row count in `gate/`, a
  `{name}` placeholder beside an f-string, and a module constant defined in two modules. An open site is an exception
  with its date, reason and `closes`; a count is exact, so a new site and a fixed one both fail until the file says so.
- The failure callback and the step's error line parse rivet's stderr lines through `jsonio.json_of`, as the summary
  does: the same result, one parser.

- **First run**: every DAG built from the file starts with a `preflight` task (`RivetPreflightOperator`, `preflight:
  false` leaves it out) that checks what the next tasks need and logs one PASS / WARN / FAIL / SKIP line per check with
  what to change: the rivet binary and its version, the config and state folders, the state database, the source's
  CDC settings (MySQL binlog settings, grants, `server_id`; PostgreSQL `wal_level`, `REPLICATION`, slots), the GCS
  bucket and the BigQuery dataset (written to and in one location) before `init`, the include and exclude of the sources file against the config, and `rivet check`
  once the config exists. A remote state server whose Connection names no `sslmode` rivet dials fails it before `init`
  meets `RIVET_STATE_URL_TLS_REQUIRED`. The GCP key file is read as google-auth reads it (a service account key or the
  file of `gcloud auth application-default login`); one it cannot read is a FAIL line, not a crash. A FAIL fails it with no retry. A check whose
  client library is not installed is a SKIP that names the command to run by hand.
- Every task logs where it reads and writes (`state    database ...`, `writes   bigquery ..., gcs ...`). While a rivet
  step runs, a heartbeat every `progress_every` seconds (default 60, `None` for none) says how long it has run, the size
  of its stderr and when rivet last wrote; the first names `tail -f <stderr path>`. `stream_stderr=True` copies rivet's
  stderr lines into the task log as they come; DAGs built from the file set it (`stream_stderr: false` in the file).
- `preflight` before `init` of a CDC source runs `rivet init --discover` with init's table arguments and WARNs of each
  table rivet would page that the first run reads in one `SELECT` (a one-table source), with the fix: a paged
  `backfill: auto` recipe (`chunk_by_key`, `parallel`) in place of `initial: snapshot` (rivet-lab/rivet#878). The bucket and dataset checks write to the places `init_args` name
  before `init`, and to the bucket, prefix and dataset the config names once it exists, until its stream has a checkpoint (`.preflight-staging.json` in the
  state folder records a passed place).
  The state TLS check counts a host as local as rivet does: `localhost`, any loopback address (`127.0.0.0/8`, `::1`,
  `[::1]`), a socket path, and every host of a comma list.
- Docs: the bucket and the dataset are not created for you; running on Docker Compose (host and container paths, two
  compose files and `--env-file`, `up -d --build`, a grey queued task, the hashed config is a working copy, restarting a
  source); troubleshooting, with a 403 on served logs (the same `AIRFLOW__WEBSERVER__SECRET_KEY` on every service), and the
  statement timeout of a one-table source's baseline (one `SELECT` of the whole table, stopped at 300 s), and `init`
  left in the grid below `watcher` (a task of the DAG's first version).

- A source can name its URL or password by a Google Secret Manager secret: `url_secret` (in place of `url`, `url_env`
  or `url_file`) and `password_secret` (in place of `password` or `password_env`), read by rivet with the credential the
  GCS and BigQuery legs use. A DAG built from such a config reads no source Connection. A task whose rivet is older than
  0.33.0, the release that ships these keys, is refused before it starts, naming the version needed
  (`RIVET_AIRFLOW_BINARY_TOO_OLD`). The guide is
  "Source credentials from Google Secret Manager" in `docs/connections-and-secrets.md`.
- `password_secret` without `url_env` (the host, user and database written in the config) reads no source Connection either,
  as `url_secret` does; with `url_env` the Connection still supplies the URL.
- `env_from_variables` on every rivet task (`_RivetTask`) and on `build_source_dags`: an environment variable filled from an
  Airflow Variable, read when the task runs and never at parse, so a source's secret name lives in its own Variable
  (`rivet_{name}_url_secret`) and `url_secret: ${RIVET_SOURCE_URL_SECRET}` names it. A Variable no backend defines is refused
  with `RIVET_AIRFLOW_VARIABLE_MISSING` for that source's tasks only. The flow, the IAM grant per secret and the comparison
  with Airflow's `CloudSecretManagerBackend` are in `docs/connections-and-secrets.md`.

### Changed (behaviour change)

- Quickstart (pilot lesson: a fresh start must not need guesses). The image installs the provider from the checkout by default (`RIVET_PROVIDER=local`) or a release from PyPI (`RIVET_PROVIDER=<version>` in `.env`); before, `Dockerfile` pinned provider 0.2.0 and the quickstart DAG file, which needs 0.4.0, refused to parse. MinIO is pinned by digest. The stack needs no `.env` and no `AIRFLOW_UID`: logs and rivet's files are named volumes (`airflow-logs`, `rivet-files`), not folders owned by a user id. The host ports are 18080, 18123 and 19001, not the common 8080, 8123 and 9001 that a tunnel or another stack often holds (`up` succeeds on a taken port and the docs link opens the other service). The DAGs are created unpaused, so the pipelines start by themselves and the unpause loop is gone. `tests/test_quickstart_pins.py` fails when the image's provider, the DAG files' `NEEDS_PROVIDER`, the compose files' default and the `.env.example` disagree, or an image floats. The README's "Start here" is the one entry point; the other guides are linked from it.
- `repr` of `OdbcConnection` no longer shows the password or the extras (a connection string with its own `PWD=` lives there), so a log line or a traceback that prints one leaks nothing.
- Preflight: the state database, PostgreSQL and MySQL probes try to connect three times, 1s then 2s apart, before they
  fail; a failure says `cannot connect after 3 tries`.
- Operators: the refusal, stop and process-release handling every rivet task repeated around its work is one helper,
  `_RivetTask._guarded`; the busy-lock retry of the ADR-0039 tasks and the init failure of `RivetInitOperator` stay with
  their own task. No output changes.
- DAG builders: the batch DAG and each CDC stream build their `load` and `compact` groups through one helper; the DAG's
  own settings, the refused DAG of a config that cannot be built, and the `mode` check are one function each. No DAG
  shape changes.
- Refusal codes and task-log event names are the members of `airflow_provider_rivet.codes.Code` and
  `airflow_provider_rivet.events.Event` (a `StrEnum`, so their text and JSON are unchanged). No output changes.

- A release publishes to PyPI only after the live gate passes on its tag: `release.yml` calls `gate.yml`, and `publish` needs both the build and the gate.
- `build_cdc_dag` names a table's load and compact tasks by the warehouse table, as `build_config_dag` does:
  `load.dbo.orders` is now `load.dbo_orders` (`compact.dbo_orders` likewise). A DAG built with `build_cdc_dag` over a
  schema-qualified table has new task ids: clear its history or rename the tasks before it runs again.
- A `load` or `compact` result whose rows name other tables no longer reads as success when the asked table has no row of its own. A failed row of another table (or one whose status is outside the contract's sets, read as failed) fails the asked unit, which carries that row's own error or the `failures[]` entry of the asked export and table; a result with only other tables' rows that did not fail is recorded as `result_malformed`, never an empty success. Beside the asked table's own row every row of another table is ignored, as before: rivet's pinned result fixtures carry a failed row of another table next to the asked one, so the asked row decides the unit. `degraded` is a set of fixed keys, so the table's name is not in the XCom. **Upgrade:** a `load` or `compact` that exited 0 and was a success because its result named a failed row of another table, or a row with an off-contract status, now fails with `exit_zero_failed_unit`; a task that reported success for a result with no row of the asked table now carries `result_malformed`. Remedy: read the failed row's error in the task log and fix the load it names, or the `table` the task asks for (rivet refuses a `--table` no export names with `RIVET_CLI_TABLE_UNKNOWN`), and run again. The task log does not name the table of the failed row; naming it is left open.
- A broken rivet binary (found on the `PATH`, but `--version` exits non-zero, times out or prints no version) is refused as `RIVET_AIRFLOW_BINARY_BROKEN` with the remedy "reinstall rivet or point `rivet_bin` at a binary that runs `--version`". It was `RIVET_AIRFLOW_BINARY_MISSING`, whose remedy was to install rivet. **Upgrade:** an alert rule, Slack filter or runbook that matches `RIVET_AIRFLOW_BINARY_MISSING` for a binary that is installed but broken must also match `RIVET_AIRFLOW_BINARY_BROKEN`; `BINARY_MISSING` is kept for a binary that is not found.
- The state database create (`RivetInitOperator`) refuses a failed connection or `CREATE DATABASE` (a wrong host, a refused connection, a missing CREATEDB privilege, a name collision) as `RIVET_AIRFLOW_STATE_DATABASE` with the driver's text, redacted and cut, instead of a raw driver exception. Its password is masked before the text is read. **Upgrade:** the refusal is final: Airflow no longer retries an init task whose state server refused the connection, so a transient outage of the state server during init fails the task at once; clear the task and run it again once the server answers.
- A `cdc.checkpoint` path (or the state directory's copy of it) under a directory the worker's user may not search is refused before rivet starts as `RIVET_AIRFLOW_STATE_UNREADABLE`, naming the path (and, for a permission denial, the remedy), instead of a raw `PermissionError` out of the preflight. **Upgrade:** a task that failed with a `PermissionError` traceback there (and was retried by Airflow) now fails once with the coded refusal; when the refusal reads `Permission denied`, give the worker's user search permission on the directories of the named path and run again; any other errno (for example a path name too long) is printed with its errno text and no permission remedy. A path with an embedded NUL reads as absent, as before.

- The places a task writes are URLs to paste: `gs://bucket/prefix/`, not `gcs://`.
- `examples/rivet_cdc_per_source.py` is deprecated in favour of `build_dags_from_file`.
- The folders and the config a task creates are group-writable (`g+w`, the config `0o664`), never world-writable.

- **Behaviour change.** The quickstart's DAG file refused a pipeline whose config has more than one `mode: cdc` stream
  (#98, because it built only the first). It now builds every stream: one DAG per pipeline with a group per stream
  (`<export>.run`, `<export>.load.<table>`), through the new `build_config_dag`, which builds a config's DAG the way
  `build_source_dags` does (the shape code is now one function for both). So the quickstart reads its configs with the
  provider's config reader: a config `rivet` would refuse (an export that is not a mapping) is refused at parse, coded;
  load tasks follow the config's `load:` section; a compact task follows the config's layout instead of being always
  off; task ids name the warehouse table (`dbo.orders` is `load.dbo_orders`). The quickstart's own configs build the
  DAGs they built before (same dag_id, task ids and arguments; checked against the old call). Nothing is stored and
  nothing to migrate.

- A failed task says why. rivet's error text (the `error` of the `--json-errors` line, and for a failed unit the
  `error_message` of its `--summary-output` entry or the `message` of its error object) is on the failure headline and
  on a failed unit's line of the task log, at the end of the `AirflowException` / `AirflowFailException` text
  (`[code] class: action (export): text`), and in `format_failure`'s `rivet said:` line. It is read as hostile text:
  Airflow's secrets masker reads it first, then it is cut at `\n` only, joined on one line, its control characters
  shown as `\u{1b}`-style escapes, and bounded to 300 characters. The Slack title still holds none of it, and
  XCom still never carries it. rivet's text can hold a **source value** (a cell that failed to convert), which the task
  log and the exception now show; the masker knows credentials, not data. rivet 0.32.2's own `--json-errors` shape
  (`error`, `exit_class`, `code`) is the normal path: the `error_object` degradation and its note ("rivet's failure line
  has no class or action") are gone from the XCom `degraded` list, the task log and `docs/capabilities.md`; a line with
  the contract's own keys (`class`, `retryable`) or a malformed one is read as before. **Upgrade:** nothing is stored
  and nothing to migrate; a log reader that matched the old exception text exactly (`[code] class (export)`) now sees
  `: text` after it, and one that read the `error_object` key finds it absent.

- `build_source_dags` reads each export's layout as rivet resolves it, once, for both modes. A **batch** DAG over a
  BigQuery config with `layout: base_buffer` (what `rivet init --mode incremental` writes) now has `compact.<export>`
  after `load.<export>`; before, it had none, so `<table>` stayed the first pass's snapshot while `<table>__changes`
  grew with every run. A **CDC** stream with `cdc.backfill` and no `layout:` on BigQuery, and a table whose own
  `load.tables.<t>.layout` differs from the section's, now compact (or not) as rivet resolves them. An export without
  `mode:` is `full` (rivet's default) in every reader: its task-log target is `<table>`, not `<table>__changes`, and
  a numeric export name (`name: 2024`) is the text `2024` in task ids instead of a `TypeError` that took the DAG file
  down. **Upgrade:** the DAGs change shape at the next parse (new `compact.*` tasks, paused DAGs stay paused); the
  first `compact` of an export finds the buffer the earlier runs left to merge. To keep a change log
  (no compaction), write `layout: log_view` in `load:`.

- `build_source_dags`: a source whose config cannot be built no longer ends the DAG file. Before, one malformed or
  surprising `<name>.yaml` raised at parse and Airflow registered none of the file's DAGs, so every other database's DAG
  vanished; now that source's DAG keeps its id and has one task, `config`, that fails without retry naming the cause and
  the remedy, and the others are built. A YAML error names its line and column (`ParserError at line 5, column 4:
  ...`). **Behaviour change:** a **batch** DAG over a config that has a `mode: cdc` export (the config `rivet init --mode
  cdc` wrote) is now refused with `RIVET_AIRFLOW_CONFIG_HAS_CDC_EXPORT` instead of silently running the stream's
  baseline recipes beside the CDC DAG on one config and one state database; an all-CDC config in a batch call names that
  cause instead of "`exports` is empty". **Remedy:** give the batch call its own source name, or its own `config_dir` and
  `state_root` (the documented rule, now enforced); a DAG already built over such a config shows the red `config` task
  at the next parse. In a batch plan, an export named `after_<heavy export>` or `wave_<n>_done` no longer duplicates
  an ordering point's task id (the DAG file did not import): the ordering point is `<id>_barrier`.
- `operator_kwargs` may no longer set `max_active_tis_per_dag` (every builder, `build_source_dags` included): it is 1 on
  every rivet task so a task never runs beside another try of itself, and a value there silently replaced it, like a
  `trigger_rule` (already refused). **Behaviour change:** a DAG file that passed it now fails to import with
  `operator_kwargs may not set `max_active_tis_per_dag`...`. **Remedy:** delete the key (a limit across
  tasks is a `pool` in `operator_kwargs`).
- `RivetInitOperator` (`init_args` of `build_source_dags`): the flags the operator owns are refused in every spelling
  clap reads (`--output=x`, `-oX`, `--source-env=X`, `--mode=full` in a CDC DAG, `--mode=cdc` in a batch DAG), where
  only the exact tokens were; and a value that happens to read `cdc` (`--bigquery-dataset cdc`, a source or bucket
  named `cdc`) is no longer refused as a request for `--mode cdc` in a batch DAG, in a CDC DAG too. A DAG already
  built keeps working; one that passed `--output=x` now fails to import (before, rivet failed at the `init` task on
  the repeated flag): delete it from `init_args`.
- `quickstart/dags/rivet_quickstart.py` refuses, naming the streams, a pipeline whose config has more than one
  `mode: cdc` stream (it built the first and never captured the others, with green runs), and reads names and tables as
  rivet does (`name: 2024`, a missing `mode`). `examples/rivet_cdc_per_source.py` builds a stream written as `table:`
  (it raised `KeyError: 'tables'` at parse). **Remedy for several streams:** build the pipeline with `build_source_dags`.

### Changed (operator input)

- A load, compact or apply task given `-p` / `--param` in `extra_args` is refused before rivet starts
  (`RIVET_AIRFLOW_PARAM_NOT_ACCEPTED`, not retried): rivet 0.32.2 takes `-p` on `run`, `plan` and `check` only and ends the
  others `unexpected argument '-p' found` after the lock and the copy of the config. Put the value in `env=`.

- The operators no longer probe the rivet binary for flags it may lack: rivet 0.32.2, the minimum, has `--export`,
  `--table`, `--summary-output`, `--lock-wait` and `--no-notify` on every step the package runs. Removed with them: the
  copy of the config cut down to one export for `load` / `compact` (`RIVET_AIRFLOW_CONFIG_NARROW_UNSAFE`), the
  `<sub> --help` reads, and the `degraded` keys `no_notify`, `lock_wait`, `load_filter`, `load_table_filter`,
  `load_result` and `load_digest`. A `per_table` entry without `target` or without a digest key is `result_malformed`
  (it was named from the config, or `load_digest`); a result with no entry for the table is still named from the
  config. What the package does on 0.32.2 is unchanged.

### Changed (internal)

- Internal: `RivetTask` checks its arguments once in a frozen `TaskSettings`; `arch_guard` keeps the measured size of every function whose ruff size limit is switched off and fails on growth; more tests check names and values instead of whole sentences; no behaviour changes.
- Internal: the architecture baseline shrinks (no `_private` name is shared between modules, no engine comparison is left outside the engine tables, `sources.py` is under 400 lines, no module imports a higher layer, the tests no longer pin whole sentences in 116 places); no behaviour changes.
- Internal: `dev/arch_guard.py` and ruff's size limits (`noqa` on eleven old functions) hold the architecture rules in pre-commit and CI; no behaviour changes.
- Internal: `read_plan_layout` parses the plan file through `jsonio.load_json`, the one place that calls `json.loads`; its refusals are unchanged.
- Internal: `checks.py` is the package `checks/` (one module per source: `mysql`, `postgres`, `google`, `state`, `discovery`, with the shared connect step in `base`). Every name the operators use is still importable from `airflow_provider_rivet.checks`; no behaviour changes.
- Internal: the file helpers, the lock code and the safe-name helpers of `invocation.py` moved to `fsutil.py`, `locks.py` and `names.py`, and `checks.py` shares one connect step between the MySQL and PostgreSQL checks. No behaviour changes; `Busy` and `Stopped` are now defined in `locks.py`, and the operators import them from there.
- Internal: `dags.py` passes one frozen settings object per DAG (config, state folder, operator kwargs, DAG kwargs) between its helpers instead of a dict and up to eight arguments. `build_batch_dag`, `build_source_dags` and `build_dags_from_file` keep their signatures; no behaviour changes.
- Internal: `operators.py` is the package `operators/` (`base`, `run`, `source`, `init`, `preflight_task`, `markers`), and what `init` and the preflight decide (shared places, the ClickHouse login, drift, the binary, the source and staging checks) is in `init_logic.py` and `preflight_logic.py`, functions of values with no Airflow. `RivetBaseOperator` keeps its signature and builds a `RunSettings` of its run options. Every public name of `airflow_provider_rivet.operators` is the same; a test that patched `operators.<name>` patches the module that uses it.
- Internal: the source engines are one table, `checks/engines.py` (Connection types, the CDC check, how a first run reads a baseline), so a new engine is one row; `mysql_source` and `run_preflight` are split into one function per step, and `mapping_of` is the one in `exports.py`. No behaviour changes.
- Internal: the import cycles of the invocation layer are gone: `locks` reads the task through a small protocol (`LockOwner`) instead of `Session`, `plan_inputs` takes the config and not the session, and `fsutil` no longer imports `preflight` (`PreflightRefusal` lives in `refusal.py`). One JSON parse (`jsonio.json_of`, `jsonio.read_json`), one rename into place (`fsutil.publish`), and `stat_of` / `path_exists` moved to `fsutil`. The helpers other modules import lost their leading underscore. No behaviour changes.
- Internal: `invocation.py` is now the package `invocation/` (`process`, `flow`, `session`, `workspace`, `lockset`, `plans`, `queryfiles`, `ledger`, `errorline`, `model`); the task's folders (`Workspace`) and its lock descriptors (`LockSet`) are split out of `Session`. The public names (`invoke`, `Request`, `Outcome`, `spawn`, `worker_environment` and the rest) are still imported from `airflow_provider_rivet.invocation`. No behaviour changes.
- Internal: `dags.py` is the package `dags/` (`common`, `batch`, `cdc`, `config`, `source_dags`, `from_file`, `refused`): one module per DAG kind, `_dag_of_config` and `build_source_dags` split into one step per refusal or setting, `RivetBaseOperator.__init__` keeps its signature and hands its invocation settings to one helper. `airflow_provider_rivet.dags` exports the same names; no behaviour changes.
- Internal: `connections.py` is now the package `connections/` (`fields`, `engines`, `url`, `odbc`, `cloud`, `secrets`, `refs`, `environment`), split by what it reads: URLs, odbc.ini, storage and warehouse variables, key files and secrets. The per-engine tables are in `engines`. Every public name of `airflow_provider_rivet.connections` is still importable from it. No behaviour changes.

### Fixed

- The preflight of a config that already exists (moved from cron, or edited after `init`) writes to the bucket, prefix and dataset the config names until its stream has a checkpoint, as it does before `init` for `init_args`: an unwritable bucket or a missing dataset fails the preflight, not the first load hours in.
- Dogfood fixes (#168-#171).
  - A ClickHouse Connection's login reaches the config (#169): when `init_args` name `--clickhouse-url` and no `--clickhouse-user`, `RivetInitOperator` adds `--clickhouse-user <login>` of the ClickHouse Connection in `connections` (the login is no secret). Before, `rivet init` wrote `user: default`, the check only warned, and the load was refused with 403. The preflight's `rivet check` line is a FAIL when the check log says the warehouse could not be confirmed because of a 401, 403 or failed authentication, with the fix.
  - A closed folder is a coded refusal on both paths (#168): the preflight task reads the checkpoint through one `stat` (`RIVET_AIRFLOW_STATE_UNREADABLE`, as the run task did), and `RivetPlanOperator` refuses a `plan_file` folder it cannot write as `RIVET_AIRFLOW_PLAN_FILE` before rivet starts; a step's cleanup that cannot remove its file is a warning and no longer hides the failure it follows.
  - `preflight` no longer advises `init` where there is none (#170): with a config present the DAG has no `init` task, so a missing state database is a FAIL with `CREATE DATABASE` and the Connection's server; before `init` it is still created by `init`.
  - The GCS and BigQuery checks answer in 15 s, without retries (#171), and tell a refusal (403: grant the role) from a network failure (the worker cannot reach `storage.googleapis.com` / `bigquery.googleapis.com`; no IAM role involved).
- The preflight's `include and exclude` check no longer fails a batch source with the advice to move its config aside (#147). A batch config has no checkpoint, so the check read every batch source as not started: drift on a source that had loaded for months was a FAIL that halted the DAG, and its fix threw away the per-table settings with the config (rivet's cursors stay in the state database). Drift on a batch source is now a WARN that says the check cannot tell whether the source has loaded, and its fix advises moving the config aside only if the source never loaded. A CDC stream is judged as before. The state-database guard for batch sources (the other half of #147) is still open.

- The stack's two provider-side failures of #150 are coded. The CDC run's state-database guard reads the checkpoint through one `stat`: a checkpoint the worker cannot stat is `RIVET_AIRFLOW_STATE_UNREADABLE` naming the path and errno, not a raw `OSError`, and a directory or an empty file is no evidence that the stream started. The preflight task's `rivet binary` line tells a binary that is there but does not answer `--version` ("is installed but does not answer its probes", fix: reinstall it or point `rivet_bin` at one that runs) from one that is missing.
- `preflight` no longer makes a state folder whose parent is missing (an unmounted volume): `rivet init --discover`
  and `rivet check` ran in `<state>/.init` and created the parents, so the next run passed with the state on the
  worker's own disk. They now run only when the state folder check passes.
- `preflight` treats a CDC export whose config names no `cdc.checkpoint` (a PostgreSQL stream over several tables keeps
  its position in the slot) as possibly started: a config that differs from `include`/`exclude` is a WARN, not a FAIL
  advising to move the config aside.
- The free replication slot check passes when the stream's own `cdc.slot` exists: a running stream on a server whose
  slots are all taken no longer fails every run.
- A literal `include` of a table `rivet init` left out of the stream (a `# SKIPPED <table>:` line of the config: a
  name that cannot be a `table:` shortcut) is not reported as missing; re-running init could never add it.
- A source's own `init_args` flag (e.g. `--gcs-bucket`) wins over the value the `template:` gives: the sources file no
  longer turns into an import error once the template's config is written.
- The preflight's MySQL probe dials TLS when the stream does (the config's `source.tls`, else `init_args --tls`): a
  server that requires TLS no longer fails the probe with "cannot connect".
- The MySQL grants check reads replication privileges only from grants `ON *.*` (`ALL PRIVILEGES` on one database no
  longer passes) and knows MariaDB's names (`BINLOG MONITOR`, `REPLICATION REPLICA`).
- The state TLS check reads `sslmode` from `rivet_params` too, as the URL rivet reads does; a state Connection with no
  schema names the database PostgreSQL picks for its login instead of `None`; `::ffff:127.0.0.1` is remote, as rivet
  reads it.
- A MongoDB collection with a dot in its name is compared whole with `include`/`exclude`.
- A `run` task of a stream whose config names no checkpoint (a PostgreSQL slot) refuses an empty state database too
  when the Connection's own database holds rivet's `export_state` (`RIVET_AIRFLOW_STATE_DATABASE_MISMATCH`).
- A bucket in a region inside the dataset's multi-region (or the reverse) is no longer a location warning.
- A YAML alias of an anchor in a sources file is refused as one, not as an unquoted glob.
- A missing state database the Connection names itself no longer suggests `ALTER ROLE … CREATEDB` to a role that has
  it: `init` creates only a state database it names.

- `format_title` called as 0.3.0's `docs/slack.md` documents it (no `try_number`, `max_tries`) works again and reads
  final / retryable from the error object, as 0.3.0 did; it raised `TypeError` since the retry word followed Airflow's
  tries.
- A failed unit's remedy (`action`) reaches the Slack alert: each one is an `action:` line in the thread's text (or the webhook message), before rivet's error line. The `format_failure` formatter it had been lost from was dead code, reachable only from tests, and is deleted (it was named in 0.3.0's `docs/slack.md`: a caller of it builds the message from `format_title` and `format_error_text`); the matrix's Slack cells now name tests that drive `slack_failure_callback`, and a guard refuses a cell that does not.

- A path the worker cannot `stat` after the preflight is a coded refusal, not a raw `PermissionError` (#150). A `query_file` the worker cannot stat is `RIVET_AIRFLOW_QUERY_FILE`, and one that is a directory is "not a file beside the config"; a `plan_file` it cannot stat is the new `RIVET_AIRFLOW_PLAN_FILE`, after `rivet plan`, and the file is left as it was; a crash ledger it cannot stat grants no crash retry and says so. Each is one `stat` that maps only the errors that mean no file to absent and names the errno, with the search-permission remedy for EACCES and EPERM, so Python 3.14 (whose `Path.exists` and `Path.is_file` swallow EACCES) refuses as 3.12 does. Guard: `docs/refusal-causes.yaml` names, per refusal code, a test that reaches it from the site that raises it, and `tests/test_refusal_causes.py` refuses a code with none, a test that injects the refusal and a code no package site raises.
- A batch source's `query:` exports (what `rivet init` writes for MySQL, SQL Server and Oracle) count as the table they are named after when the sources file's include and exclude are compared with the config: the comparison no longer reads such a config as missing every included table, writes it again and skips the run on every run, and an excluded table the config still captures is named. `rivet init` run by the operator gets `--clickhouse-user <login>` of the ClickHouse Connection when `init_args` name a ClickHouse endpoint and no user, so the config does not say `user: default` (#169, #178).
- Files a step creates no longer outlive it (#151). The summary and result JSON of a run or load, the plan scratch file next to the user's plan file, and the `.init` draft and log are listed as owned by the step and removed in a `finally`, so a task killed or timed out (a `BaseException` out of the process wait) leaves none of them. The `.init` logs of a successful init are removed with it; the log of a rivet init or check that failed is kept as evidence and removed by age (`remove_stale`, 24 h) at the next init, as the other files a killed process left are, and so is a staged copy of the config (`.<name>.<pid>.tmp`) that a kill left; an interrupt in the copy removes its staged file; the `.init` logs are opened private (`0600`) like the rest of the package's files. Before, the summary and result files were unlinked only after the step returned.

- Load and compact locks of different scopes exclude each other (#152). One function (`_lock_paths`) maps a command's scope to the locks it takes: a whole-config load takes every export's and table's lock, an export load takes its export's and its tables', and a table load takes its table's (of the asked export, or, with no export named, of every export that holds the table), so a load of one table and a load of the whole config that holds it never run side by side. A table lock of a schema-qualified table (`dbo.orders`) is keyed by the name a table load folds it to (`dbo_orders`), so a whole-config or export load and a load of that table exclude each other. An export that names no `table` or `tables` (a `query:` export) is locked by the table rivet loads it under, its own name, so a load of `--table <export>` and a load of that export or of the whole config exclude each other. An export entry without a name takes no lock (it was an export called `None`). Run locks are keyed by the export and the identity of its source, the key of rivet's run lease (engine, host, port and database, lower-cased, the engine's default port filled in; no user, password or query), where before the run lock was keyed by the export alone (`locks/run/<export>.lock`): two configs with one export name on different servers or databases no longer wait for each other, and two that name one database wait for each other whatever their credentials, a `url` or a `url_env` of it alike. A source named only by a reference the package does not resolve (`url_file`, `url_secret`, an unset `url_env`) is keyed by that reference; a keyword/value connection string by its host, port and database pairs. Every `password=`, `passwd=` and `pwd=` pair (and a key ending in them, such as `sslpassword=`; quoted and braced values too) is removed from the text before the user information of a URL is cut, so a pair whose value carries `@`, `/`, `;` or `?` leaves nothing in the identity; the user information is then cut by the RFC 3986 authority, or by the last `@` a `:` precedes when the authority is no host list, and a query or fragment is dropped. Of the `;key=value` properties of a URL-form source (`sqlserver://host:1433;database=shop;user=sa;password=...`) only `database`, `databaseName` and `instanceName` are kept, in sorted order, so `;database=a` and `;database=b` on one server do not share a lock; the user and every other property are not part of the identity. The file name and the busy text hold a digest of that identity, never its text. A staged copy of a file the package writes (`.<name>.XXXX`, the config copy among them) that an interrupt cut short is removed, and one a kill left is pruned by age at the next write. **Upgrade:** the lock files change name (`locks/run/<export>.lock` becomes `locks/run/<export>-<digest>.lock`; a whole-config load no longer takes `locks/<config-hash>.lock`), so a run or load started before the upgrade and one started after may overlap for that run's length; the old lock files stay in `airflow/locks/` and are harmless.

- Tests (harness, no product code change): the task process `tests/test_retry.py` starts runs with the package root as its working directory, so a mutmut stats run finds its configuration in the child (the child ran in `tests/`, and mutmut's trampoline in the mutated package failed with `FileNotFoundError: Could not figure out where the code to mutate is`).
- Tests: the fake `rivet` answers `--help` with the installed binary's text, verbatim, for each subcommand, and refuses an unknown flag, an unknown export and a missing config with the line rivet prints. One fake serves every test module (was a second copy in `test_source_dags`), so a flag the package passes that rivet lacks fails the suite instead of passing against a hand-written table.
- Tests (harness, no product code change): the seam guard and the weak-assert counter resolve each name through the module's imports, so an aliased import, a module alias, a subscript read or a `+`-built prefix is the same site as its spelled-out form; `pytest.raises` of a tuple and `assert bool(x)` / `len(x)` / `not not x` count as weak asserts. The refusal-code text scan is gone: `docs/failure-surface-matrix.yaml` holds each code's named test (#155).

- Tests (harness, no product code change): a child process a test forks (`tests/test_retry.py`, `tests/test_process_io.py`) puts the tree under test ahead of the venv's copy of the package, and each test checks the child imported that tree. Before, the cells could silently test another checkout's `operators.py` (#153).

- An init draft that `rivet init` and `rivet check` accept but the config reader refuses (`exports` not a list, an
  unreadable file) is published as `RIVET_AIRFLOW_CONFIG_UNREADABLE`: the XCom payload, the task-log block and the
  Slack text, with no retry. It escaped as an unpublished `PreflightRefusal` before.

- A `${...}` the DAG builders cannot resolve at parse time in a field that decides which tasks a DAG has (the export
  `name`, a CDC export's `table` / `tables` and `cdc.backfill`, the top-level `load`, `keyset_incremental`, `chunk_by_key`,
  `source.type`, `source.url_env` and `source.mongo.resume` / `page_size`) is refused as `RIVET_AIRFLOW_CONFIG_UNRESOLVED`,
  for `build_config_dag` and `build_source_dags` alike. Before, `name: ${NAME}` built hashed task ids (`apply.__NAME__<hash>`)
  and `load: ${LOAD}` read as a true load, so a resolved `false` still got load tasks.
- The Slack alert title says `retryable` only when Airflow runs another try (the same rule as the task log): a failure on
  the last try, or a crash past its budget, is titled `final`.
- A resolved config value that holds U+E000 or U+E001 is read as written; only an unresolved `${name}` is spelled back.
- A failed step whose error line is longer than the 1 MiB read of rivet's stderr file is no longer classified as a
  generic failure without a trace: the step records `result_malformed`, as for a cut line. The window's end is read
  line by line; a line cut by the window is never read in part.
- The failure alert reads rivet's stderr with the same window as the step (1 MiB, was 64 KiB): an error line of up to
  1 MiB is quoted in the Slack thread, and the classifier and the alert no longer disagree on which line is the error.
- A stderr line nested past the JSON parser's depth is not an unclassified `RecursionError`: the step, the summary file
  and the alert skip it as they skip any line that is not JSON.
- An error line printed with the contract's keys (`class`, `retryable`) and no `exit_class` is read by the step as the
  contract says, not as a generic failure.
- `operator_kwargs` may not set `config` or `state_dir` on any builder: `build_batch_dag`, `build_cdc_dag` and
  `build_config_dag` refuse it as `build_source_dags` already did, instead of running every task on another config or
  state folder.
- A config whose `load.target` or `load.layout` holds a `${...}` that may make an export compact is refused
  `RIVET_AIRFLOW_CONFIG_UNRESOLVED`; the DAG used to silently have no compact task for it.
- `build_config_dag` in CDC mode refuses an export whose `mode: ${...}` may resolve to `batch`, as the batch builder
  refuses one that may resolve to `cdc`, instead of leaving it out of the DAG.
- A stream named `watcher` beside other CDC streams is refused `RIVET_AIRFLOW_CONFIG_RESERVED_EXPORT_NAME` at parse; it
  used to fail the DAG file's import with a duplicate task id.
- A task that found a state directory's `.rivet_airflow_marker` created but not yet written (another task was between the
  create and the write) returned an empty identity, which the next task compared as the directory's marker. The marker is
  now written whole under a staged name and linked into place, so a task that loses the race returns the winner's id; an
  empty marker is refused `RIVET_AIRFLOW_STATE_DIR_MARKER_EMPTY`.
- A failed `RivetInitOperator` (rivet's exit, a refused shared place, a state root not mounted) now publishes its XCom
  payload and writes the task log's block, as every other failure does; before, the exception left no payload and no block.
- A rivet process ended by a signal is named as one (`was killed by signal N`), not as `exited -N`, in the init's failure.
- The init's refusal of a shared place names the source (`--bigquery-dataset shop`), not the literal `{name}`.
- An init that finds its config written meanwhile returns `written: False` and no longer logs `written; the next DAG parse
  replaces this task`; the XCom exports of the init read names, modes and tables as rivet does (`name: 2024` is `"2024"`).
- A `-p` / `--param` value in a task's extra arguments is masked in the `rivet.start` record (its key kept), so a
  secret passed that way is in no log record or task log line; rivet still gets the value.
- A Connection host that holds `@`, `/`, `?`, `#`, `\` or whitespace (outside an IPv6 literal) rewrote the URL and
  could drop its `sslmode` or send the password to another host; it is now refused `RIVET_AIRFLOW_CONNECTION_UNSUPPORTED`,
  as a host holding `:` is, and the refusal does not show the host.

- A batch DAG of `build_source_dags` or `build_config_dag` over a config with an export whose
  `mode: ${VAR}` may resolve to `cdc` was built, though preflight already treated that export as CDC; it is now
  refused `RIVET_AIRFLOW_CONFIG_HAS_CDC_EXPORT`, naming the export and the mode.
- `build_config_dag` raised on a config it could not build, which dropped every DAG of the file (the quickstart builds
  all its pipelines in one file); it now returns a DAG whose one task, `config`, fails naming the refusal, as
  `build_source_dags` does.
- A task folder (work, temp or stderr logs) that could not be created failed the task with a bare `OSError` and left
  the temp work folder of a diskless worker behind; it is now `RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE` and the temp
  folder is removed.
- The task log headline of a load or compaction of a schema-qualified table named the captured table (`dbo.orders`);
  it now names the warehouse table rivet loads (`dbo_orders`), as the task id does.
- Documentation: the task releases an export lock by an explicit unlock when it ends, so a process rivet left behind
  that holds a copy of the descriptor no longer keeps the lock (measured with a grandchild that kept it; before the
  documentation said the lock lasted until that process exits). A killed task process still leaves the lock to rivet.
  `lock_wait` is per lock: a `run` of the whole config takes one lock per export in turn and can wait up to the
  number of its exports times `lock_wait`.
- **Behaviour change.** Two tasks of two config directories that share one state directory and one relative
  `query_file` could both pass the owner check: it was a read, a check and a write of
  `.rivet_airflow_query_files.json` with nothing between them, so one task ran the other config's SQL and both ended
  green. The copy of the query files and the record are now made under one lock
  (`airflow/locks/state/query-files.lock`, waited for up to `lock_wait`, then `RIVET_AIRFLOW_EXPORT_BUSY`, retryable);
  a config with no `query_file` never takes it.
- **Behaviour change.** Under git-sync (`dags/repo -> rev-<sha>`) the first revision flip made every task of a config
  with a `query_file` refuse for good, naming "two config directories" and the remedy "separate state directories",
  which throws away the stored progress. The owner is now the config directory as the DAG gave it (`dags/repo`, the
  name the copy of the config already uses), so a new revision of the same path is the same owner. The refusal for a
  real stranger is unchanged and now also names the record to delete when the owner is an earlier revision of this
  config or is gone. **Upgrade:** a record written by an earlier version holds the resolved directory
  (`.../rev-<sha>`); it is still read as this config's while the link points at that directory, and the first task
  after the upgrade rewrites it to the DAG's path. A state directory whose link was flipped before any task ran on the
  new version is refused once, naming the file: delete `.rivet_airflow_query_files.json` in the state directory and the
  next task claims the path (tables and progress are not touched). Measured: a record written by the previous release
  with the link on `rev-a`, then the link on `rev-b` and the new version, is refused; after deleting the file the run
  succeeds and runs `rev-b`'s SQL.
- **Behaviour change.** A task ending no longer removes the plan folder of a run that is in progress. Every task's
  cleanup removed any empty `plans/<run_id>/` folder, including the one another task of the same DAG run had just
  created for its `rivet plan --output`, so that apply failed with "output unwritable" and was retried or lost, by
  timing. A run folder is now removed only when nothing in it, and the folder itself, changed in the 24 h before the
  cleanup (the apply touches its folder on every use). **Upgrade:** nothing is stored and nothing to migrate; an empty
  folder an earlier version left stays for up to 24 h longer, then the next task's cleanup removes it.
- **Behaviour change.** A worker's `RIVET_STATE_URL=sqlite:<path>` that the task did not pass on was dropped silently:
  rivet ran on an empty `.rivet_state.db` in `state_dir`, so an incremental export read from the start again and a CDC
  stream re-anchored (measured with rivet 0.32.2 as the oracle: the worker's file held the cursor, the run did not see
  it). It is now refused before rivet starts, as a PostgreSQL state already was (`RIVET_AIRFLOW_STATE_ENV_NOT_PASSED`);
  the remedy is `env_passthrough=["RIVET_STATE_URL"]` (rivet then opens that file), or `env` / `env_from_connections`,
  or unset the variable on the worker. A `sqlite:` state the task passes on is checked where rivet opens it: the
  "state left beside the config" check looks for the named file (`RIVET_AIRFLOW_STATE_BESIDE_CONFIG` names it) instead
  of `state_dir/.rivet_state.db`, and the single-host warning and refusal name it. `RIVET_STATE_URL` is classified by
  rivet's scheme rule (`postgres://`, `postgresql://`, `sqlite:`): a worker value such as `postgres-state.db`, which
  rivet would refuse as an unsupported scheme and which was refused here as PostgreSQL, is no longer refused here.

- **Behaviour change.** Messages that named the wrong thing now name the right one. (1) The Slack title takes its
  `final` / `retryable` word and code from the error that decided the task, not from the first failed unit: a
  final refusal was titled `crashed (retryable)` when an earlier unit had crashed. (2) `run`, `cdc_run` and `apply`
  read rivet 0.32.2's `skip_reason`: a skipped export says why in its line, its headline and the XCom
  `skip_reason`, and a `compact` of several skipped tables gives the reasons (it said `compact skipped: None`).
  (3) A whole-config run takes one lock per export: a `BUSY` headline names the lock that timed out and a success
  headline sums every wait. (4) The stop text of a `cdc_run` task says `rivet run` (there is no `rivet cdc_run`).
  (5) A crash with no Airflow try left (`retries=0`) is an `AirflowFailException` with `crashed_retry` false and
  does not claim a retry. (6) A successful `load` / `compact` whose `per_table` is empty is recorded as
  `result_malformed` in `degraded`. No state or table written before the upgrade is read differently; a DAG that
  filters Slack titles by the old word, or reads `crashed_retry` on a `retries=0` crash, sees the new value.

- **Behaviour change.** A SQL Server or Oracle `connection_url` percent-encoded the database, but rivet reads that URL
  path as written, so `my db` reached rivet as `my%20db` and the load failed with a login error naming another
  database. The database is now written as is for those two schemes, and PostgreSQL, MySQL and MongoDB stay encoded. A
  name holding `@`, `?` or `#` (and `/` on Oracle) is refused with `RIVET_AIRFLOW_CONNECTION_UNSUPPORTED`: rename the
  database. A SQL Server connection whose host is an IPv6 literal with no port gets `:1433` (rivet read `[::1]` as port
  `1]`). Measured live against SQL Server and by rivet's URL parsers.
- odbc.ini is read as unixODBC reads it (`isql -v` measured): a data source name matches in any case, the first section
  of a name and the first value of a key win, an indented `[name` is a header once a section is open, `;` and `#`
  start comments, and a file whose first line of substance is no header is refused naming the file. A stray latin-1
  byte in another data source no longer refuses the file; a byte in the chosen one is refused naming the data source.
  A port above 65535 or written in non-ASCII digits is refused; an IPv6 `Server` / `ServerName` is read.
- A missing or unreadable odbc.ini was reported as "no data source": the refusal now says the file does not exist on
  this worker or cannot be read, and names the remedy (put a readable odbc.ini there, or correct the id).
- The password of a data source read from odbc.ini is masked in the task log.
- The key files of a GCP or Snowflake Connection were named after the Connection id (`gcp-<id>.json`), so an id with
  `/` or `..`, or one of 250 characters, wrote outside the private folder or failed. The files are `gcp.json` and
  `snowflake.p8` (one Connection per kind, so no name is shared).
- The copy of a config with a long file name (about 250 bytes or more) failed with `File name too long`; the stem is
  now cut by bytes, and the hash keeps two long names apart. Names under the limit are unchanged.

## 0.3.0 (2026-10-24)

Against rivet 0.32.2 (the minimum) and the contract of ADR-0039 at rivet 0.32.2.

### Added

- `build_source_dags`: one DAG per named database, paused at creation. Until `<config_dir>/<name>.yaml` exists its one
  task, `init` (`RivetInitOperator`), creates the source's state database, runs `rivet init` and `rivet check`, refuses
  a config that writes where another source's does, and writes the file; the next parse builds the CDC or batch DAG
  from it, a stream per CDC export (one over all tables on MySQL and PostgreSQL's `public`, one per table on SQL Server,
  Oracle, MongoDB and other PostgreSQL schemas, each in its own group). A name is an Airflow Connection id, else a data
  source of odbc.ini.
- `env_from_connections` takes `{"conn_id", "database", "odbc_ini", "dsn"}`: another database on the Connection's
  server, and the odbc.ini data source `dsn` (default the id) when no Connection has the id: MySQL, PostgreSQL, SQL
  Server (`Server = [tcp:]host[,port]`, a SQL login; Windows / Entra sign-in and named instances refused) and Oracle
  (`ServerName = [//]host[:port]/service`; a tnsnames.ora alias refused) drivers. A MongoDB ODBC data source is
  refused: its driver speaks the BI Connector's MySQL protocol.

- `quickstart/`: Docker Compose stacks for Airflow 2.10.5 and 3.3.2 with rivet and this provider, demo MySQL and
  PostgreSQL sources ready for CDC, MinIO and ClickHouse, and four pipelines (CDC and batch per source) built from
  `rivet init` configs; guide in `docs/quickstart.md`.
- A docs site (mdBook on GitHub Pages, https://panchenkoai.github.io/airflow-provider-rivet/) with a command builder
  that writes every command to add your own database as a pipeline of the quickstart stack (`docs/your-database.md`).

### Changed

- `RivetInitOperator` (new in this release) takes only its own parameters: `config`, `state_dir`, `rivet_bin`, the
  environment parameters and `mode` / `source_env` / `init_args`; `build_source_dags` gives the run tasks the rest of
  `operator_kwargs` (#90).
- Internal, no change of behaviour (#88): rivet's result is read by `reading.Reading`, apart from the process; the
  state-directory layout, the payload of a task rivet never started, the Connection lookup and each command's lock are
  each defined once.

### Fixed

- `RivetLoadOperator` and `RivetCompactOperator` passed `table` to `rivet load --table` as written, so a schema-qualified
  name copied from a config `rivet init` wrote (`table: dbo.orders` on SQL Server, Oracle, PostgreSQL outside
  `public`) was refused by rivet 0.32.2 (`RIVET_CLI_TABLE_UNKNOWN`) on every `build_cdc_dag` load. The table is now
  passed by its warehouse name, the dot folded to `_` (`dbo_orders`), and its table lock is taken under that name.
  Found by the pre-release stand (SQL Server CDC on BigQuery, Airflow 3.3.2 and 2.10.5).
- A `run` of the whole config (no `export`) took a lock of its own (`locks/run/<config>`) and a run of one of its exports
  `locks/run/<export>`, so the two started side by side and rivet's lease refused one as busy. The whole config now takes
  every export's run lock, in one sorted order, and rivet inherits them all. Measured with a test that held the whole
  config's lock and started an export run with `lock_wait=0`: it ran, now it is `RIVET_AIRFLOW_EXPORT_BUSY`.

## 0.2.0 (2026-10-22)

Against rivet 0.32.2 (the minimum) and the contract of ADR-0039 at rivet 0.32.2.

### Added

- `rivet_notifications=True` keeps rivet's own `notifications:` on: the operator then does not pass `--no-notify` and
  does not warn about the block. The default is unchanged (rivet's notifications off where the binary can turn them off).
- `single_host=True` declares a deployment with one worker, where SQLite state is allowed under an executor that could
  spread tasks over several hosts (see Changed).
- The per_table digest of `rivet load` / `rivet compact` (rivet >= 0.32.2, ADR-0039 D3) in the task log: the headline
  sums rows, tables, warehouse jobs and bytes billed; one line per table gives a compact's rows inserted / updated /
  deleted and the base's rows after, a load's Parquet parts and source runs, the job ids and the bytes billed. A value
  rivet did not return is left out, never shown as 0. The `rivet.unit` record carries it as `digest` (#63).
- XCom units carry `target` and `buffer`, the warehouse objects a load or compact unit wrote and read, as rivet names
  them (the contract's `xcom_unit*.json`); null for a run or apply unit and on a binary whose result has no names.
- A load / compact task's headline names the warehouse table (`project.dataset.table`): rivet's own name when its
  result has one, else the config's `load:` block, marked `(from config)` (degradation `load_digest`).
- A task that waited for the export's lock logs when it takes it (`took the lock of ... after N s`), and its headline
  gives the time after the wait apart from the wait (#63).
- rivet 0.32.2's codes: `RIVET_STATE_LOCK_TIMEOUT` (rivet's `--lock-wait` ran out) is retried and reads `BUSY`, like
  the package's own `RIVET_AIRFLOW_EXPORT_BUSY` and rivet's other lease stops; `RIVET_LOAD_BLOCK_MISSING`,
  `RIVET_SOURCE_CDC_CHECKPOINT_SHARED` and `RIVET_INIT_CDC_NAME_TAKEN` are final (docs/retries.md).

### Changed

- **Minimum rivet 0.32.2** (`rivet-cli>=0.32.2`); an older binary is refused before it starts
  (`RIVET_AIRFLOW_BINARY_TOO_OLD`).
- SQLite state is refused under an executor that may run tasks on several hosts (Celery, Kubernetes, Edge): a task on
  another worker started from an empty state and re-read every table (`RIVET_AIRFLOW_STATE_SQLITE_MULTI_HOST`).
  `single_host=True` declares one host.
- The degradation `state_url_sqlite` is gone: the config's copy in `state_dir` is how every relative path of the
  config (its SQLite state, a checkpoint, a query file, a local destination) lands there, on every rivet, and is not a
  fallback. Nothing moves.
- The task log is shorter: a one-step task whose step took the task's time has no step line, and "this binary lacks"
  is written at DEBUG, not on every task (#62).
- XCom `rivet_version` holds the whole version line (`0.32.1 (3f337e9e3)`), not only the number.
- README Quickstart: `rivet init` with `RIVET_STATE_URL=sqlite:` (rivet 0.32.2) into the state directory, the
  Connection, a scheduled DAG, where the Parquet lands. The docs now say that a relative local `destination.path`
  lands under `state_dir` (rivet 0.32 anchors it to the config's directory), not under `cwd`, and how rivet 0.32.2's
  `init` checkpoint (`./cdc/<stem>_<export>.ckpt`) and its `.owner` record sit there.

### Fixed

- Under git-sync (the DAG folder a symlink `repo -> rev-<sha>` swapped on every sync), the config's copy in state_dir
  and the lock of a task without an export are named by the path the DAG gave, not the symlink-resolved one. A sync
  left the previous copy behind, still naming the CDC checkpoint, and rivet 0.32.2 refuses a checkpoint another config
  still names (`RIVET_SOURCE_CDC_CHECKPOINT_SHARED`): every CDC stream would have stopped at the first sync.
  Under git-sync, upgrade the provider together with or before rivet 0.32.2: provider 0.1.0 with rivet 0.32.2 is
  refused at the first sync with `[RIVET_SOURCE_CDC_CHECKPOINT_SHARED] cdc: checkpoint '<state_dir>/cdc/<stem>_<export>.ckpt'
  belongs to export '<export>' of config '<state_dir>/<stem>.<8 hex>.yaml', which still reads it; ...`. To clear it,
  install 0.2.0, delete the provider's old copy the message names (`<state_dir>/<stem>.<8 hex>.yaml`; never the
  checkpoint or its `.owner`) and clear the task: the stream continues from its checkpoint.
- On PostgreSQL state, a task whose upstream rivet task ran on another host (another state_dir marker) is no longer
  refused `RIVET_AIRFLOW_STATE_DIR_DIFFERS`: with two Celery workers, each with its own state_dir, a load landing on
  the other host than its extract failed without a retry, in the deployment docs/state.md recommends for several
  workers (measured by the live gate's multi-host leg). SQLite state is still refused.

## 0.1.0 (2026-10-18)

First release, against rivet 0.32.0 and the contract of ADR-0039; Python 3.12+, Airflow 2.10 and 3.x.

- Depends on `rivet-cli>=0.32.0`, which installs the rivet binary; without `rivet` on the worker's
  `PATH` the operators run the binary it installed into Airflow's environment.

- Operators: `RivetApplyOperator`, `RivetRunOperator`, `RivetCdcRunOperator`, `RivetLoadOperator`,
  `RivetCompactOperator`, `RivetPlanOperator`; one invocation module builds argv and env, runs
  the process, reads its outputs and classifies the result.
- DAG builders: `build_batch_dag` (plan, then apply / load / compact groups with per-table
  edges and ordered waves) and `build_cdc_dag` (one run task, load and compact per table).
- Retries by the contract: a printed retryable failure is retried, exits 1 and 3-6 are not, an
  exit 2 with no error object is not, a kill is retried under its own budget.
- Preflight: binary present and at least 0.32.0, state location by deployment (a pod needs
  PostgreSQL state and refuses CDC), state directory checks, a warning for `notifications:`.
- Secrecy: XCom and the task log never carry the error message; raw stderr goes to a file.
- `slack_failure_callback` for the Slack provider: a one-line title per failed task,
  `dag.task — <rivet code> (final|retryable)` (else the exception's class), with the run id and
  the task-log link; with a bot token and `channel=` the error text (rivet's error line for the
  failed step, else the exception's message; through Airflow's secrets masker, capped) is a code
  block in its thread; with an incoming webhook, title and error text are one message. The task
  log says what was sent and what Slack answered. Setup guide `docs/slack.md`, test DAGs
  `examples/rivet_slack_alerts.py`.
- `connections=[conn_id, ...]` on every operator: storage and warehouse credentials from Airflow
  Connections of kind gcp, aws, azure, snowflake and clickhouse (the connection type, or the
  extra `rivet_kind`); key files are written `0600` into a private folder removed when the task
  ends, and an unknown kind or two Connections of one kind are refused before rivet starts.
  ("Storage and warehouse connections")
- Every fallback taken against a binary that lacks a contract feature is recorded as
  `degraded` in the task's result and listed in the README.

Changed before the first release, after review (see the README sections named):

- The task log is readable: one headline per task with the outcome first (`OK`, `SKIPPED`,
  `REFUSED`, `FAILED`, `CRASHED`, `STOPPED`, `BUSY`), counts, duration and run id; one line per
  rivet step; `note` lines for degradations and single-host SQLite. A successful task's lines
  were raw JSON and red in the Airflow UI (argv held `--json-errors`); argv and the JSON records
  are now at DEBUG. ("Reading the task log")
- A retry after the task process died past a successful `rivet apply` no longer applies the plan
  again: a `mode: full` export was extracted twice and an incremental one was refused
  `RIVET_PLAN_ARTIFACT_STALE` (a failed task, its load skipped). rivet 0.32.0, the minimum, answers
  the replay itself (a full plan: `already_applied` with the run that applied it; an incremental
  one reads from the cursor its own apply moved), so the package's own record of the apply beside
  the sealed plan and its search of `rivet metrics` are gone, as is the `apply_summary` fallback:
  every apply reads its unit from `apply --summary-output`. ("Retries")
- A failure Airflow will not try again (no try left) is logged at ERROR, also when rivet called it retryable, a
  crash under the crash budget or a busy lock; WARNING stays for a failure Airflow retries.
- rivet 0.32's own answer to a replay of an applied point-in-time plan (`per_export[].status:
  already_applied`, the answering run's `run_id` and counts) is a success with that run's unit,
  logged `SKIPPED: an earlier try already applied this plan`; the word read as `failed` before. The contract test now
  requires every status word of rivet's `run_entry_*.json` fixtures to be known.
- Two tries of one export no longer run rivet at once: every task but `plan` holds a per-export
  (per-table for a load with `--table`) lock file whose descriptor rivet inherits, so a rivet that
  outlives its task keeps it; a task that finds it held for `lock_wait` seconds starts no rivet and
  is retried (`RIVET_AIRFLOW_EXPORT_BUSY`). The degraded per-table load lock was freed when the task
  process died while its rivet ran on. On Linux rivet gets SIGTERM when its task process dies.
  ("Overlap")
- rivet's busy refusals `RIVET_STATE_RUN_IN_PROGRESS` and `RIVET_LOAD_TABLE_BUSY` (exit 5, "wait,
  then repeat") are retried instead of failing the task. ("Retries")
- **A DAG run with a failed task is a failed run.** Both builders end in a `watcher` task
  (`one_failed`). A failed `plan` blocks every extract; a failed CDC `run` blocks every load and
  compaction (`load.T` was `all_done`); extract tasks are `all_success` and ordering goes through
  no-op tasks (`apply.wave_<n>_done`, new `apply.after_<export>`). ("DAG builders")
- A multi-wave batch DAG no longer fails on Airflow 2.10 when an upstream published no XCom.
- A relative `query_file` stays relative and the file is copied beside the config's copy; it was
  rewritten to an absolute path, which rivet refuses. The copy is named
  `<name>.<hash of the source path>.yaml`. State or a CDC checkpoint left beside the original
  config is refused (`RIVET_AIRFLOW_STATE_BESIDE_CONFIG`, `RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG`,
  `RIVET_AIRFLOW_QUERY_FILE`). ("Local worker setup guide")
- The subprocess gets an allow-listed environment instead of the worker's; `env_passthrough`
  and `cloud_credentials` extend it. `env` is no longer a templated field. ("Secrets")
- Raw stderr is never written to the worker's own stderr; without a state directory it goes to
  a private temp directory (`stderr_temp`). Log files are `0600` in `0700` directories, under
  `logs/<dag_id>/<task_id>/`, and only the newest `log_keep` tries of a task are kept. ("Secrets")
- Exit 0 with a failed unit in the summary fails the task (`exit_zero_failed_unit`); a malformed
  error object or result entry falls back to the exit-code table (`result_malformed`) instead of
  raising; the error line is searched in the last 1 MiB of stderr, not the last 200 lines.
- The crashed-budget ledger fails closed (`crashed_ledger`) and is keyed by `max_tries`, so
  lowering `retries` cannot reset it. ("Retries")
- `RivetPlanOperator` swaps the layout file in only when a builder can read it.
- Every path component made from a DAG id, task id, run id or export name is unique to that
  name: a name that is not one lower-case word of safe characters gets a hash of the exact name
  appended. Two exports or two DAGs whose names differed only in replaced characters shared one
  sealed plan, so one export applied the other's plan and was never extracted. `apply` also
  refuses an artifact that records another export (`RIVET_AIRFLOW_PLAN_ARTIFACT_FOREIGN`).
  ("Local worker setup guide")
- A sealed plan belongs to one task, one config and one export: its name carries the task id
  and a digest of the config's path, the config's bytes and the export's query file. Two apply
  tasks of one DAG run with two configs and one export name shared `plans/<run>/<export>.json`,
  so the second applied the first config's plan and was never extracted. `apply` refuses an
  artifact whose `export_name` or `config_path` is missing or not the task's own, expired or
  not. The scratch file of `RivetPlanOperator` is no longer shared by two DAGs that refresh
  one layout file. ("Local worker setup guide")
- A task's log folder is `logs/<dag_id>/<task_id>-<hash>/` for every task id. Retention looks
  only there: files of an older layout are never pruned or deleted (on a file system that
  ignores case, DAG `sales` removed log files of DAG `Sales`). ("Upgrading a state directory")
- A `RIVET_STATE_URL` in the worker's environment that rivet would use (it starts with
  `postgres`) and that the task would not pass to rivet is refused before rivet starts
  (`RIVET_AIRFLOW_STATE_ENV_NOT_PASSED`). A declared value, also an empty one, is not refused.
- The README said a Snowflake or ClickHouse compact task "is skipped"; on rivet 0.31.0 it ends
  `compacted` having merged nothing. It now says so, documents `build_cdc_dag(compact=False)` for
  those warehouses, and names every operator and builder parameter (a test holds the lists to the
  signatures). ("Storage and warehouse connections", "DAG builders", "Operators")
- `build_batch_dag(exports=[])` raises `ValueError`; the watcher carries no failure callback, so
  a callback in `default_args` fires once per failed task.
- The config is read as rivet reads it. `${name}` is resolved from `-p` and the task's env before
  the guards look at `mode`, `name` and `cdc.checkpoint` (a templated CDC mode passed the
  CDC-on-pod guard; a templated checkpoint was looked for under its literal name); an unresolved
  mode counts as `cdc`, an unresolved name or checkpoint is refused
  (`RIVET_AIRFLOW_CONFIG_UNRESOLVED`). Scalars follow serde_yaml_ng: `08` / `09` no longer crash
  the preflight, `017` is not 15, and `name: 2024` is found. The single-export copy for load /
  compact is cut out of the original text instead of re-serialised, so a quoted `'${SECRET}'`
  keeps its quotes; a text that cannot be cut safely is refused
  (`RIVET_AIRFLOW_CONFIG_NARROW_UNSAFE`). (D06, D07, D09)
- `connection_url`: a password without a login, IPv6 hosts, Oracle `service_name`, an encoded
  database name. The version has one source, `airflow_provider_rivet/__init__.py`.
- `slack_failure_callback` on a mapped task reports its own index's code and class; it said "no
  rivet result was published" because the XCom pull returned every index's payload.
- DAG builders: every rivet task is `all_success` whatever `default_args` says, and a
  `trigger_rule` in `operator_kwargs` is refused (with `all_done`, load and compact ran after a
  refused drain); user `default_args` are merged over the builders' `retries=2`; a bare string
  for `exports`, `compact_exports` or `tables` is refused; a name that is no ASCII task id
  (`daily orders`, `orders:v2`, `заказы`) gets a sanitised task id with a hash and keeps its real name;
  in a wave, each heavy export runs alone and the cheap ones after them, like `rivet apply`.
  ("DAG builders")
- On Airflow 3 the exceptions are imported from `airflow.sdk.exceptions`, not the deprecated
  `airflow.exceptions`.
- A clear of a finished `RivetApplyOperator` plans again instead of replaying a sealed plan whose
  cursor the successful apply already moved (rivet refused it `RIVET_PLAN_ARTIFACT_STALE` on
  every clear for 24 h): the artifact is named by the try series (`max_tries`). (D04)
- `RivetPlanOperator` and `build_batch_dag` read a plan of one export, which rivet prints as a
  bare object with no campaign; it was a `KeyError` and an `internal` failure. (D10)
- The sealed plan artifact is mode `0600` whatever rivet's umask, as the README said. (D38)
- Expired plan artifacts and crashed ledgers untouched for 24 h are pruned. (D33)
- An apply whose counts come from `rivet metrics --json` reports the row's status: a
  `skip_empty` export that delivered nothing is `skipped` with its `skip_reason`. (D31)

The environment built from Connections, after the 2026-10 bug hunt (`connections.build_environment`
is now the one place rivet's environment is assembled; README "Storage and warehouse connections"):

- A storage Connection that supplies a credential replaces the worker's variables of its kind
  (`cloud_credentials`, `env_passthrough`): the worker's `AWS_SESSION_TOKEN` no longer rides beside
  a Connection's static keys, nor its Azure account key beside a Connection's SAS token. (D12)
- An AWS Connection with `role_arn`, `assume_role_*`, `profile_name` or keys in extras is refused
  (`RIVET_AIRFLOW_CONNECTION_UNSUPPORTED`) instead of running as the worker's identity. (D13)
- Snowflake: with a private key, the Connection's password reaches `snow` as
  `PRIVATE_KEY_PASSPHRASE` (D14); a base64 `private_key_content` is decoded to PEM, and content
  that is neither is refused (D15); the extra `region` is written to the `snow` connection (D19);
  `config.toml` is written as TOML, so a non-BMP or control character in any field reads back
  unchanged (D20).
- `connection_url` maps the standard extras with a URL form (PostgreSQL `sslmode`, MongoDB `srv`,
  `authSource`, ...) and refuses `iam`, `redshift`, `unix_socket` (D21); only a real IPv6 literal
  is bracketed, with its zone encoded as `%25` (D23).
- A ClickHouse Connection without a host is refused (`RIVET_AIRFLOW_CONNECTION_INCOMPLETE`)
  instead of becoming `http://None`. (D22)
- On a binary without `apply --summary-output`, an apply's counts come from its own run (rivet's run id with this
  apply's pid), not the export's newest `rivet metrics` row, which may be another process's run.
- A load/compact of a config whose export item ends in an alias (`destination: *s3`) narrows the config
  instead of refusing it `RIVET_AIRFLOW_CONFIG_NARROW_UNSAFE` ("shares its last line with other text").
- A rivet child whose task process died before the parent-death signal took effect stops itself with SIGKILL;
  its SIGTERM ran the inherited Airflow 3 handler, which returns, and the child went on to run rivet as an orphan.
- A database Connection without a host is refused (`RIVET_AIRFLOW_CONNECTION_INCOMPLETE`) like a ClickHouse one;
  it became `postgresql://u:p@/d` and the driver dialled its default socket or host. One check, in `url_host`.
- README: an Azure config reads `account_name: ${AZURE_STORAGE_ACCOUNT}`. (D32)
- A Connection id no backend defines (`env_from_connections`, `connections`) is refused,
  `RIVET_AIRFLOW_CONNECTION_MISSING`, with the refusal in XCom; it was retried with no XCom.
- A config that is not UTF-8, nests too deep, holds a scalar Python cannot convert, or whose
  `exports` is not a list of mappings with a scalar `name` (read as its text: `name: 2024` is the
  export `2024`), is refused `RIVET_AIRFLOW_CONFIG_UNREADABLE`; it crashed with a traceback and
  was retried. The Connection resolution reads the config through the same reader, with `${...}`
  resolved from `-p` and the task's env, so a templated `load.password_env` / `load.connection`
  names the variable rivet reads.
- A rivet binary whose `--version` or `<sub> --help` probe fails or times out, in the preflight
  or while argv is built, is refused `RIVET_AIRFLOW_BINARY_MISSING` with the refusal in XCom; it
  raised a raw `RuntimeError` / `TimeoutExpired` and was retried.
- `on_kill` only sends SIGTERM; the step that started rivet reaps it and kills it after 30 s.
  It used to wait inside Airflow's SIGTERM handler on the lock the interrupted `wait` held, so
  the task hung until the supervisor's SIGKILL and its secrets folder was never removed.
- A stop Airflow requests while no rivet process runs (between `rivet plan` and `rivet apply`, or
  before the first step) keeps every later step from starting: the task fails with a retryable
  error and `stopped_before` in XCom. On Airflow 3, whose SIGTERM handler returns, the next step
  used to start rivet and run it to completion after the stop. (D40)
- rivet's stderr is cut into lines at `\n` only: a `--json-errors` line whose message holds
  U+2028, U+2029 or U+0085 was cut apart, so a retryable failure lost its code and its retry.
  A stderr line that starts with `{` and is not JSON is recorded as `result_malformed`.
- A summary file that is missing (`result_missing`) or not a JSON object (`result_malformed`)
  after an exit-0 process is recorded in `degraded`. ("Works today / needs a newer rivet")
- Live gate (`python -m gate`, not part of the package): the warehouse leg is graded by values a
  second client reads back (google-cloud-bigquery, snowflake-connector-python, ClickHouse HTTP)
  against the source, per warehouse, mode and table; it printed an inventory and graded nothing.
  Only the BigQuery batch compaction may not be skipped; the cloud cleanup lists again and fails
  on a leftover; the Snowflake sweep drops only the gate's own schema shape, quoted; the run tag
  names the compose project and image; the `Live gate` workflow takes the `-glibc2.28` asset or
  the ghcr.io image, which start on Debian 12.
- README "Connections and secrets: recommended setup": keyless GCP (Workload Identity, a Connection
  with only `project`), Google Secret Manager as the secrets backend for keys and passwords, a
  metastore with a Fernet key, and `AIRFLOW_CONN_*` variables last; the IAM grants, and what the
  operator does with a key file.
- Live gate: every stack runs with random passwords and a Fernet key of its own (the source and
  state password `rivet` and the metastore's `airflow` made Airflow mask those words in every task
  log, `/home/***/`), graded by `hygiene/*` cells. `--connections gsm` serves the Connections from
  Google Secret Manager through a reader limited to the gate's secrets, `--gcp-auth adc` runs
  rivet keyless as the containers' identity; each has cells proving where the Connection came
  from, and the cleanup and sweep delete the secrets.
- Documentation: the README is a front page (the flow picture with rivet inside Airflow, badges,
  how the operators work, install, one example) and links the pages under `docs/`: operators,
  DAG builders, retries, state, connections and secrets, Slack alerts, capabilities, overlap and
  limits, development. The setup-guide link the operators print points at `docs/state.md`.
