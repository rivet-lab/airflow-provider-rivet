# State on PostgreSQL in one step

> **Not in the 0.4.0 on PyPI.** The `rivet-state` compose service and the automatic creation of the state database (section 3) are not in 0.4.0: there a state database is created by hand, as `init` does for the builders. It is on `main` and ships with the next release.

SQLite state needs a directory; PostgreSQL state needs a server. This page gives the server as one compose service for
an Airflow you already run, and shows what the provider then creates by itself. Why PostgreSQL: it is the state a
Kubernetes pod and a several-host executor need ([State](state.md)).

## 1. The service

[`quickstart/rivet-state/docker-compose.yaml`](https://github.com/rivet-lab/airflow-provider-rivet/blob/main/quickstart/rivet-state/docker-compose.yaml)
is one `postgres:16` service named `rivet-state`, with a volume, a health check and a password you set. Add it to your
Airflow's compose file (Compose 2.20 or later):

```yaml
include:
  - path: ./rivet-state/docker-compose.yaml   # copy the folder beside your compose file
```

```bash
export RIVET_STATE_PASSWORD="$(openssl rand -hex 16)"   # keep it: the Connection below needs it
docker compose up -d --wait rivet-state
```

The service is on your Airflow's network, so `rivet-state:5432` is its address there; `127.0.0.1:15432` (`RIVET_STATE_PORT`)
is its address from the host, for an Airflow that does not run in Docker.

## 2. The Connection

One Connection for the server, `rivet_state`. Put it in the environment of every Airflow service (scheduler,
DAG processor, workers):

```yaml
AIRFLOW_CONN_RIVET_STATE: '{"conn_type": "postgres", "host": "rivet-state", "port": 5432, "schema": "rivet", "login": "rivet", "password": "<RIVET_STATE_PASSWORD>", "extra": {"rivet_params": "sslmode=disable"}}'
```

`sslmode=disable` is for the compose network; a server on a real network takes `require` or `verify-full`.

## 3. The databases

Each pipeline keeps its state in its own database on this server, so two sources never share cursors or a checkpoint.
You do not create them. A database a task names is created when its `state_dir` is new, the way SQLite state starts
with an empty directory:

- a DAG from [the sources file](dags-from-file.md) (`state_connection: rivet_state`) or `build_source_dags`: its `init`
  task creates `rivet_state_<name>`; when the config already exists there is no `init` task, and the first task in a new
  `state_dir` creates it, as for a hand-written DAG (the preflight task expects that and passes);
- a DAG you wrote with `build_config_dag` or the operators, with
  `env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state", "database": "rivet_state_billing"}}`: the first
  task that runs in a `state_dir` with no marker (`.rivet_airflow_marker`) creates it if it is missing.

Both need `psycopg2` on the worker and a role that may `CREATEDB`; the `rivet` role of the service may. Without them the
task is refused with `RIVET_AIRFLOW_STATE_DATABASE` and the line to run by hand.

**Why only a new directory.** Once a task has run in a `state_dir`, a missing state database means the state was lost
(dropped, or another server). Creating an empty one would start every export over and re-anchor a CDC stream with no
error, so such a task is not given a new database: the preflight names the missing one and the command to create it.

## Not automatic

- The state is not backed up. It holds cursors and the CDC position, so back up the `rivet-state-db` volume like any
  production database.
- rivet itself does not create a state database; the provider does it before rivet starts. A rivet that did it would
  also serve a pipeline run without Airflow: a proposal for the core, not a change here.
