# State on PostgreSQL in one step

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
You do not create them: the first run of a pipeline built from [the sources file](dags-from-file.md) (`state_connection:
rivet_state`) or by `build_source_dags` creates `rivet_state_<name>` if it is missing, in its `init` task. The `rivet`
role of the service owns the server, so it may create databases. A role of your own server needs `CREATEDB`; without
it the task is refused with `RIVET_AIRFLOW_STATE_DATABASE` and the line to run by hand.

A DAG you wrote by hand with `build_config_dag` has no `init` task, so create its database once:

```bash
docker compose exec -T rivet-state createdb -U rivet rivet_state_billing
```

and name it in the task: `env_from_connections={"RIVET_STATE_URL": {"conn_id": "rivet_state", "database": "rivet_state_billing"}}`.

## What is not automatic yet

- The database of a hand-written DAG (above): rivet itself does not create a state database, and only the `init` task
  of the builders does. A proposal for rivet, not a change here: `rivet` creating a missing state database when the
  URL names one the role may create.
- The state is not backed up. It holds cursors and the CDC position, so back up the `rivet-state-db` volume like any
  production database.
