# Add your own database

The [quickstart](quickstart.md) runs four pipelines on demo databases. This page gives the commands that add your
own MySQL or PostgreSQL database as one more pipeline in the same stack: CDC or batch, into the stack's MinIO and
ClickHouse or into your own S3 bucket and ClickHouse.

**Command builder.** The commands below are one worked example: a PostgreSQL database `billing` on `db.internal`, the
tables `orders` and `customers`, a batch pipeline `billing_batch`. For your own values, fill in the form on the
[docs site](https://rivet-lab.github.io/airflow-provider-rivet/your-database.html): every command on that page is
rewritten with them, ready to copy. Here, on GitHub, there is no form: change the example's names and addresses by hand.

<div id="af-builder"></div>

---

## 1. The stack

```bash
git clone --depth 1 https://github.com/rivet-lab/airflow-provider-rivet.git
cd airflow-provider-rivet/quickstart/airflow-3.3
docker compose up -d --build --wait      # then http://localhost:18080, airflow / airflow
DC="docker compose"                      # the commands below run `$DC exec …` in this folder, in bash
```

Skip this if the stack from the [quickstart](quickstart.md) is up: run the commands below in its folder.

## 2. Your database: grants

Run on your database, as an administrator: it creates the role (or user) the pipeline reads with, without a password in
any command line (PostgreSQL asks for it in `psql`; for MySQL put it in the statement, in the client's own session),
and grants it what the mode needs. The containers must reach its host: a database on your own machine is
`host.docker.internal`.

```sql
-- On db.internal, as an administrator, in database billing
DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rivet') THEN CREATE ROLE rivet LOGIN; END IF; END $$;
-- psql asks for the password, so it is in no command line:
\password rivet
GRANT USAGE ON SCHEMA public TO rivet;
GRANT SELECT ON public.orders, public.customers TO rivet;
```

## 3. The source Connection

The password is read from the terminal, never typed into a command line:

```bash
read -rsp 'Source DB password: ' DB_PASSWORD && echo && export DB_PASSWORD
$DC exec -T -e DB_PASSWORD airflow-scheduler bash -c 'airflow connections add rivet_billing --conn-type postgres \
  --conn-host db.internal --conn-port 5432 --conn-schema billing --conn-login rivet --conn-password "$DB_PASSWORD"'
```

## 4. The pipeline's state, bucket and warehouse

Each pipeline has its own state database, bucket, ClickHouse database and state directory: its cursors and CDC
checkpoint belong to it alone, and two sources with the same table names never share a folder or a table.

The state database, its Connection and its directory:

```bash
$DC exec -T rivet-state createdb -U rivet rivet_state_billing_batch
$DC exec -T airflow-scheduler airflow connections add rivet_state_billing_batch --conn-type postgres --conn-host rivet-state --conn-port 5432 \
  --conn-schema rivet_state_billing_batch --conn-login rivet --conn-password rivet_state_demo \
  --conn-extra '{"rivet_params": "sslmode=disable"}'
$DC exec -T airflow-scheduler mkdir -p /opt/airflow/rivet-state/billing_batch
```

The bucket:

```bash
$DC exec -T -e MC_HOST_q=http://rivet:rivet_minio_demo@localhost:9000 minio mc mb --ignore-existing q/billing-batch
```

The ClickHouse database:

```bash
$DC exec -T clickhouse clickhouse-client --user loader --password rivet_clickhouse_demo -q "CREATE DATABASE IF NOT EXISTS billing_batch"
```

## 5. The config, generated from the live database

`rivet init` runs inside the Airflow container, reads your tables and writes <code data-af="CONFIG_PATH">dags/rivet/billing_batch.yaml</code>, with its key
recorded in the pipeline's own state:

```bash
$DC exec -T airflow-scheduler bash -c '
  export RIVET_SOURCE_URL="$(python -W ignore -c "from airflow.models import Connection; from airflow_provider_rivet.connections import connection_url; print(connection_url(Connection.get_connection_from_secrets(\"rivet_billing\")))" | tail -n 1)"
  export RIVET_STATE_URL="postgresql://rivet:rivet_state_demo@rivet-state:5432/rivet_state_billing_batch?sslmode=disable"
  cd /opt/airflow/dags/rivet && rivet init --source-env RIVET_SOURCE_URL --tls disable --mode incremental \
    --include orders customers --s3-bucket billing-batch --s3-region us-east-1 \
    --clickhouse-url http://clickhouse:8123 --clickhouse-database billing_batch --clickhouse-user loader -o billing_batch.yaml'
# rivet 0.33 and later refuses a plain-http ClickHouse URL that is not loopback; this stack is a closed network (a ClickHouse on a real network needs https://)
$DC exec -T airflow-scheduler sed -i 's|^  url: http://.*|&\n  allow_plaintext: true|' /opt/airflow/dags/rivet/billing_batch.yaml
# batch reads rows whose cursor moved: updates only with an updated_at cursor, deletes never (use mode cdc for those)
# A batch export reads a query: declare its key, so a load never depends on a key only this state holds (rivet#679)
$DC exec -T airflow-scheduler sed -i 's/^  pk: auto .*/  pk: [id]/' /opt/airflow/dags/rivet/billing_batch.yaml
```

The `sed` after `rivet init` adds `allow_plaintext: true` to the `load:` block: `rivet init` does not write it, and rivet 0.33 and
later refuses plain http to a ClickHouse host that is not loopback (`RIVET_CONFIG_REMOTE_PLAINTEXT`). It is for the closed network of
this stack; a ClickHouse on a real network needs an `https://` URL (the form's own-ClickHouse example), and then there is no such line.

Review the file before the first run: `rivet init` guesses partitions and modes from the tables (see
[rivet's config reference](https://rivet-lab.github.io/rivet/reference/config.html)).

**Batch and changes.** A batch pipeline (`--mode incremental`) reads the rows whose cursor column moved since the last
run. With a cursor such as `created_at`, which never changes after the insert, it sees new rows but not updates; it
needs an `updated_at` that moves on every update. It never sees deletes. For updates without such a column, and for
deletes, use `--mode cdc` (the CDC pipelines of the quickstart do).

## 6. The DAG

Add your line to the dict `PIPELINES` in `quickstart/dags/rivet_quickstart.py` (`../dags/rivet_quickstart.py` from the folder where the commands run), after the four demo lines:

```python
# quickstart/dags/rivet_quickstart.py (../dags/rivet_quickstart.py from the folder of the commands above)
PIPELINES = {
    # the four demo pipelines stay as they are
    "billing_batch": {"source": "rivet_billing"},  # your line
}
```

A config with a `mode: cdc` export becomes a CDC DAG (one stream, then a load per table); any other becomes a batch
DAG (an extract and a load per table). Then:

```bash
$DC exec -T airflow-scheduler airflow dags list-import-errors        # expect: No data found
$DC exec -T airflow-scheduler airflow dags list | grep rivet_billing_batch    # is_paused False: the stack creates DAGs unpaused, the first run starts by itself
```

The stack creates DAGs unpaused, so the DAG runs as soon as Airflow has read its file (up to 30 s).

## 7. Check the warehouse

After the first run of <code data-af="DAG">rivet_billing_batch</code>:

```bash
$DC exec -T clickhouse clickhouse-client --user loader --password rivet_clickhouse_demo -q "SELECT count() FROM billing_batch.orders"
$DC exec -T clickhouse clickhouse-client --user loader --password rivet_clickhouse_demo -q "SELECT count() FROM billing_batch.customers"
```

Each count should be the source table's row count. `<table>` in ClickHouse is a view with one row per key, the
latest version; a CDC table keeps a deleted key with `__is_deleted = 1`.

## Notes

- **Batch and the key.** A batch config reads each table through a `query:`, and for a `query:` export `rivet run`
  records no key, so the builder writes `pk: [<key>]` into the config instead of leaving `pk: auto`
  ([rivet#679](https://github.com/rivet-lab/rivet/issues/679)).
- **Your own bucket or ClickHouse** gets its own Connection, named in the pipeline's `PIPELINES` line (`storage`,
  `warehouse`). The demo pipelines keep the stack's MinIO and ClickHouse.
- **CeleryExecutor**: pick `airflow-worker` as the service that runs tasks.
- **ClickHouse** loading is a preview: [known limits](https://rivet-lab.github.io/rivet/recipes/clickhouse-load.html).
- What the builder's commands were proven with: every command for a PostgreSQL CDC pipeline on Airflow 3.3.2 and for
  a MySQL batch pipeline with its own ClickHouse Connection on Airflow 2.10.5 was run as generated against the
  quickstart stack, and the ClickHouse tables were compared with the source. The `s3` (AWS) bucket branch was not run.

<script src="your-database.js"></script>
