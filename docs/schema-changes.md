# A column added in the source

What a CDC stream does when someone runs `ALTER TABLE ... ADD COLUMN` on a captured table. The provider adds nothing of its own here: the behaviour is rivet's, and the task ends as `rivet run` ends.

Python 3.11 and the schema-drift headline below need the next release; 0.4.0 needs Python 3.12+.

**Run** below means: tried against rivet 0.34.0 with a local Parquet destination and `until_current: true` (PostgreSQL and MySQL in a container, the rest on a MacBook). **Read** means taken from rivet's documentation (`docs/reference/cdc.md`, `cdc-failure-modes.md`) and not run by us.

## PostgreSQL and MySQL (run)

With the default `on_schema_drift: warn`, which a generated config keeps:

- the stream goes on; the first run after the ALTER writes a Parquet part with the new column, and the log has one WARN line, `added: <column>`;
- changes written before the ALTER read NULL in the new column, nothing is lost, and each change arrives once;
- a column dropped on PostgreSQL goes the same way: later parts have no column, earlier values stay where they were delivered.

With `on_schema_drift: fail` in the export:

- the run stops before the changes are acknowledged, rivet exit 4, the task's class `schema_drift`, no Airflow retry;
- every later run stops the same way until the export says `warn` (or `continue`), so the fix is a config edit, not a retry.

MySQL with `source.columns_from: grants` (run): any statement that names a captured table, `ADD COLUMN` and `ADD INDEX` too, stops the stream with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5, class `refusal`). A rerun stops again. The remedy is the re-baseline rivet's message prints (grant the columns, delete the checkpoint, move the destination files, delete the export's `cdc_snapshot` rows, start again).

## The warehouse (run, PostgreSQL source, ClickHouse and BigQuery, on the MacBook, rivet 0.34.0)

- `on_schema_drift: fail`: the run stops with exit 4 (`added: note`) before anything is written or loaded; the next `rivet load` says "up to date" and leaves the warehouse as it was.
- `warn`: the column reaches the warehouse. ClickHouse: `orders__changes` gets the column and the `orders` view is re-created with it. BigQuery: after `rivet load` the column is in the buffer table `orders__changes`, and in the base table `orders` only after `rivet compact`.
- Rows loaded before the ALTER read NULL. A second client (`clickhouse-client`, `bq query`) read the same rows as `psql` on the source, and a repeated run, load and compact changed nothing.
- ClickHouse needs `ALTER ADD COLUMN` for the loading user. Snowflake adds the column the same way in rivet's code (read, not run). The provider's live gate runs the MySQL case into BigQuery (`hot-ddl-open`, `hot-ddl-after`).

## SQL Server (run, on the MacBook, rivet 0.34.0)

- After `ALTER TABLE ... ADD note` the next run stops with `RIVET_SOURCE_CDC_PREREQUISITE` and writes nothing. `on_schema_drift` (`warn` or `fail`) makes no difference, a retry stops the same way, the checkpoint does not move.
- The cure is the documented one: enable CDC again with a second capture instance (`dbo_orders_v2`) over all columns and point `cdc.capture_instance` at it. With the old checkpoint that run stops with `RIVET_SOURCE_CDC_LOG_GAP` (exit 5): the new instance starts above the checkpoint and holds none of the earlier rows, which stay only in the old instance. After the re-baseline rivet's message prints, the files held the source's rows once each (the rows written before and after the ALTER), the table equalled the source, and the next run was clean.
- With `columns_from: grants` the old instance gives the same stop, and the message names the new column and prints the command that creates the new instance.

## PostgreSQL with `columns_from: grants` (run, on the MacBook, rivet 0.34.0)

- A column added under column-level grants (`GRANT SELECT (id, amount, status)`) is not delivered, and rivet says nothing: exit 0, no log line, no `RIVET_SOURCE_CDC_GRANTS_CHANGED`. The values of that column written before you grant it never arrive in the files, though the source holds them.
- Why no error: the readable set of the account did not change, so the check that raises `GRANTS_CHANGED` has nothing to see. rivet's documentation calls this fail-closed ("a column added later is not delivered until a grant covers it"); it does not promise a message. Under a table-level grant the new column is readable, the set changes, and rivet's documentation says the run stops with `GRANTS_CHANGED` (exit 2) (read, not run).
- After `GRANT SELECT (note)`: with `on_schema_drift: fail` the next run stops with exit 4 before writing, and repeats until `warn`; with `warn` the column arrives from then on, filled for rows changed after the grant, and an unchanged re-run writes nothing.

## MongoDB (run, on the MacBook, rivet 0.34.0)

Each document is one column, `document`, holding the JSON. The Parquet schema never changes, so there is no drift line under `warn` or `fail`; new and nested fields, and fields present only in later documents, arrive inside the JSON, each document once.

## Oracle (run, on the MacBook, Oracle 23ai Free, LogMiner, rivet 0.34.0)

- A change written before the ALTER and read after it stops the run. With `on_schema_drift: fail` it ends with exit 4 (`added NOTE`) before writing. With `warn` it ends with exit 5, `RIVET_SOURCE_CDC_UNDECODABLE` (LogMiner's dictionary mismatch), and a retry stops the same way with the checkpoint where it was.
- The remedy rivet prints is a re-baseline: delete the checkpoint, move the destination files out, delete the export's `cdc_snapshot` rows, give the export `initial: snapshot`. After it the snapshot (7 rows, with the new column) equalled the source and a repeat run did nothing.
- If everything was drained before the ALTER, only changes written after it are read, and the new column passes: with `fail` the run stops before writing (exit 4), with `warn` the rows arrive with the new column.
- Not run: `rivet load` for Oracle CDC (not available in this rivet version) and `columns_from: grants` (Oracle has no column-level grants).

A column that is renamed, or dropped and replaced by another, is refused on PostgreSQL and MySQL (`RIVET_SOURCE_CDC_UNDECODABLE`): the log looks the same for both.

## In an Airflow DAG (run, on the MacBook, provider 0.4.0, rivet 0.34.0, Airflow 3.3.2, PostgreSQL to ClickHouse)

- Default config: after `ADD COLUMN` the `run` and `load` tasks stay green, the new column is in ClickHouse (NULL for the rows written before it) and the table equals the source.
- `on_schema_drift: fail` in the config: `run` ends red as `FAILED schema_drift, final`, `load` is `upstream_failed`, and there is only one attempt. 0.4.0 prints rivet's message (`set 'on_schema_drift: warn' to accept`); the next release adds the same advice to the headline.

## What to set

- Keep `warn` (the default) when a new column should simply appear in the warehouse.
- Use `fail` when a new column must be reviewed first: the DAG goes red at `run`, and you set `warn` after the review.
