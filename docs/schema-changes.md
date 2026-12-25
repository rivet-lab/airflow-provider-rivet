# A column added in the source

What a CDC stream does when someone runs `ALTER TABLE ... ADD COLUMN` on a captured table. The provider adds nothing of its own here: the behaviour is rivet's, and the task ends as `rivet run` ends.

**Run** below means: tried against rivet 0.34.0 with a local Parquet destination and `until_current: true`. **Read** means taken from rivet's documentation (`docs/reference/cdc.md`, `cdc-failure-modes.md`) and not run by us.

## PostgreSQL and MySQL (run)

With the default `on_schema_drift: warn`, which a generated config keeps:

- the stream goes on; the first run after the ALTER writes a Parquet part with the new column, and the log has one WARN line, `added: <column>`;
- changes written before the ALTER read NULL in the new column, nothing is lost, and each change arrives once;
- a column dropped on PostgreSQL goes the same way: later parts have no column, earlier values stay where they were delivered.

With `on_schema_drift: fail` in the export:

- the run stops before the changes are acknowledged, rivet exit 4, the task's class `schema_drift`, no Airflow retry;
- every later run stops the same way until the export says `warn` (or `continue`), so the fix is a config edit, not a retry.

MySQL with `source.columns_from: grants` (run): any statement that names a captured table, `ADD COLUMN` and `ADD INDEX` too, stops the stream with `RIVET_SOURCE_CDC_UNDECODABLE` (exit 5, class `refusal`). A rerun stops again. The remedy is the re-baseline rivet's message prints (grant the columns, delete the checkpoint, move the destination files, delete the export's `cdc_snapshot` rows, start again).

## The warehouse (read)

`rivet load` adds the column to the base table and to `<table>__changes` (`ADD COLUMN IF NOT EXISTS`) on BigQuery, ClickHouse and Snowflake; rows loaded earlier read NULL. For ClickHouse the loading user needs `ALTER ADD COLUMN`. The provider's live gate runs this on MySQL into BigQuery (`hot-ddl-open`, `hot-ddl-after`).

## Other engines (read, not run)

| Engine | What rivet's documentation says |
|---|---|
| SQL Server | A capture instance keeps the columns it was created with, so a new column never reaches the change table. A run that sees the table outgrow the instance stops with `RIVET_SOURCE_CDC_PREREQUISITE`. Enable CDC again with the full column list (a new instance), point `cdc.capture_instance` at it, and re-baseline the table |
| Oracle | A change written before the ALTER and mined after it is refused with `RIVET_SOURCE_CDC_UNDECODABLE`; nothing is delivered and the checkpoint stays |
| MongoDB | No schema; not described |

A column that is renamed, or dropped and replaced by another, is refused on PostgreSQL and MySQL (`RIVET_SOURCE_CDC_UNDECODABLE`): the log looks the same for both.

## What to set

- Keep `warn` (the default) when a new column should simply appear in the warehouse.
- Use `fail` when a new column must be reviewed first: the DAG goes red at `run`, and you set `warn` after the review.
