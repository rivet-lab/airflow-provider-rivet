# Overlap and known limits

How runs of one export are kept apart, and what the package cannot see.

## Overlap

Two runs of the same export must not overlap. rivet's lease (`--lock-wait`, default 600 s: the
second run waits) is not released yet. Until then the builders set `max_active_runs=1` on the
DAG and `max_active_tis_per_dag=1` on every rivet task. **This does not protect against a run
started outside Airflow** (cron, a shell), nor against a second DAG over the same export.

Airflow does not stop two tries of one task from running at once: a zombie try (its worker lost,
the task still running) and its retry, or a rivet left running by a task process that was killed
(the scheduler counts task instances, and the dead try's is already failed). With a state
directory every task but `plan` holds an exclusive lock file while it runs rivet: one per export
for `run`, `apply` and `cdc_run` (a `run` of the whole config takes the lock of every export the config has, in one
sorted order, so it and a run of one of its exports wait for each other); one per table for `load` and `compact` with
`--table`, else one per export. A run lock is keyed by the export and the identity of its source, as rivet's own lease is
(engine, host, port and database, and the `database`, `databaseName` and `instanceName` properties of a `;key=value` URL: no user, password, other property, query or fragment; the file name and the busy message hold a digest of it and no text of the source): two configs that share a state directory and an export
name wait for each other when they read the same database, whatever their credentials or whether the URL is written in the config or in `url_env`, and not otherwise. An export that names no table is loaded by rivet under its own name, and its lock is that table's. A source named only by `url_file`, `url_secret` or an unset `url_env` is keyed by that reference. A password pair is removed before the user information is cut; a URL whose user information holds a `;` and whose text before that `;` reads as `host:port` is not told from `host;properties`, so percent-encode such a password.
A load of one table that names no export takes the lock of every export that holds the table. The lock's descriptor is passed to every rivet process the task starts, so a rivet keeps the lock
while the task process lives, and when the task process is killed outright, until that rivet exits. A task that ends
normally releases the lock by an explicit unlock even if a process rivet left behind (a grandchild that outlived its
parent) still holds a copy of the descriptor; that process then runs without the lock, and only rivet's own lease
protects the export from a second holder (measured with a grandchild that kept the descriptor). A task that finds the lock held waits up to
`lock_wait` seconds **for each lock it needs**, then starts no rivet and ends retryable (`RIVET_AIRFLOW_EXPORT_BUSY`; a `run` of
the whole config takes one lock per export in turn, so it can wait up to the number of its exports times `lock_wait` before it
gives up; the waiting is logged when it starts, `waiting up to <lock_wait> s for the lock of ...`, record `rivet.lock.wait`). The task releases the lock by an explicit unlock once its
rivet has exited.

On Linux each rivet process gets SIGTERM when the task process that started it dies
(`PR_SET_PDEATHSIG`), so a task runner killed outright (OOM, SIGKILL) no longer leaves rivet
running beside its retry. Where that cannot fire (not Linux; the signal is tied to the thread that
started rivet; a rivet that does not stop on SIGTERM) the lock above still keeps a retry from
starting a second rivet until the first has exited.

**Without a state directory (a pod) there is no lock file.** Only rivet's own lease protects the
export: rivet (>= 0.32.2) refuses the second holder with `RIVET_STATE_RUN_IN_PROGRESS` /
`RIVET_LOAD_TABLE_BUSY` (both kind `busy`, exit 2), which the task retries ([Retries](retries.md)); a plain `mode: full` run takes the
run lease too (measured on 0.32.0).

## Known limits

- The pod mode (an ephemeral worker, state in PostgreSQL) runs live on a kind cluster with the official Airflow chart and the KubernetesExecutor (`k8s/run.sh`, workflow "Kubernetes live check"): batch with incremental state kept across pods, a 4-million-row load into ClickHouse with the pod killed in the middle of the extract and of the load (4,000,000 rows, no duplicates), PostgreSQL CDC into ClickHouse on a pod (no `state_dir`) with the pod killed in the middle of the drain, after 600,000 events were written and before the slot advanced, and the load pod killed 1 s after its start: the table equals the source (counts, key sum, value sums, deletes). A killed drain leaves its Parquet files and the retry writes the changes again, so a consumer that reads the files without a warehouse that collapses by key sees them twice. MySQL CDC on a pod without a volume: the first run equals the source, and the next run in a new pod, after the checkpoint file died with the first, is refused with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID` (the task fails; no change is skipped). Every CDC source runs on a pod; one with a checkpoint file logs a warning. Not covered: the CeleryExecutor and KubernetesPodOperator layouts, MySQL, SQL Server, MongoDB and Oracle CDC on a volume.
- This package's tests run `load` and `compact` only through the fake binary, which replays
  rivet's output and talks to no warehouse. A live run against BigQuery, Snowflake and ClickHouse
  exists only as the warehouse leg of the live gate (`python -m gate --warehouses ...`, see "Live
  gate"), which reads each warehouse back through a second client and compares it with the source.
- A failure callback runs where Airflow runs task callbacks, in the task's process on the worker;
  exercised live on Airflow 2.10.5 and 3.3.2 by hand (docs/slack.md), not by the live gate.
