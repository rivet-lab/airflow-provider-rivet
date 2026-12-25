# rivet, dlt and ingestr

An honest comparison for one job: copy tables from a production database to Parquet. We ran all three on the same
machine and the same data, and we list where rivet is not ahead. We do not chase the number of sources: rivet goes deep
on the main backend databases, tries not to harm a source that has no replica, and delivers types as natively as it
can. If you need a SaaS API connector, use dlt or ingestr.

**What was measured.** rivet 0.34.0, dlt 1.34.0, ingestr 1.1.104, PostgreSQL 16 and MySQL 8.0 in containers on one
host, output to local Parquet. Every rivet number names its tuning profile, because the default profile (`balanced`)
trades speed for a gentler load on the source. Oracle, SQL Server, ClickHouse, BigQuery and the warehouse leg were not
measured here, so nothing below claims anything for them. We did not measure disk I/O or replication lag.

## Speed: 3 million rows, PostgreSQL to Parquet

| Tool and setting | Time | Longest source transaction | Note |
|---|---|---|---|
| rivet `fast`, 4 threads | about 3 s | 0.2 s | 160 MB |
| ingestr | 4.5 s | 3.6 s (one `SELECT`) | 509 MB |
| dlt, pyarrow backend | 12 s | 10 s | |
| rivet `fast`, 1 thread | 15 s | | |
| rivet `balanced` (default), 1 thread | 24 s | | 15 s of it are deliberate pauses |
| dlt, default backend | 352 s | 39 s | |

Single-threaded, rivet is slower than ingestr. The default profile is the slowest rivet setting on purpose: a
newcomer who runs `rivet init` and `rivet run` sees the 24 s, not the 3 s. Only rivet `balanced` sets timeouts on the
source session.

## Harm to the source

We ran each tool while `pgbench` (PostgreSQL, 10 million rows) and `sysbench` (MySQL, 10 million rows) wrote to the
same server, on separate cores.

- **PostgreSQL, about 35% CPU:** no tool hurt latency. **About 70% CPU:** latency was too noisy to rank `balanced`
  against single-thread `fast` (balanced median 3.6 to 40 ms over three runs). Single-thread rivet kept the write
  throughput; rivet `fast` with 4 threads and ingestr dropped it by 30 to 40%.
- **`balanced` is not the gentlest on every axis.** It holds each chunk's transaction for about 7 s against about 2 s
  on `fast`, and leaves about three times more dead rows, because its pause sleeps inside the chunk's snapshot and
  `rivet init` picks a 1M-row chunk for a 10M-row table. Reported as
  [rivet#1839](https://github.com/rivet-lab/rivet/issues/1839).
- **MySQL, 38% and 68% CPU:** nobody dropped the write throughput. Longest transaction: rivet 1 to 5 s, ingestr 25 s,
  dlt (pyarrow) 64 to 73 s. Undo purge backlog (history list length): rivet 0.8k to 5k, ingestr 12k to 26k, dlt 32k to
  74k. The gap between `balanced` and `fast` is smaller on MySQL (5 s against 4 s).
- **Connections.** Parallel rivet opens many: with `parallel: N` it peaks at N+2 and opens a new connection for each
  range (`parallel: 8` opened 130 connections on PostgreSQL, `parallel: 4` opened 66 on MySQL). ingestr uses 1 (4 with
  `--extract-partition-by`), dlt peaked at 1. If your database has a tight connection limit, this is where rivet is
  worse. Tracked in [rivet#1531](https://github.com/rivet-lab/rivet/issues/1531).

## Types

Tested with rivet's own type fixtures (`tests/type_roundtrip/fixtures` in the rivet repository), then edge values in a
table of our own.

| | PostgreSQL | MySQL |
|---|---|---|
| rivet | every type native | every type native |
| ingestr | values match, but `uuid` and `json` arrive as strings | `time(6)` loses its microseconds, `bool` becomes Int16, `bit` becomes bytes |
| dlt | fails on `interval` | fails on `set` and on the maximum `bigint unsigned` |

Edge values: dlt turned `Infinity` into `NULL`; ingestr turned `1e-30` into `0` and `NaN` into `NULL`, silently.

Where another tool is more native: ingestr writes MySQL `time` as a Parquet time, rivet writes a string (lossless).
MongoDB arrives from rivet as one JSON column, not as separate typed columns.

## Where rivet is not ahead

- Single-threaded it is slower than ingestr, and its default profile is slow on purpose.
- `balanced` keeps longer transactions than `fast` on PostgreSQL (above).
- Parallel workers open many connections.
- MongoDB documents arrive as one JSON column.
- This provider needs Python 3.11 to 3.14 (Airflow 2.10 only on 3.11 and 3.12). The `rivet-cli` package alone installs on Python 3.8 and newer.
- Maturity: this provider and rivet are alpha. dlt and ingestr have far more users and years of production use.
- CDC exists in all three: ingestr has it since July 2026 (under the FSL licence) and dlt has a free PostgreSQL CDC.
  We did not run theirs.
- No SaaS API sources, and none planned.

## Trying it yourself

The scripts behind these numbers are not published in this repository. Run your own table with
[Try it in a minute](../README.md#try-it-in-a-minute-no-docker): the run
summary prints the tuning profile and the duration, and `rivet check` gives a verdict (`EFFICIENT` to `UNSAFE`) for each export
before it starts.
