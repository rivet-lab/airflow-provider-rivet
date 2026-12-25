# rivet, dlt and ingestr: PostgreSQL to Parquet

One job, measured the same way for three tools: copy tables from PostgreSQL to local Parquet files. Every number and
every table cell on this page is the output of one command, which you can run yourself:

```bash
python3 bench/bench.py
```

The script, its seeds and its pins are in [`bench/`](../bench/README.md); the output this page quotes is
[`bench/results/2026-12-25-linux-4cpu.md`](../bench/results/2026-12-25-linux-4cpu.md). If you get a different number
or think a setting is unfair to a tool, please open an issue with your output: we will correct the page.

rivet is the tool this repository belongs to. We are not claiming it is better for your case. It was built to go deep
on the main backend databases, to avoid harming a source that has no replica, and to deliver types as natively as it
can; the tables below are measured against those aims, and "Where rivet is not ahead" lists what the measurement shows
against it.

## What was run

| | Version | Released | Checked against |
|---|---|---|---|
| rivet-cli | [0.34.0](https://pypi.org/project/rivet-cli/0.34.0/) (`26fd1314b`) | 2026-12-07 | wheel `manylinux_2_28_x86_64` sha256 `acdff828…747ae35a`; all wheels in `bench/requirements-rivet.txt` |
| ingestr | [1.1.104](https://pypi.org/project/ingestr/1.1.104/) | 2026-12-21 | the PyPI package is a launcher that downloads a binary, sha256 `a523ddca…fcc4a`, which the script checks |
| dlt | [1.34.0](https://pypi.org/project/dlt/1.34.0/) | 2026-12-22 | wheel sha256 `8fe77bb7…2d721b91` |

These were the newest releases on PyPI on the day of the run. Every package is installed with `pip --require-hashes`
from `bench/requirements-*.txt`, which pin each tool and all its dependencies with their hashes.

- **Date and machine:** 2026-12-25, Linux x86_64 (6.18 kernel), 4 CPUs, Python 3.13.
- **Source:** PostgreSQL 16.16 started by the script on the same machine, `127.0.0.1`, `fsync=off`, no other load.
- **Destination:** local Parquet files.
- **rivet:** the config `rivet init` writes for the table, changing only the tuning profile (`profile: fast`) and the
  thread count (`parallel: 4`). The profiles are the settings of rivet 0.34.0 used for this measurement; `balanced` is its default there.
- **ingestr:** `ingestr ingest` with a `parquet://` destination, no other flags.
- **dlt:** the `sql_database` source and the filesystem destination, Parquet loader, once with the default backend and
  once with `backend="pyarrow"`.
- **One run per row.** The tables are from a single run, not an average. A second run from a fresh checkout, with
  the downloads repeated, gave 2.7, 3.7, 8.2, 13.9, 23.7 and 86.0 s for the same six rows in the same order, the same
  connection counts and the same type results; the longest transactions were 0.2, 2.8, 0.7, 9.9, 1.9 and 41.4 s.

## Speed and load on the source: 3,000,000 rows

The table `big` has 3,000,000 rows and five columns. While each tool ran, the script asked the server every 0.2 s for
the open connections, the oldest open transaction and the longest running statement.

| Tool and setting | Time | Rows written | Peak connections | Connections opened | Longest transaction | Longest statement |
|---|---|---|---|---|---|---|
| rivet `fast`, 4 threads | 2.7 s | 3,000,000 | 6 | 66 | 0.2 s | 0.0 s |
| ingestr | 4.3 s | 3,000,000 | 1 | 1 | 3.2 s | 3.2 s |
| rivet `fast`, 1 thread | 8.9 s | 3,000,000 | 2 | 2 | 0.7 s | 0.0 s |
| dlt, pyarrow backend | 14.4 s | 3,000,000 | 1 | 2 | 10.6 s | 0.0 s |
| rivet `balanced` (default), 1 thread | 24.6 s | 3,000,000 | 2 | 2 | 2.0 s | 0.0 s |
| dlt, default backend | 91.4 s | 3,000,000 | 1 | 2 | 47.4 s | 0.1 s |

How to read it: a long transaction on a production source holds back vacuum for as long as it is open, so shorter is
gentler. One long statement (ingestr) and many short ones (rivet) are different shapes of load. We did not measure the
effect on a concurrent write load, so this page does not rank the tools by harm to the source.

## Types

The table `type_matrix` is the type fixture of the rivet repository
(`tests/type_roundtrip/fixtures/postgres_*.sql`), 28 columns. `edge` is a small table of our own with `Infinity`,
`NaN`, a tiny decimal and a negative zero. The script exports both with every tool, reads the Parquet files back and
compares each column with the source value. The full per-column table, with the Parquet type each tool wrote, is in the
[results file](../bench/results/2026-12-25-linux-4cpu.md#types). The differences:

| Column (source type) | rivet | ingestr | dlt (default / pyarrow) |
|---|---|---|---|
| `uuid` | Parquet `UUID` | string | string / string |
| `json`, `jsonb` | Parquet `JSON` | string | string / string |
| `interval` | string in ISO 8601 (`1 year 2 mons 3 days` is written `P1Y2M3D`) | string, the same text as PostgreSQL | the export fails on the table (`Type is not JSON serializable: datetime.timedelta` / `Arrow type duration[us] … is unsupported by dlt`); the results are from a view without the column |
| `int[]`, `text[]` | Parquet list | Parquet list | string / string |
| `smallint`, `integer` | 32-bit | 32-bit | 64-bit / 64-bit |
| `real` | 32-bit float | 32-bit float | 64-bit float / 64-bit float |
| `double precision` `Infinity` and `NaN` (`edge`) | kept | kept | `NULL` / kept |

All other columns of `type_matrix` (numeric, text, date, time, timestamps, `bytea`, `boolean`, enum) read back equal
with every tool; that check says nothing about the Parquet type, which the results file lists.

## Where rivet is not ahead

- On one thread rivet is slower than ingestr here (8.9 s with the `fast` setting, 24.6 s with the default `balanced` one, against
  4.3 s); only `fast` with 4 threads is faster (2.7 s).
- Parallel rivet opens many connections: 66 for 4 threads on this table, against 1 for ingestr and 2 for dlt. A
  database with a low connection limit needs `parallel` set accordingly.
- `interval` is delivered as an ISO 8601 string, not as a duration type.
- Not measured on this page, so no claim either way: behaviour under a concurrent write load, MySQL, SQL Server,
  Oracle, MongoDB, ClickHouse, BigQuery, change data capture, memory use and any source that is not a database.
- This provider needs Python 3.11 to 3.14 (Airflow 2.10 only on 3.11 and 3.12). `rivet-cli` alone installs on Python 3.8
  and newer.
- Both rivet and this provider are alpha. We have no numbers for how many people run them next to the other two.

## Licences and names

rivet is MIT. dlt is Apache-2.0
([licence](https://raw.githubusercontent.com/dlt-hub/dlt/devel/LICENSE.txt)). The ingestr repository is under the
Functional Source License 1.1 with an Apache-2.0 future licence
([licence](https://raw.githubusercontent.com/bruin-data/ingestr/main/LICENSE)), while its PyPI page lists MIT. We run
each tool, unmodified, for our own comparison. Names are used only to say which program was run; dlt and ingestr belong
to their authors and are not affiliated with this project.
