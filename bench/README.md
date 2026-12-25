# bench: reproduce the comparison

`docs/comparison.md` is generated from the output of this script. Every number on that page comes from one run of

```bash
python3 bench/bench.py
```

It needs Linux, Python 3.12 or newer with `venv`, and PostgreSQL 16 server binaries (`/usr/lib/postgresql/*/bin`, or set
`PGBIN`). It needs no Docker and no existing database: it starts its own PostgreSQL cluster on port 55499 under
`bench/work`, seeds it, runs every tool and writes `bench/work/results.md`. Running as root works (the cluster then
runs as the `postgres` user). Network access is needed once, to install the tools and for the binary that ingestr
downloads from GitHub.

What it does:

1. Creates one virtualenv per tool and installs it with `pip install --require-hashes` from
   `requirements-rivet.txt`, `requirements-ingestr.txt` and `requirements-dlt.txt` (pins and hashes, compiled from the
   `.in` files with `uv pip compile --generate-hashes`). `ingestr` on PyPI is a launcher that downloads a binary on
   first use; the script checks that binary's sha256 against `expected-sha256.txt` and stops if it differs.
2. Seeds PostgreSQL: `big` (3,000,000 rows), `type_matrix` (the type fixtures of the rivet repository, copied from
   `tests/type_roundtrip/fixtures`) and `edge` (infinities, `NaN`, a tiny decimal).
3. **Speed.** Exports `big` to local Parquet with rivet (`fast` with 4 threads, `fast` with 1 thread, the default
   `balanced` with 1 thread), ingestr and dlt (pyarrow and default backend). rivet's config is what `rivet init` writes,
   with only the tuning profile and the thread count changed. While each tool runs, a sampler asks the server every
   0.2 s for the open connections, the oldest open transaction and the longest running statement; the connections
   each tool opened are counted from the server log. The script checks that every tool wrote all the rows.
4. **Types.** Exports `type_matrix` and `edge` with every tool, reads the Parquet files back and compares each column
   with the source value. When dlt fails on the table, the script records the error and repeats the run on a view
   without the failing column.

`--rows N` shrinks the table for a quick check (rivet's `init` only writes a chunked, parallel config from about 100,000
rows, so use at least `--rows 300000`). Timings depend on the machine; the page names the one it was measured on.

Not covered here, so not on the page: behaviour under a concurrent write load, MySQL, MongoDB, Oracle, SQL Server and
the warehouses.
