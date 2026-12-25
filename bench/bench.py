"""Reproduce docs/comparison.md: seed PostgreSQL, run rivet, ingestr and dlt, print the tables."""

import argparse
import glob
import hashlib
import os
import pathlib
import platform
import re
import shutil
import subprocess
import sys
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent
PORT = 55499
ROWS = 3_000_000
SAMPLER = "bench-sampler"
SAMPLE_SQL = (
    "select count(*), coalesce(max(extract(epoch from now()-xact_start)),0),"
    " coalesce(max(extract(epoch from now()-query_start)) filter (where state='active'),0)"
    " from pg_stat_activity where datname='src' and backend_type='client backend' and pid<>pg_backend_pid()"
)


def sh(cmd, **kw):
    """Run a command, return stdout, raise with its stderr on failure."""
    r = subprocess.run(cmd, capture_output=True, text=True, **kw)
    if r.returncode:
        raise SystemExit(f"{' '.join(map(str, cmd))}\n{r.stdout}{r.stderr}")
    return r.stdout


class Pg:
    """A throwaway PostgreSQL cluster with connection logging."""

    def __init__(self, work, pgbin):
        self.work, self.bin = work, pgbin
        self.data, self.log = work / "pg", work / "pg.log"
        self.prefix = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []

    def run(self, cmd, **kw):
        return sh(self.prefix + [str(self.bin / cmd[0])] + cmd[1:], **kw)

    def start(self):
        shutil.rmtree(self.data, ignore_errors=True)
        self.log.unlink(missing_ok=True)
        self.work.chmod(0o777)
        self.run(["initdb", "-D", str(self.data), "-A", "trust", "-U", "postgres"])
        opts = (
            f"-p {PORT} -k {self.work} -c listen_addresses=127.0.0.1 -c log_connections=on"
            " -c fsync=off -c shared_buffers=512MB -c log_line_prefix='%m [%p] '"
        )
        self.run(["pg_ctl", "-D", str(self.data), "-o", opts, "-l", str(self.log), "-w", "start"])
        self.psql("create database src", db="postgres")

    def stop(self):
        self.run(["pg_ctl", "-D", str(self.data), "-m", "fast", "stop"])

    def psql(self, sql, db="src", app="bench"):
        env = dict(os.environ, PGAPPNAME=app)
        return self.run(
            [
                "psql",
                "-h",
                "127.0.0.1",
                "-p",
                str(PORT),
                "-U",
                "postgres",
                "-d",
                db,
                "-qAt",
                "-F|",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ],
            env=env,
        )

    def psql_file(self, path):
        self.run(
            [
                "psql",
                "-h",
                "127.0.0.1",
                "-p",
                str(PORT),
                "-U",
                "postgres",
                "-d",
                "src",
                "-q",
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                str(path),
            ]
        )

    def opened(self, offset):
        """Connections to `src` opened after a log offset, not counting the sampler."""
        text = self.log.read_bytes()[offset:].decode(errors="replace")
        return sum(1 for ln in text.splitlines() if "connection authorized" in ln and "database=src" in ln and SAMPLER not in ln)


def find_pgbin():
    if os.environ.get("PGBIN"):
        return pathlib.Path(os.environ["PGBIN"])
    found = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
    if not found:
        raise SystemExit("PostgreSQL server binaries not found: install postgresql-16 or set PGBIN")
    return pathlib.Path(found[-1])


def make_venv(work, name):
    venv = work / f"venv-{name}"
    if not (venv / "bin" / "pip").exists():
        sh([sys.executable, "-m", "venv", str(venv)])
    marker = venv / ".installed"
    req = HERE / f"requirements-{name}.txt"
    digest = hashlib.sha256(req.read_bytes()).hexdigest()
    if not marker.exists() or marker.read_text() != digest:
        sh([str(venv / "bin" / "pip"), "install", "-q", "--require-hashes", "--no-deps", "-r", str(req)])
        marker.write_text(digest)
    return venv


def ingestr_binary_check(venv):
    """Run ingestr once so it fetches its binary, then check the binary's sha256 against expected-sha256.txt."""
    out = sh([str(venv / "bin" / "ingestr"), "--version"])
    version = re.search(r"v(\d+\.\d+\.\d+)", out).group(1)
    plat = f"{platform.system()}_{platform.machine()}"
    found = glob.glob(os.path.expanduser(f"~/.cache/ingestr/bin/v{version}/{plat}/ingestr"))
    if not found:
        raise SystemExit(f"ingestr binary for {plat} not found in ~/.cache/ingestr")
    got = hashlib.sha256(pathlib.Path(found[0]).read_bytes()).hexdigest()
    expected = dict(
        ln.split()[:2] for ln in (HERE / "expected-sha256.txt").read_text().splitlines() if ln and not ln.startswith("#")
    )
    want = expected.get(f"ingestr-{version}-{plat}")
    if want and want != got:
        raise SystemExit(f"ingestr binary sha256 {got} differs from expected {want}")
    return f"ingestr {version} binary {plat} sha256 {got} ({'matches expected-sha256.txt' if want else 'no expected value recorded'})"


def run_measured(pg, cmd, cwd, env, label):
    """Run one export while sampling the source; return its metrics."""
    samples, stop = [], threading.Event()
    sampler_env = dict(os.environ, PGAPPNAME=SAMPLER)

    def sample():
        while not stop.is_set():
            r = subprocess.run(
                pg.prefix
                + [
                    str(pg.bin / "psql"),
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(PORT),
                    "-U",
                    "postgres",
                    "-d",
                    "src",
                    "-qAt",
                    "-F|",
                    "-c",
                    SAMPLE_SQL,
                ],
                capture_output=True,
                text=True,
                env=sampler_env,
            )
            if r.returncode == 0 and r.stdout.count("|") == 2:
                a, b, c = r.stdout.strip().split("|")
                samples.append((int(a), float(b), float(c)))
            stop.wait(0.2)

    offset = pg.log.stat().st_size
    t = threading.Thread(target=sample)
    t.start()
    t0 = time.monotonic()
    p = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    out = p.stdout.read()
    _, status, _ru = os.wait4(p.pid, 0)
    wall = time.monotonic() - t0
    time.sleep(0.5)
    stop.set()
    t.join()
    rc = os.waitstatus_to_exitcode(status)
    (cwd / f"{label}.out").write_text(out)
    return {
        "rc": rc,
        "wall": wall,
        "peak_conns": max((s[0] for s in samples), default=0),
        "opened": pg.opened(offset),
        "max_xact_s": max((s[1] for s in samples), default=0.0),
        "max_stmt_s": max((s[2] for s in samples), default=0.0),
        "out": out,
    }


def error_line(out):
    """The last two non-empty lines of a failed tool's output, on one line."""
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    return " ".join(lines[-2:])[:240] if lines else "no output"


def rows_in(venv, pattern):
    code = "import sys,glob,pyarrow.parquet as pq;print(sum(pq.ParquetFile(f).metadata.num_rows for f in glob.glob(sys.argv[1])))"
    r = subprocess.run([str(venv / "bin" / "python"), "-I", "-c", code, pattern], capture_output=True, text=True)
    return int(r.stdout) if r.returncode == 0 and r.stdout.strip() else None


def rivet_config(venv, work, name, table, profile, parallel, url):
    """Write the config `rivet init` produces for a table, with the tuning profile and thread count of the case."""
    d = work / f"rivet-{name}"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir()
    env = dict(os.environ, DATABASE_URL=url, PATH=f"{venv / 'bin'}:{os.environ['PATH']}")
    sh(
        [str(venv / "bin" / "rivet"), "init", "--source-env", "DATABASE_URL", "--table", table, "-o", "rivet.yaml"],
        cwd=d,
        env=env,
    )
    text = (d / "rivet.yaml").read_text()
    if profile != "balanced":
        text = text.replace("  url_env: DATABASE_URL", f"  url_env: DATABASE_URL\n  tuning:\n    profile: {profile}", 1)
    if parallel > 1:
        if "chunk_by_key" not in text:
            raise SystemExit(f"rivet init wrote no chunk_by_key for {table}; parallel {parallel} needs one")
        text = re.sub(r"(\n    chunk_by_key:[^\n]*)", rf"\1\n    parallel: {parallel}", text, count=1)
    (d / "rivet.yaml").write_text(text)
    return d, env


def speed(pg, venvs, work, url):
    results = []
    cases = [
        ("rivet fast, 4 threads", "rivet", dict(profile="fast", parallel=4)),
        ("rivet fast, 1 thread", "rivet", dict(profile="fast", parallel=1)),
        ("rivet balanced (default), 1 thread", "rivet", dict(profile="balanced", parallel=1)),
        ("ingestr", "ingestr", {}),
        ("dlt, pyarrow backend", "dlt", dict(backend="pyarrow")),
        ("dlt, default backend", "dlt", dict(backend="default")),
    ]
    for label, tool, opt in cases:
        slug = re.sub(r"\W+", "-", label)
        if tool == "rivet":
            d, env = rivet_config(venvs["rivet"], work, slug, "big", opt["profile"], opt["parallel"], url)
            cmd, pattern = (
                [str(venvs["rivet"] / "bin" / "rivet"), "run", "-c", "rivet.yaml"],
                str(d / "output" / "big" / "*.parquet"),
            )
        elif tool == "ingestr":
            d = work / "ingestr-big"
            shutil.rmtree(d, ignore_errors=True)
            d.mkdir()
            env = dict(os.environ)
            cmd = [
                str(venvs["ingestr"] / "bin" / "ingestr"),
                "ingest",
                "--source-uri",
                url,
                "--source-table",
                "public.big",
                "--dest-uri",
                f"parquet://{d}/big.parquet",
                "--dest-table",
                "big.big",
            ]
            pattern = str(d / "*.parquet")
        else:
            d = work / f"dlt-big-{opt['backend']}"
            shutil.rmtree(d, ignore_errors=True)
            d.mkdir()
            env = dict(os.environ)
            cmd = [str(venvs["dlt"] / "bin" / "python"), "-I", str(HERE / "dlt_run.py"), url, "big", opt["backend"], str(d)]
            pattern = str(d / "raw" / "big" / "*.parquet")
        pg.psql("select pg_stat_reset()")
        print(f"  running {label} ...", flush=True)
        m = run_measured(pg, cmd, d, env, "run")
        m["label"], m["rows"] = label, rows_in(venvs["rivet"], pattern)
        results.append(m)
    return results


def speed_table(results, rows):
    lines = [
        "| Tool and setting | Time | Rows written | Peak connections | Connections opened | Longest transaction | Longest statement |",
        "|---|---|---|---|---|---|---|",
    ]
    for m in results:
        if m["rc"]:
            lines.append(f"| {m['label']} | failed (exit {m['rc']}): {error_line(m['out'])} | | | | | | |")
            continue
        flag = "" if m["rows"] == rows else f" (expected {rows:,})"
        lines.append(
            f"| {m['label']} | {m['wall']:.1f} s | {m['rows']:,}{flag} | {m['peak_conns']} | {m['opened']} "
            f"| {m['max_xact_s']:.1f} s | {m['max_stmt_s']:.1f} s |"
        )
    return "\n".join(lines)


def types(pg, venvs, work, url):
    """Export type_matrix and edge with every tool, then compare each column with the source."""
    runs = {}
    for table in ("type_matrix", "edge"):
        d, env = rivet_config(venvs["rivet"], work, f"types-{table}", table, "balanced", 1, url)
        m = run_measured(pg, [str(venvs["rivet"] / "bin" / "rivet"), "run", "-c", "rivet.yaml"], d, env, "run")
        runs[("rivet", table)] = (m, str(d / "output" / table / "*.parquet"))
        d = work / f"ingestr-{table}"
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir()
        cmd = [
            str(venvs["ingestr"] / "bin" / "ingestr"),
            "ingest",
            "--source-uri",
            url,
            "--source-table",
            f"public.{table}",
            "--dest-uri",
            f"parquet://{d}/{table}.parquet",
            "--dest-table",
            f"t.{table}",
        ]
        runs[("ingestr", table)] = (run_measured(pg, cmd, d, dict(os.environ), "run"), str(d / "*.parquet"))
        for backend in ("default", "pyarrow"):
            tbl = table
            d = work / f"dlt-{table}-{backend}"
            shutil.rmtree(d, ignore_errors=True)
            d.mkdir()
            cmd = [str(venvs["dlt"] / "bin" / "python"), "-I", str(HERE / "dlt_run.py"), url, tbl, backend, str(d)]
            m = run_measured(pg, cmd, d, dict(os.environ), "run")
            if m["rc"] and table == "type_matrix":
                first = m
                tbl = "type_matrix_noint"
                cmd = [str(venvs["dlt"] / "bin" / "python"), "-I", str(HERE / "dlt_run.py"), url, tbl, backend, str(d)]
                m = run_measured(pg, cmd, d, dict(os.environ), "run_noint")
                m["first_failure"] = error_line(first["out"])
            runs[(f"dlt {backend}", table)] = (m, str(d / "raw" / tbl / "*.parquet"))
    return runs


def compare(venvs, runs, work):
    """Print, per column and tool, the Parquet type and whether the value read back equals the source value."""
    spec = {
        f"{tool}|{table}": {
            "pattern": pat,
            "rc": m["rc"],
            "err": error_line(m["out"]) if m["rc"] else "",
            "first": m.get("first_failure", ""),
        }
        for (tool, table), (m, pat) in runs.items()
    }
    import json

    (work / "compare-in.json").write_text(json.dumps({"url": f"postgresql://postgres@127.0.0.1:{PORT}/src", "runs": spec}))
    return sh([str(venvs["rivet"] / "bin" / "python"), "-I", str(HERE / "compare_types.py"), str(work / "compare-in.json")])


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--work", default=str(HERE / "work"), help="scratch directory (default: bench/work)")
    ap.add_argument("--rows", type=int, default=ROWS, help="rows in the speed table; the page uses 3000000")
    ap.add_argument("--skip", choices=["speed", "types"], action="append", default=[])
    args = ap.parse_args()
    work = pathlib.Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    print("installing the pinned tools (hashes checked) ...", flush=True)
    venvs = {n: make_venv(work, n) for n in ("rivet", "ingestr", "dlt")}
    binary = ingestr_binary_check(venvs["ingestr"])
    pg = Pg(work, find_pgbin())
    pg.start()
    url = f"postgresql://postgres@127.0.0.1:{PORT}/src"
    try:
        seed = work / "seed.sql"
        schema = (
            (HERE / "seeds" / "rivet_postgres_schema.sql")
            .read_text()
            .replace("{table_name}", "type_matrix")
            .replace("{enum_type}", "mood_enum")
        )
        seed.write_text(
            "CREATE TYPE mood_enum AS ENUM ('active', 'inactive', 'pending');\n"
            + schema
            + "\n"
            + (HERE / "seeds" / "rivet_postgres_seed.sql").read_text().replace("{table_name}", "type_matrix")
            + "\n"
            + (HERE / "seeds" / "edge.sql").read_text()
            + (HERE / "seeds" / "big.sql").read_text().replace("3000000", str(args.rows))
        )
        print("seeding ...", flush=True)
        pg.psql_file(seed)
        cols = pg.psql(
            "select string_agg(column_name, ', ' order by ordinal_position) from information_schema.columns where table_name='type_matrix' and column_name<>'interval_col'"
        ).strip()
        pg.psql(f"create view type_matrix_noint as select {cols} from type_matrix")
        version = pg.psql("show server_version").strip()
        report = [
            f"# bench results ({time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())})",
            "",
            f"- machine: {platform.platform()}, {os.cpu_count()} CPUs, Python {platform.python_version()}",
            f"- PostgreSQL {version}, local, `fsync=off`, 127.0.0.1",
            f"- {binary}",
            "- pinned with hashes: " + ", ".join(f"requirements-{n}.txt" for n in ("rivet", "ingestr", "dlt")),
            "",
        ]
        if "speed" not in args.skip:
            print("speed:", flush=True)
            report += [
                f"## Speed: {args.rows:,} rows, PostgreSQL to Parquet",
                "",
                speed_table(speed(pg, venvs, work, url), args.rows),
                "",
            ]
        if "types" not in args.skip:
            print("types:", flush=True)
            report += ["## Types", "", compare(venvs, types(pg, venvs, work, url), work), ""]
        out = work / "results.md"
        out.write_text("\n".join(report).rstrip() + "\n")
        print("\n".join(report))
        print(f"\nwritten to {out}")
    finally:
        pg.stop()


if __name__ == "__main__":
    main()
