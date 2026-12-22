"""Snapshot of the DAGs, refusals, plan layouts and connection URLs of a checkout: `python dev/behaviour_snapshot.py ROOT OUT.json`."""

import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

root = Path(sys.argv[1])
out = sys.argv[2]
sys.path.insert(0, str(root))
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
from airflow_provider_rivet import connections as C  # noqa: E402
from airflow_provider_rivet import dags as D  # noqa: E402

STEADY = (
    (re.compile(r"(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])"), "<marker>"),
    (re.compile(r"\d{4}-\d\d-\d\dT[\d:.]+(?:\+00:00|Z)?"), "<time>"),
)


def steady(text: str) -> str:
    """`text` with the values that change on every run (random state markers, clock times) replaced."""
    for pattern, mark in STEADY:
        text = pattern.sub(mark, text)
    return text


res = {}
work = Path(tempfile.mkdtemp(prefix="snapwork"))


def norm(s):
    return re.sub(r"0x[0-9a-f]+", "0x", str(s)).replace(str(work), "<W>").replace(str(root), "<ROOT>")


def val(v, depth=0):
    if isinstance(v, (str, int, float, bool, type(None))):
        return norm(v) if isinstance(v, str) else v
    if depth > 3:
        return norm(repr(v))
    if isinstance(v, (list, tuple, set, frozenset)):
        items = [val(x, depth + 1) for x in v]
        return sorted(items, key=repr) if isinstance(v, (set, frozenset)) else items
    if isinstance(v, dict):
        return {str(k): val(x, depth + 1) for k, x in sorted(v.items(), key=lambda kv: str(kv[0]))}
    if callable(v):
        return "<callable>"
    return norm(repr(v))


SKIP = {
    "dag",
    "_dag",
    "upstream_task_ids",
    "downstream_task_ids",
    "task_group",
    "_task_group",
    "dag_id",
    "start_date",
    "end_date",
    "_BaseOperator__init_kwargs",
    "_BaseOperator__instantiated",
    "_lock_for_execution",
    "_log",
    "_logger_name",
    "log",
}


def snap_dag(dag):
    d = {
        "id": dag.dag_id,
        "tags": sorted(dag.tags),
        "schedule": val(getattr(dag, "schedule", None) or getattr(dag, "schedule_interval", None)),
        "paused": getattr(dag, "is_paused_upon_creation", None),
        "catchup": getattr(dag, "catchup", None),
        "tasks": {},
    }
    for t in sorted(dag.tasks, key=lambda t: t.task_id):
        attrs = {k: val(v) for k, v in sorted(vars(t).items()) if k not in SKIP and not k.startswith("_")}
        d["tasks"][t.task_id] = {
            "cls": type(t).__name__,
            "up": sorted(t.upstream_task_ids),
            "down": sorted(t.downstream_task_ids),
            "attrs": attrs,
        }
    if list(d["tasks"]) == ["config"]:
        t = dag.get_task("config")

        class TI:
            task_id = "config"

            def xcom_push(self, *a, **k):
                pass

            def xcom_pull(self, *a, **k):
                return None

        try:
            t.execute({"ti": TI()})
            d["refusal"] = "NO RAISE"
        except Exception as e:
            d["refusal"] = [type(e).__name__, norm(e)]
    return d


def call(key, fn, *a, **k):
    try:
        r = fn(*a, **k)
        if isinstance(r, dict):
            res[key] = {kk: snap_dag(v) for kk, v in sorted(r.items())}
        elif hasattr(r, "tasks"):
            res[key] = snap_dag(r)
        else:
            res[key] = val(r)
    except BaseException as e:
        res[key] = ["EXC", type(e).__name__, norm(e)]


bases = []
for pat in ["examples/configs/*.yaml", "gate/tests/fixtures/init_*.yaml", "quickstart/dags/rivet/*.yaml"]:
    bases += sorted(root.glob(pat))
muts = {
    "plain": lambda s: s,
    "layout_ph": lambda s: s.replace("layout: base_buffer", "layout: ${LAYOUT}"),
    "target_ph": lambda s: s.replace("target: bigquery", "target: ${TARGET}"),
    "mode_ph": lambda s: re.sub(r"mode: (full|cdc|incremental)", "mode: ${MODE}", s, count=1),
    "watcher": lambda s: re.sub(r"name: (\w+)", "name: watcher", s, count=1),
    "nodoc": lambda s: "source: {type: mysql, url_env: X}\nexports: []\n",
    "notyaml": lambda s: "a: [\n",
    "list": lambda s: "- 1\n- 2\n",
    "bq_buffer": lambda s: (
        s.replace("target: s3", "target: bigquery\n  project: p\n  dataset: d\n  layout: base_buffer")
        if "target: s3" in s
        else s + "\nload: {target: bigquery, project: p, dataset: d, layout: base_buffer}\n"
    ),
    "bq_cdc_mixed": lambda s: s + "\n  - {name: extra, table: t9, mode: full}\n" if s.rstrip().endswith("]") is False else s,
}
for p in bases:
    text = p.read_text()
    for mname, f in muts.items():
        cfg = work / f"{p.stem}__{mname}.yaml"
        cfg.write_text(f(text))
        k = f"{p.stem}/{mname}"
        for mode in (None, "batch", "cdc"):
            kw = {} if mode is None else {"mode": mode}
            call(f"config_dag/{k}/{mode}", D.build_config_dag, "d", config=str(cfg), state_dir="/s", **kw)
            call(
                f"config_dag_ok/{k}/{mode}",
                D.build_config_dag,
                "d",
                config=str(cfg),
                operator_kwargs={"retries": 3, "rivet_bin": "/x"},
                **kw,
            )
        call(f"batch/{k}", D.build_batch_dag, "d", config=str(cfg), state_dir="/s")
        call(
            f"batch_exports/{k}",
            D.build_batch_dag,
            "d",
            config=str(cfg),
            exports=["a", "b"],
            extract="plan",
            load=False,
            compact_exports=["a"],
        )
        call(f"batch_norefresh/{k}", D.build_batch_dag, "d", config=str(cfg), refresh_plan=False, state_dir="/s")
        call(f"cdc/{k}", D.build_cdc_dag, "d", config=str(cfg), export="e", tables=["public.a", "dbo.b"], state_dir="/s")
        call(f"cdc_nol/{k}", D.build_cdc_dag, "d", config=str(cfg), export="e", tables=["a"], load=False, compact=False)
cdir = work / "cfgs"
cdir.mkdir()
for p in bases[:4]:
    shutil.copy(p, cdir / f"{p.stem}.yaml")
names = [p.stem for p in bases[:4]] + ["missing"]
for mode in ("batch", "cdc"):
    for pre in (True, False):
        for inc, exc in (((), ()), (["a"], ["b"])):
            call(
                f"source_dags/{mode}/{pre}/{inc}",
                D.build_source_dags,
                names,
                mode=mode,
                config_dir=str(cdir),
                state_root="/sr",
                state_connection="st",
                source_connection="rivet_{name}",
                env_from_variables={"RIVET_SOURCE_URL": "v_{name}"},
                init_args=["--tls", "disable"],
                include=inc,
                exclude=exc,
                preflight=pre,
                operator_kwargs={"retries": 2},
                state_database="db_{name}",
            )
            call(
                f"source_dags_nodb/{mode}/{pre}",
                D.build_source_dags,
                names,
                mode=mode,
                config_dir=str(cdir),
                state_root="/sr",
                state_connection="st",
                state_database=None,
                preflight=pre,
            )
call(
    "source_dags_taken",
    D.build_source_dags,
    ["a"],
    mode="batch",
    config_dir=str(cdir),
    state_root="/sr",
    state_connection="st",
    operator_kwargs={"config": "x"},
)
call("source_dags_badmode", D.build_source_dags, ["a"], mode="zzz", config_dir=str(cdir), state_root="/sr", state_connection="st")
ex = root / "examples" / "rivet_sources.yaml"
for i, variant in enumerate(
    [
        "",
        "  extra:\n    tags: [x]\n    preflight: false\n    stream_stderr: false\n    env_from_variables: {A: 'v_{name}'}\n    include: [t1]\n",
        "  bad:\n    start_date: nope\n",
    ]
):
    fd = work / f"ff{i}"
    (fd / "rivet").mkdir(parents=True)
    spec = ex.read_text().rstrip() + "\n" + variant
    (fd / "s.yaml").write_text(spec)
    for p in bases[:3]:
        shutil.copy(p, fd / "rivet" / f"{p.stem}.yaml")
    call(f"from_file/{i}", D.build_dags_from_file, fd / "s.yaml", operator_kwargs={"rivet_bin": "/b", "stream_stderr": False})
call("from_file/relative", D.build_dags_from_file, "x.yaml")
call("from_file/missing", D.build_dags_from_file, work / "nope.yaml")
for i, doc in enumerate([{"waves": [{"exports": ["a"]}]}, [1], {"x": 1}, {"waves": "z"}, {"exports": [{"name": "a"}]}]):
    pf = work / f"plan{i}.json"
    pf.write_text(json.dumps(doc))
    call(f"plan_layout/{i}", D.read_plan_layout, str(pf))
(work / "bad.json").write_text("{")
call("plan_layout/bad", D.read_plan_layout, str(work / "bad.json"))
call("plan_layout/missing", D.read_plan_layout, str(work / "nofile.json"))
call("task_name", lambda: [D.task_name(x) for x in ["a.b", "public.orders", "x y", "é", ""]])
from airflow.models.connection import Connection  # noqa: E402

types_ = list(C.CONN_TYPES) if hasattr(C.CONN_TYPES, "__iter__") else []
extras = [
    None,
    '{"sslmode": "require"}',
    '{"driver": "ODBC Driver 18 for SQL Server", "tls": "x"}',
    '{"database": "d2"}',
    '{"service_name": "s"}',
    '{"project": "p", "dataset": "d"}',
    '{"authSource": "admin", "replicaSet": "rs"}',
]
for t in types_:
    for ex_ in extras:
        for host, login, pw, schema, port in [
            ("h", "u", "p@ss:w", "db", 5432),
            ("h", None, None, None, None),
            (None, "u", "p", "db", None),
            ("h.example", "us er", "p/w?", "my db", 1),
        ]:
            c = Connection(conn_id="cid", conn_type=t, host=host, login=login, password=pw, schema=schema, port=port, extra=ex_)
            k = f"conn/{t}/{ex_}/{host}/{login}/{schema}"
            call(k + "/url", C.connection_url, c)
            call(k + "/kind", C.kind_of, c)
            call(k + "/dbref", C.database_ref, c)
            call(
                k + "/with_db",
                C.with_database,
                C.connection_url(c) if res.get(k + "/url", [""])[0] != "EXC" else "x://h/d",
                "newdb",
            )
for u in ["postgres://u:p@h:5432/d?x=1", "mysql://h", "mssql://u@h/d", "foo", "", "oracle://u:p@h/s", "http://a@b"]:
    call(f"url_host/{u}", C.url_host, u)
    call(f"with_db/{u}", C.with_database, u, "new")
    call(f"toml/{u}", C.toml_string, u)
for k in sorted(vars(C)):
    if k.isupper():
        res["const/" + k] = val(getattr(C, k))
Path(out).write_text(steady(json.dumps(res, indent=1, sort_keys=True, default=str)))
print(len(res), "entries")
