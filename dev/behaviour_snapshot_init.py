"""Snapshot of the init operator against the fake rivet: `python dev/behaviour_snapshot_init.py ROOT OUT.json TESTS_DIR`."""

import hashlib
import json
import re
import shutil
import sys
import tempfile
import time
import types
from pathlib import Path

root, out, tests = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, tests)
sys.path.insert(0, root)
time.sleep = lambda *_: None
from conftest import FakeTI, install_fake  # noqa: E402
from test_source_dags import CDC_CONFIG, ODBC  # noqa: E402

from airflow_provider_rivet import operators as O  # noqa: E402
from airflow_provider_rivet._compat import AirflowFailException, AirflowNotFoundException, BaseHook  # noqa: E402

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
BASE = Path(tempfile.gettempdir()) / "snapinit_x"


def norm(s, t):
    s = str(s).replace(str(t), "<T>")
    return re.sub(r"0x[0-9a-f]+|\d{4}-\d\d-\d\dT[\d:.]+(\+00:00|Z)?|\.[0-9a-f]{8}(?=[-.\"' /])", "X", s)


class Conn(types.SimpleNamespace):
    pass


def conn(cid, ctype, schema="appdb", extra=None):
    return Conn(
        conn_id=cid,
        conn_type=ctype,
        host=f"{cid}.host",
        port=None,
        login="u",
        password="pw",
        schema=schema,
        extra_dejson=extra or {},
    )


BATCH = CDC_CONFIG.replace("mode: cdc", "mode: full")


def case(
    key,
    ctype="mysql",
    yaml_text=None,
    init_exit=0,
    discover=None,
    discover_exit=0,
    check_exit=0,
    check_warning="",
    raw=False,
    existing=None,
    conns=True,
    **opkw,
):
    t = BASE / hashlib.md5(key.encode()).hexdigest()[:8]
    shutil.rmtree(t, ignore_errors=True)
    t.mkdir(parents=True)
    tempfile.tempdir = str(t / "tmp")
    (t / "tmp").mkdir()
    (t / "bin").mkdir()
    install_fake(t / "bin")
    (t / "odbc.ini").write_text(ODBC)
    (t / "state").mkdir()
    (t / "cfg").mkdir()
    init = {"yaml": yaml_text if yaml_text is not None else CDC_CONFIG.format(env="RIVET_SOURCE_URL")}
    if raw:
        init["stdout_raw"] = "café table\n"
    if init_exit:
        init.update(exit=init_exit, stderr="error: cannot connect")
    check = (
        {"exit": check_exit, "stderr": "error: binlog_format is STATEMENT"}
        if check_exit
        else {"stdout": "check ok", "stderr": check_warning}
    )
    disc = {
        "stdout": json.dumps(
            discover
            if discover is not None
            else {"source_type": "mysql", "tables": [{"table": "orders"}, {"table": "customers"}]}
        )
    }
    if init_exit:
        disc = init
    elif discover_exit:
        disc = {"exit": discover_exit, "stderr": "error: access denied"}
    (t / "bin" / "scenario.json").write_text(
        json.dumps({"record_env": ["RIVET_SOURCE_URL", "RIVET_STATE_URL"], "init": init, "init --discover": disc, "check": check})
    )
    cfg = t / "cfg" / "shop.yaml"
    if existing is not None:
        cfg.write_text(existing)
    orig = BaseHook.get_connection

    def get(cid):
        if not conns or cid != "shop":
            raise AirflowNotFoundException(cid)
        return conn(cid, ctype)

    BaseHook.get_connection = staticmethod(get)
    refs = {"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(t / "odbc.ini")}}
    if opkw.pop("state", False):
        refs["RIVET_STATE_URL"] = {"conn_id": "shopstate", "database": "rivet_state_shop"}
    records = []
    try:
        kw = {
            "env_from_connections": refs,
            "state_dir": str(t / "state" / "shop"),
            "source_env": "RIVET_SOURCE_URL",
            "config": str(cfg),
            "rivet_bin": str(t / "bin" / "rivet"),
            "mode": "cdc",
            **opkw,
        }
        op = O.RivetInitOperator(task_id="init", **kw)
        original = op._emit

        def rec(e):
            records.append(e)
            original(e)

        op._emit = rec
        store = {}
        try:
            r = op.execute({"ti": FakeTI("init", store=store), "run_id": "r"})
        except Exception as e:
            r = e
    except Exception as e:
        r, store = e, {}
    finally:
        BaseHook.get_connection = orig
    rec_ = {}
    if isinstance(r, BaseException):
        rec_["exc"] = [type(r).__name__, isinstance(r, AirflowFailException), norm(r, t)]
    else:
        rec_["result"] = json.loads(norm(json.dumps(r, default=str), t))
    log = t / "bin" / "calls.jsonl"
    rec_["calls"] = json.loads(
        norm(
            json.dumps(
                [
                    {
                        "argv": c["argv"],
                        "url": c["env"].get("RIVET_SOURCE_URL"),
                        "state": c["env"].get("RIVET_STATE_URL"),
                        "cwd": c["cwd"],
                    }
                    for c in (json.loads(line) for line in log.read_text().splitlines())
                ]
                if log.exists()
                else [],
                default=str,
            ),
            t,
        )
    )
    rec_["events"] = [
        {k: norm(v, t) for k, v in e.items() if k not in ("ts", "time", "timestamp", "elapsed", "pid")}
        for e in records
        if e.get("event")
    ]
    rec_["xcom"] = json.loads(norm(json.dumps({f"{k[0]}/{k[1]}": v for k, v in store.items()}, default=str), t))
    files = {}
    for p in sorted(t.rglob("*")):
        rel = p.relative_to(t)
        if p.is_file() and rel.parts[0] not in ("bin", "tmp", "odbc.ini"):
            try:
                files[str(rel)] = norm(p.read_text(), t)
            except Exception:
                files[str(rel)] = "<bin>"
    rec_["files"] = files
    res[key] = rec_


case("ok")
case("ok_batch", mode="batch", yaml_text=BATCH)
for ex in (1, 2, 5, 127):
    case(f"init_exit{ex}", init_exit=ex)
for ex in (1, 2):
    case(f"discover_exit{ex}", discover_exit=ex)
for ex in (1, 2):
    case(f"check_exit{ex}", check_exit=ex)
case("check_warning", check_warning="warning: x")
case("raw_stdout", raw=True)
for ct in ("mysql", "postgres", "mssql", "oracle", "mongo", "sqlite", "odd"):
    case(f"conn/{ct}", ctype=ct)
case("conn_missing_odbc", conns=False)
case(
    "conn_missing_odbc_missing",
    conns=False,
    env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": "/nonexistent"}},
)
case("state_ref", state=True)
case("existing_config", existing=CDC_CONFIG.format(env="RIVET_SOURCE_URL"))
case("existing_bad_yaml", existing="a: [\n")
case("existing_batch_for_cdc", existing=BATCH)
for name, y in (
    ("empty", ""),
    ("notyaml", "a: [\n"),
    ("list", "- 1\n"),
    ("nocdc", BATCH),
    ("ph", CDC_CONFIG.format(env="RIVET_SOURCE_URL").replace("layout: base_buffer", "layout: ${L}")),
):
    case(f"yaml/{name}", yaml_text=y)
for name, d in (
    ("none", {}),
    ("notables", {"source_type": "mysql", "tables": []}),
    ("pg", {"source_type": "postgres", "tables": [{"table": "a", "schema": "public"}]}),
    ("ms", {"source_type": "mssql", "tables": [{"table": "a"}]}),
    ("odd", {"source_type": "zzz", "tables": [{"table": "a"}]}),
    ("bad", {"tables": "x"}),
):
    case(f"discover/{name}", discover=d)
case("args", init_args=["--tls", "disable", "--gcs-bucket", "b", "--bigquery-project", "p", "--bigquery-dataset", "d"])
case("args_include", init_args=["--include", "a,b"], include=["a"], exclude=["b"])
case("cloud", cloud_credentials=["gcp"])
case("nostate_dir", state_dir=None)
case("env", env={"X": "1"})
Path(out).write_text(steady(json.dumps(res, indent=1, sort_keys=True, default=str)))
print(len(res), "cases")
