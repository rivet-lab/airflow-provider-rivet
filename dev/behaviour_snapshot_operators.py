"""Snapshot of every operator run against the fake rivet: `python dev/behaviour_snapshot_operators.py ROOT OUT.json TESTS_DIR`."""

import hashlib
import json
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path

root, out = sys.argv[1], sys.argv[2]
sys.path.insert(0, sys.argv[3])
sys.path.insert(0, root)
time.sleep = lambda *_: None
from conftest import FakeTI, Rig  # noqa: E402

from airflow_provider_rivet import operators as O  # noqa: E402
from airflow_provider_rivet._compat import AirflowFailException, AirflowSkipException  # noqa: E402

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
BASE = Path(tempfile.gettempdir()) / "snaprig_x"


def norm(s, t):
    s = str(s).replace(str(t), "<T>").replace(str(BASE), "<B>")
    s = re.sub(r"\.[0-9a-f]{8}(?=[-.\"' /])", ".H", s)
    return re.sub(r"0x[0-9a-f]+|\b\d{10,}\.\d+\b|run_id[\"']?: ?[\"'][^\"']*[\"']", "X", s)


def val(v, t, d=0):
    if isinstance(v, (str, bytes)):
        return norm(v, t)
    if isinstance(v, (int, float, bool, type(None))):
        return v
    if d > 6:
        return norm(repr(v), t)
    if isinstance(v, (list, tuple)):
        return [val(x, t, d + 1) for x in v]
    if isinstance(v, (set, frozenset)):
        return sorted((val(x, t, d + 1) for x in v), key=repr)
    if isinstance(v, dict):
        return {str(k): val(x, t, d + 1) for k, x in sorted(v.items(), key=lambda kv: str(kv[0]))}
    return norm(repr(v), t)


VOL = {
    "ts",
    "time",
    "timestamp",
    "elapsed",
    "duration",
    "duration_s",
    "elapsed_s",
    "pid",
    "started_at",
    "ended_at",
    "run_id",
    "seconds",
}


def clean(o):
    if isinstance(o, dict):
        return {k: clean(v) for k, v in o.items() if k not in VOL}
    if isinstance(o, list):
        return [clean(x) for x in o]
    return o


def ENTRY(name, status="success", rows=5, files=1):
    return {
        "export_name": name,
        "run_id": f"{name}-r1",
        "status": status,
        "mode": "full",
        "total_rows": rows,
        "files_produced": files,
        "rows": rows,
        "files": files,
    }


def case(key, sub, cls, spec, **opkw):
    t = BASE / hashlib.md5(key.encode()).hexdigest()[:8]
    shutil.rmtree(t, ignore_errors=True)
    t.mkdir(parents=True)
    import tempfile as tf

    tf.tempdir = str(t / "tmp")
    (t / "tmp").mkdir()
    rig = Rig(t)
    rig.scenario(**spec)
    try:
        op = rig.operator(cls, task_id="task", **opkw)
    except Exception as e:
        res[key] = {"ctor": [type(e).__name__, norm(e, t)]}
        return
    store = {}
    r, ti = rig.run(op, FakeTI("task", store=store))
    rec = {}
    if isinstance(r, BaseException):
        rec["exc"] = [type(r).__name__, isinstance(r, AirflowFailException), isinstance(r, AirflowSkipException), norm(r, t)]
    else:
        rec["result"] = val(r, t)
    rec["calls"] = val(rig.calls(), t)
    rec["events"] = [clean(val(e, t)) for e in rig.records]
    rec["xcom"] = val({f"{k[0]}/{k[1]}": v for k, v in store.items()}, t)
    files = {}
    for p in sorted(t.rglob("*")):
        if p.is_file() and "bin" not in p.relative_to(t).parts[:1] and "tmp" not in p.relative_to(t).parts[:1]:
            try:
                files[str(p.relative_to(t))] = norm(p.read_text(), t)
            except Exception:
                files[str(p.relative_to(t))] = "<binary>"
    rec["files"] = files
    res[key] = clean(rec)


lines = {
    "none": None,
    "plain": {"error": "boom", "exit_class": 1},
    "coded": {"error": "x", "exit_class": 5, "code": "RIVET_LOAD_X"},
    "reset": {"error": "connection reset by peer", "exit_class": 2},
    "stale": {
        "error": "plan 'orders': cursor has drifted since plan was generated",
        "exit_class": 5,
        "code": "RIVET_PLAN_ARTIFACT_STALE",
    },
    "secret": {"error": "bad password for postgresql://rivet:s3cr3t-pw@db.internal:5432/app", "exit_class": 1},
}
summaries = {
    "default": None,
    "ok": {"per_export": [ENTRY("orders")]},
    "failed": {"per_export": [ENTRY("orders", "failed")]},
    "mixed": {"per_export": [ENTRY("orders"), ENTRY("users", "failed")]},
    "skipped": {"per_export": [ENTRY("orders", "skipped")]},
    "empty": {"per_export": []},
}
ops = {
    "run": O.RivetRunOperator,
    "apply": O.RivetApplyOperator,
    "plan": O.RivetPlanOperator,
    "load": O.RivetLoadOperator,
    "compact": O.RivetCompactOperator,
}
for sub, cls in ops.items():
    for ex in (0, 1, 2, 5, 130):
        for ln, line in lines.items():
            for sn, summ in summaries.items():
                if sn not in ("default", "failed", "mixed") and ex not in (0, 2):
                    continue
                play = {"exit": ex}
                if line:
                    play["line"] = line
                if summ is not None:
                    play["summary"] = summ
                case(f"{sub}/exit{ex}/{ln}/{sn}", sub, cls, {sub: play}, export="orders")
    case(f"{sub}/sigkill", sub, cls, {sub: {"signal": "SIGKILL"}}, export="orders")
    case(f"{sub}/stderr_noise", sub, cls, {sub: {"exit": 2, "line": lines["reset"], "stderr_after": 300}}, export="orders")
    case(
        f"{sub}/stderr_plain",
        sub,
        cls,
        {sub: {"exit": 1, "stderr": "error: unexpected argument '--bogus' found"}},
        export="orders",
    )
    case(f"{sub}/old_binary", sub, cls, {"version": "0.32.1"}, export="orders")
    case(f"{sub}/no_export_arg", sub, cls, {})
    case(f"{sub}/unknown_export", sub, cls, {}, export="nope")
    case(f"{sub}/nostream", sub, cls, {sub: {"exit": 2, "line": lines["reset"]}}, export="orders", stream_stderr=False)
for cls in (O.RivetCdcRunOperator,):
    for ex in (0, 1, 2, 5):
        for ln, line in lines.items():
            case(f"cdc/exit{ex}/{ln}", "run", cls, {"run": {"exit": ex, **({"line": line} if line else {})}}, export="orders")
case(
    "run/two_calls_stale_plan",
    "apply",
    O.RivetApplyOperator,
    {"plan_expires_hours": -1, "apply": {"exit": 5, "line": lines["stale"]}},
    export="orders",
)
case(
    "run/cursor_drift",
    "apply",
    O.RivetApplyOperator,
    {"cursors": {"orders": "5"}, "apply": {"exit": 2, "line": lines["reset"]}},
    export="orders",
)
case(
    "plan/list_one",
    "plan",
    O.RivetPlanOperator,
    {"plan_list": [{"export_name": "orders", "prioritization": {"campaign": "c"}}]},
    export="orders",
)
case("plan/list_empty", "plan", O.RivetPlanOperator, {"plan_list": []})
Path(out).write_text(steady(json.dumps(res, indent=1, sort_keys=True, default=str)))
print(len(res), "cases")
