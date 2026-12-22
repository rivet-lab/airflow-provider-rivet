"""Snapshot of the preflight source checks with stubbed drivers and Connections: `python dev/behaviour_snapshot_preflight.py ROOT OUT.json TESTS_DIR`."""

import hashlib
import json
import re
import shutil
import sys
import time
import types
from pathlib import Path

root, out, tests = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, tests)
sys.path.insert(0, root)
time.sleep = lambda *_: None
import tempfile  # noqa: E402

from conftest import FakeTI, Rig  # noqa: E402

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
BASE = Path(tempfile.gettempdir()) / "snappre_x"


def norm(s, t):
    s = str(s).replace(str(t), "<T>").replace(str(root), "<ROOT>")
    s = re.sub(r"\.[0-9a-f]{8}(?=[-.\"' /])", ".H", s)
    return re.sub(r"0x[0-9a-f]+|\d{4}-\d\d-\d\dT[\d:.]+(\+00:00|Z)?", "X", s)


class Conn(types.SimpleNamespace):
    pass


def conn(cid, ctype, schema="appdb", extra=None, port=None):
    return Conn(
        conn_id=cid,
        conn_type=ctype,
        host=f"{cid}.host",
        port=port,
        login="u",
        password="pw",
        schema=schema,
        extra_dejson=extra or {},
    )


class Cur:
    def __init__(self, db):
        self.db, self.last = db, None

    def __enter__(self):
        return self

    def __exit__(self, *e):
        return None

    def execute(self, sql, *a):
        self.db.asked.append(sql)
        v = self.db.answers.get(sql)
        if isinstance(v, Exception):
            raise v
        self.last = v

    def fetchone(self):
        return self.last[0] if isinstance(self.last, list) else self.last

    def fetchall(self):
        return self.last if isinstance(self.last, list) else ([self.last] if self.last else [])


class Db:
    def __init__(self, answers):
        self.answers, self.asked, self.closed = answers, [], False

    def cursor(self):
        return Cur(self)

    def close(self):
        self.closed = True


def driver(name, answers, connect_error=None, log=None):
    def connect(*a, **k):
        log.append([name, [str(x) for x in a], {kk: str(v) for kk, v in sorted(k.items())}])
        if connect_error:
            raise connect_error
        db = Db(answers)
        log.append(db)
        return db

    return types.SimpleNamespace(__name__=name, connect=connect, OperationalError=OSError, Error=OSError)


MY = {
    "SELECT @@global.log_bin": (1,),
    "SELECT @@global.binlog_format": ("ROW",),
    "SELECT @@global.binlog_row_image": ("FULL",),
    "SELECT @@global.binlog_row_metadata": ("FULL",),
    "SHOW GRANTS": [("GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `u`@`%`",)],
    "SELECT @@global.server_id": (1,),
}
WAL, ROLE = "SHOW wal_level", "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user"
FREE = "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)"
SLOTS = "SELECT array_agg(slot_name) FROM pg_replication_slots"
PG = {WAL: ("logical",), ROLE: (True,), FREE: (2,), SLOTS: (None,)}


def GR(*privileges):
    return [(f"GRANT {privilege} ON *.* TO `u`@`%`",) for privilege in privileges]


my_cases = {
    "ok": {},
    "nobinlog": {"SELECT @@global.log_bin": (0,)},
    "stmt": {"SELECT @@global.binlog_format": ("STATEMENT",)},
    "mixed": {"SELECT @@global.binlog_format": ("MIXED",)},
    "minimal_image": {"SELECT @@global.binlog_row_image": ("MINIMAL",)},
    "meta_min": {"SELECT @@global.binlog_row_metadata": ("MINIMAL",)},
    "meta_missing": {"SELECT @@global.binlog_row_metadata": Exception("unknown system variable")},
    "nogrant": {"SHOW GRANTS": [("GRANT USAGE ON *.* TO `u`@`%`",)]},
    "norepl": {"SHOW GRANTS": GR("SELECT")},
    "all": {"SHOW GRANTS": GR("ALL PRIVILEGES")},
    "grants_err": {"SHOW GRANTS": Exception("denied")},
    "sid_none": {"SELECT @@global.server_id": (None,)},
    "sid_eq": {"SELECT @@global.server_id": (4271,)},
    "sid_99": {"SELECT @@global.server_id": (99,)},
    "sid_err": {"SELECT @@global.server_id": Exception("x")},
    "binlog_err": {"SELECT @@global.log_bin": Exception("boom")},
    "log_bin_on_str": {"SELECT @@global.log_bin": ("ON",)},
    "fmt_lower": {"SELECT @@global.binlog_format": ("row",)},
}
pg_cases = {
    "ok": {},
    "wal_replica": {WAL: ("replica",)},
    "wal_minimal": {WAL: ("minimal",)},
    "norole": {ROLE: (False,)},
    "role_none": {ROLE: (None,)},
    "noslots": {FREE: (0,)},
    "neg": {FREE: (-1,)},
    "slots_named": {SLOTS: (["rivet_x", "other"],)},
    "slots_slot": {SLOTS: (["rivet_shop"],)},
    "wal_err": {WAL: Exception("denied")},
    "free_none": {FREE: (None,)},
}
confs = {
    "mysql": ("mysql", "quickstart/dags/rivet/mysql_cdc.yaml"),
    "postgres": ("postgres", "examples/configs/postgres_cdc.yaml"),
    "mssql": ("mssql", "gate/tests/fixtures/init_mssql_cdc.yaml"),
    "oracle": ("oracle", "gate/tests/fixtures/init_oracle_cdc.yaml"),
    "mongo": ("mongo", "gate/tests/fixtures/init_mongodb_cdc.yaml"),
}


def case(
    key,
    ctype,
    cfgpath,
    drivers=None,
    connect_error=None,
    version=None,
    config_text=None,
    conns=True,
    init_args=(),
    no_config=False,
    check_play=None,
    source_type_fix=None,
    mode="cdc",
):
    t = BASE / hashlib.md5(key.encode()).hexdigest()[:8]
    shutil.rmtree(t, ignore_errors=True)
    t.mkdir(parents=True)
    tempfile.tempdir = str(t / "tmp")
    (t / "tmp").mkdir()
    rig = Rig(t)
    spec = {}
    if version:
        spec["version"] = version
    if check_play is not None:
        spec["check"] = check_play
    rig.scenario(**spec)
    text = config_text if config_text is not None else (Path(root) / cfgpath).read_text() if cfgpath else rig.config.read_text()
    if no_config:
        rig.config.unlink()
    else:
        rig.config.write_text(text)
    log = []
    saved = {k: sys.modules.get(k) for k in ("MySQLdb", "pymysql", "psycopg2")}
    for k in saved:
        sys.modules[k] = None
    for name, (answers) in (drivers or {}).items():
        sys.modules[name] = driver(name, answers, connect_error, log)
    orig = BaseHook.get_connection

    def get(cid):
        if not conns or cid not in ("src",):
            raise AirflowNotFoundException(cid)
        return conn(cid, ctype)

    BaseHook.get_connection = staticmethod(get)
    try:
        op = O.RivetPreflightOperator(
            task_id="preflight",
            mode=mode,
            source_env="RIVET_SOURCE_URL",
            env_from_connections={"RIVET_SOURCE_URL": {"conn_id": "src"}},
            init_args=list(init_args),
            config=str(rig.config),
            state_dir=str(rig.state_dir),
            rivet_bin=str(rig.bin / "rivet"),
            env={"RIVET_PG_URL": "postgresql://u:pw@h/d"},
            retries=2,
        )
        original = op._emit

        def record(entry):
            rig.records.append(entry)
            original(entry)

        op._emit = record
        r, ti = rig.run(op, FakeTI("preflight", store={}))
    except Exception as e:
        r, ti = e, None
    finally:
        BaseHook.get_connection = orig
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    rec = {}
    if isinstance(r, BaseException):
        rec["exc"] = [type(r).__name__, isinstance(r, AirflowFailException), norm(r, t)]
    else:
        rec["result"] = json.loads(norm(json.dumps(r, default=str), t))
    rec["calls"] = json.loads(norm(json.dumps(rig.calls(), default=str), t))
    rec["driver"] = [x if isinstance(x, list) else {"asked": x.asked, "closed": x.closed} for x in log]
    rec["events"] = [
        {k: norm(v, t) for k, v in e.items() if k not in ("ts", "time", "timestamp", "elapsed", "pid")}
        for e in rig.records
        if e.get("event")
    ]
    rec["xcom"] = json.loads(norm(json.dumps({f"{k[0]}/{k[1]}": v for k, v in (ti.store.items() if ti else [])}, default=str), t))
    res[key] = rec


for kind, (ctype, cfg) in confs.items():
    if kind == "mysql":
        for cn, ov in my_cases.items():
            case(f"mysql/{cn}", ctype, cfg, drivers={"MySQLdb": {**MY, **ov}})
        case("mysql/pymysql", ctype, cfg, drivers={"pymysql": MY})
        case("mysql/connect_error", ctype, cfg, drivers={"MySQLdb": MY}, connect_error=OSError("refused"))
        case("mysql/no_driver", ctype, cfg)
        case("mysql/old_binary", ctype, cfg, drivers={"MySQLdb": MY}, version="0.20.0")
        case(
            "mysql/check_fails",
            ctype,
            cfg,
            drivers={"MySQLdb": MY},
            check_play={"exit": 1, "line": {"error": "bad", "exit_class": 1}},
        )
        case("mysql/no_config", ctype, cfg, drivers={"MySQLdb": MY}, no_config=True, init_args=["--tls", "disable"])
        t = (Path(root) / cfg).read_text()
        case(
            "mysql/server_id_99",
            ctype,
            None,
            drivers={"MySQLdb": {**MY, "SELECT @@global.server_id": (99,)}},
            config_text=t.replace("cdc:", "cdc:\n      server_id: 99", 1),
        )
        case(
            "mysql/tls",
            ctype,
            None,
            drivers={"MySQLdb": MY},
            config_text=re.sub(r"(source:\n)", r"\1  tls: {mode: require}\n", t, count=1),
        )
        case(
            "mysql/tls_ca",
            ctype,
            None,
            drivers={"MySQLdb": MY},
            config_text=re.sub(r"(source:\n)", r"\1  tls: {mode: verify-full, ca_file: /ca.pem}\n", t, count=1),
        )
        case("mysql/conn_missing", ctype, cfg, drivers={"MySQLdb": MY}, conns=False)
        case("mysql/batch_mode", ctype, cfg, mode="batch")
    elif kind == "postgres":
        for cn, ov in pg_cases.items():
            case(f"pg/{cn}", ctype, cfg, drivers={"psycopg2": {**PG, **ov}})
        t = (Path(root) / cfg).read_text()
        case(
            "pg/slot_named",
            ctype,
            None,
            drivers={"psycopg2": {**PG, SLOTS: (["rivet_shop"],)}},
            config_text=t.replace("cdc:", "cdc:\n      slot: rivet_shop", 1),
        )
        case("pg/connect_error", ctype, cfg, drivers={"psycopg2": PG}, connect_error=OSError("refused"))
        case("pg/no_driver", ctype, cfg)
        case("pg/old_binary", ctype, cfg, drivers={"psycopg2": PG}, version="0.20.0")
        case(
            "pg/no_config",
            ctype,
            cfg,
            drivers={"psycopg2": PG},
            no_config=True,
            init_args=["--tls", "disable", "--gcs-bucket", "b"],
        )
        case("pg/conn_missing", ctype, cfg, drivers={"psycopg2": PG}, conns=False)
    else:
        case(f"{kind}/plain", ctype, cfg)
        case(f"{kind}/no_config", ctype, cfg, no_config=True)
        case(f"{kind}/conn_missing", ctype, cfg, conns=False)
for odd in ("sqlite", "unknown", "", "MySQL", "postgresql"):
    case(f"oddtype/{odd}", odd, confs["mysql"][1], drivers={"MySQLdb": MY, "psycopg2": PG})
Path(out).write_text(steady(json.dumps(res, indent=1, sort_keys=True, default=str)))
print(len(res), "cases")
