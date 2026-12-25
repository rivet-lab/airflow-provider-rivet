"""Compare each exported Parquet column with the source value: compare_types.py INPUT.json, prints markdown."""

import datetime
import decimal
import glob
import json
import struct
import sys
import uuid

import psycopg2
import pyarrow.parquet as pq

spec = json.load(open(sys.argv[1]))
con = psycopg2.connect(spec["url"])
cur = con.cursor()
TOOLS = ["rivet", "ingestr", "dlt default", "dlt pyarrow"]


def norm(v, like=None):
    """A comparable form of a value, whatever Python type each tool's Parquet reads back as."""
    if v is None:
        return None
    if isinstance(v, memoryview):
        v = bytes(v)
    if isinstance(v, bytes | bytearray):
        return v.hex()
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, bool):
        return v
    if isinstance(v, int | decimal.Decimal):
        return str(decimal.Decimal(v).normalize() + 0)
    if isinstance(v, float):
        return str(decimal.Decimal(repr(v)).normalize() + 0)
    if isinstance(v, datetime.datetime):
        if v.tzinfo:
            v = v.astimezone(datetime.UTC).replace(tzinfo=None)
        return v.isoformat()
    if isinstance(v, datetime.date | datetime.time):
        return v.isoformat()
    if isinstance(v, datetime.timedelta):
        return "td:" + str(v)
    if isinstance(v, list | dict):
        return json.dumps(v, sort_keys=True, ensure_ascii=False, default=str)
    if isinstance(v, str) and isinstance(like, list | dict):
        try:
            return json.dumps(json.loads(v), sort_keys=True, ensure_ascii=False)
        except ValueError:
            return v
    return v


def cell(tool, table, col, ci, exp, exptxt, ty):
    run = spec["runs"].get(f"{tool}|{table}")
    if run is None:
        return "not run"
    if run["rc"]:
        return "run failed"
    files = sorted(glob.glob(run["pattern"]))
    if not files:
        return "no file"
    t = pq.read_table(files[0]).sort_by("id")
    sch = pq.ParquetFile(files[0]).schema
    names = [sch.column(i).path.split(".")[0] for i in range(len(sch))]
    if col not in t.column_names:
        return "not exported"
    pc = sch.column(names.index(col))
    lt = str(pc.logical_type)
    ptype = pc.physical_type + ("" if lt == "None" else "/" + lt.split("(")[0])
    if str(t.schema.field(col).type).startswith("list"):
        ptype = "LIST<" + ptype + ">"
    bad = []
    for r, v in enumerate(t.column(col).to_pylist()):
        e = exp[r][ci]
        if ty == "real" and isinstance(v, float) and e is not None:
            e, v = struct.unpack("f", struct.pack("f", e))[0], struct.unpack("f", struct.pack("f", v))[0]
        same_text = isinstance(v, str) and v == exptxt[r][ci]
        if norm(v, e) != norm(e) and not same_text:
            bad.append(f"`{(exptxt[r][ci] or 'NULL')[:30]}` -> `{'NULL' if v is None else str(v)[:30]}`")
    return f"{ptype} " + ("=" if not bad else "**≠** " + "; ".join(bad[:2]))


for table in ("type_matrix", "edge"):
    cur.execute(
        "select column_name, case when data_type in ('USER-DEFINED','ARRAY') then udt_name else data_type end"
        " || coalesce('('||numeric_precision||','||numeric_scale||')','') from information_schema.columns where table_name=%s order by ordinal_position",
        (table,),
    )
    cols = cur.fetchall()
    sel = ",".join(f'"{c}"' for c, _ in cols)
    cur.execute(f"select {sel} from {table} order by id")
    exp = cur.fetchall()
    sel_text = ",".join(f'"{c}"::text' for c, _ in cols)
    cur.execute(f"select {sel_text} from {table} order by id")
    exptxt = cur.fetchall()
    print(f"### `{table}`\n")
    print("`=`: the value read back equals the source value. `≠`: source text -> value read back.\n")
    print("| column | source type | " + " | ".join(TOOLS) + " |")
    print("|---|---|" + "---|" * len(TOOLS))
    for ci, (c, ty) in enumerate(cols):
        print(f"| {c} | {ty} | " + " | ".join(cell(t, table, c, ci, exp, exptxt, ty) for t in TOOLS) + " |")
    print()
print("### Runs that failed\n")
for key, run in spec["runs"].items():
    if run["rc"]:
        print(f"- `{key}`: {run['err']}")
    elif run["first"]:
        print(f"- `{key}`: ran only on a view without `interval_col`; on the table itself: {run['first']}")
