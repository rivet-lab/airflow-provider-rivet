"""The discovery arguments of `rivet init` and the baseline check of its output."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from ..sources import flag_of
from .base import PASS, WARN, Check

DISCOVERY_FLAGS = ("--include", "--exclude", "--schema", "--table", "--tls", "--tls-ca")


def discovery_args(init_args: Sequence[str]) -> list[str]:
    """The arguments of `init_args` that choose the tables, for `rivet init --discover`, which refuses the others."""
    out: list[str] = []
    keep = False  # pragma: no mutate - None and False both leave leading non-flag arguments out
    for arg in init_args:
        if arg.startswith("-"):
            keep = flag_of(arg) in DISCOVERY_FLAGS
        if keep:
            out.append(arg)
    return out


def baseline(discovery: Mapping[str, Any], config: str) -> Check:
    """Whether the first run reads a table rivet would page in one SELECT, as `rivet init --mode cdc` lays it out."""
    name = "baseline"
    tables = [t for t in discovery.get("tables") or [] if isinstance(t, Mapping)]
    if not tables:
        return Check(name, WARN, "`rivet init --discover` finds no table", "check the source's `schema`, `include` and `exclude`")
    kind = discovery.get("source_type")
    if len(tables) > 1 and (kind == "mysql" or (kind == "postgres" and all(t.get("schema") == "public" for t in tables))):
        return Check(name, PASS, f"{len(tables)} tables in one stream; each baseline is read through its batch recipe")
    paged = [t for t in tables if t.get("suggested_mode") not in (None, "full")]
    if not paged:
        return Check(name, PASS, f"{_tables(tables)} read in one SELECT each, as rivet suggests")
    return Check(
        name,
        WARN,
        f"{_tables(paged)} read in one SELECT each on one connection though rivet would page them, and "
        "`tuning.statement_timeout_s` stops a SELECT (300 s under the `balanced` profile)",
        f"after `init`, in {config} replace `initial: snapshot` with `backfill: auto` and add a batch export of each of these "
        "tables as its recipe (`mode: chunked`, `chunk_by_key: <key>`, `parallel: 4`); raising `tuning.statement_timeout_s` "
        "instead keeps one SELECT (rivet-lab/rivet#878)",
    )


def _tables(tables: Sequence[Mapping[str, Any]]) -> str:
    """The tables by name with rivet's estimate of their rows."""
    named = []
    for t in tables:
        rows = t.get("row_estimate")
        label = ".".join(str(p) for p in (t.get("schema"), t.get("table")) if p)
        named.append(f"`{label}` (~{rows:,} rows)" if isinstance(rows, int) else f"`{label}`")
    return ", ".join(named)
