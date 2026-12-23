"""A sources file read against its JSON Schema: unknown keys, wrong types and stray placeholders, each with file, line and column."""

from __future__ import annotations

import difflib
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml
from croniter import croniter

SCHEMA_FILE = Path(__file__).with_name("schemas") / "rivet-sources.schema.json"
PLACEHOLDER = re.compile(r"\{([^{}]*)\}")
KEY_MARK = "\0key"
SETTING_ALIASES = {
    "dataset": "bigquery_dataset",
    "project": "bigquery_project",
    "bucket": "gcs_bucket",
    "tls_mode": "tls",
    "tables": "include",
    "state_db": "state_database",
    "database": "state_database",
}


def where(path: Path, line: int, column: int) -> str:
    """`file:line:column`, both counted from 1."""
    return f"{path}:{line}:{column}"


def schema() -> dict[str, Any]:
    """The JSON Schema of a sources file."""
    return dict(yaml.safe_load(SCHEMA_FILE.read_text(encoding="utf-8")))


def keys_of(schema_doc: Mapping[str, Any], path: Sequence[Any]) -> list[str]:
    """The keys the schema allows in the mapping at `path`."""
    if not path:
        return sorted(schema_doc["properties"])
    if path[0] in ("defaults", "sources"):
        return sorted(schema_doc["$defs"]["settings"]["properties"])
    return []


def mark_of(marks: Mapping[tuple[Any, ...], yaml.Mark], path: Sequence[Any]) -> yaml.Mark | None:
    """The mark of the deepest value of `path` the file has."""
    at = tuple(path)
    if at in marks:
        return marks[at]
    return mark_of(marks, at[:-1]) if at else None


def schema_errors(path: Path, doc: Any, marks: Mapping[tuple[Any, ...], yaml.Mark]) -> list[str]:
    """Each place the document breaks the schema, as `file:line:column: key: what is wrong`. A source written with no
    settings is read as `{}`, so an error in a source's settings is reported as that setting's own."""
    import jsonschema

    schema_doc = schema()
    properties = schema_doc["properties"]
    sources = {**properties["sources"], "additionalProperties": {"$ref": "#/$defs/settings"}}
    checked = {**schema_doc, "properties": {**properties, "sources": sources}}
    if isinstance(doc, Mapping) and isinstance(doc.get("sources"), Mapping):
        doc = {**doc, "sources": {k: {} if v is None else v for k, v in doc["sources"].items()}}
    out: list[tuple[int, int, str]] = []
    for error in jsonschema.Draft202012Validator(checked).iter_errors(doc):
        at = list(error.absolute_path)
        if error.validator == "additionalProperties" and isinstance(error.instance, Mapping):
            allowed = keys_of(schema_doc, at)
            for key in sorted(set(error.instance) - set(allowed), key=str):
                close = meant(str(key), allowed)
                said = f"; did you mean `{close}`?" if close else f"; the keys here are {', '.join(allowed)}"
                mark = marks.get((KEY_MARK, *at, key)) or mark_of(marks, [*at, key])
                out.append((*position(mark), f"unknown key `{key}`{said}"))
            continue
        out.append((*position(mark_of(marks, at)), f"`{'.'.join(map(str, at)) or '(top)'}`: {error_in_words(error)}"))
    return [f"{where(path, line, column)}: {text}" for line, column, text in sorted(set(out))]


def meant(key: str, allowed: Sequence[str]) -> str | None:
    """The allowed key most likely meant by `key`: a known alias, else the closest key or key ending (`datset` is
    `bigquery_dataset`)."""
    if SETTING_ALIASES.get(key) in allowed:
        return SETTING_ALIASES[key]
    names = {k: k for k in allowed} | {k.partition("_")[2]: k for k in allowed if "_" in k}
    close = difflib.get_close_matches(key, names)
    return names[close[0]] if close else None


def position(mark: yaml.Mark | None) -> tuple[int, int]:
    """(line, column) from 1 of a mark; (1, 1) without one."""
    return (mark.line + 1, mark.column + 1) if mark else (1, 1)


def error_in_words(error: Any) -> str:  # noqa: PLR0911
    """A schema error in words an operator reads."""
    kind = error.validator
    if kind == "required":
        missing = str(error.message).split("'")[1]
        return f"`{missing}` is required"
    if kind == "enum":
        return f"`{error.instance}` is not one of {', '.join(map(str, error.validator_value))}"
    if kind == "const":
        return f"is {error.instance!r}; the only one is {error.validator_value!r}"
    if kind == "type":
        wanted = error.validator_value
        wanted = " or ".join(wanted) if isinstance(wanted, list) else wanted
        hint = ""
        if wanted == "array" and isinstance(error.instance, str):
            hint = f": write [{error.instance}] or one `- {error.instance}` per line"
        return f"is {type(error.instance).__name__} {error.instance!r}, expected {wanted}{hint}"
    if kind == "pattern":
        if error.validator_value == "^[a-z0-9_]+$":
            return f"`{error.instance}` is not a name of lower-case letters, digits and `_`"
        return f"`{error.instance}` does not read as {error.validator_value}"
    if kind == "minProperties":
        return "names no source; add one under `sources:`"
    if kind == "minLength":
        return "is empty"
    return str(error.message)


def placeholders(path: Path, doc: Any, marks: Mapping[tuple[Any, ...], yaml.Mark], at: tuple[Any, ...] = ()) -> list[str]:
    """Every `{...}` in a text value other than `{name}`, the one placeholder the file has."""
    out: list[str] = []
    if isinstance(doc, Mapping):
        for key, value in doc.items():
            out += placeholders(path, value, marks, (*at, key))
    elif isinstance(doc, list):
        for index, value in enumerate(doc):
            out += placeholders(path, value, marks, (*at, index))
    elif isinstance(doc, str):
        for found in PLACEHOLDER.findall(doc):
            if found != "name":
                line, column = position(mark_of(marks, at))
                out.append(
                    f"{where(path, line, column)}: `{{{found}}}` is no placeholder of this file; the one placeholder is "
                    f"`{{name}}`, the source's name"
                )
    return out


SCHEDULE_PRESETS = frozenset({"@once", "@continuous", "@hourly", "@daily", "@weekly", "@monthly", "@quarterly", "@yearly"})


def schedule_problem(
    path: Path,
    marks: Mapping[tuple[Any, ...], yaml.Mark],
    name: str,
    settings: Mapping[str, Any],
    defaults: Mapping[str, Any] | None,
    own: Mapping[str, Any] | None,
) -> str | None:
    """What is wrong with a source's `schedule`, with the line it is written on: a string that is neither a preset nor a
    cron expression, which Airflow refuses only when it builds the DAG. The source's DAG is then a refused one, and
    the other sources of the file are built."""
    schedule = settings.get("schedule")
    if not isinstance(schedule, str) or schedule in SCHEDULE_PRESETS or croniter.is_valid(schedule):
        return None
    key = ("sources", name, "schedule") if "schedule" in (own or {}) else ("defaults", "schedule")
    line, column = position(marks.get(key))
    return (
        f"{where(path, line, column)}: schedule {schedule!r} is neither a cron expression nor one of "
        f"{', '.join(sorted(SCHEDULE_PRESETS))}; write it like '0 6 * * *', or null to run it by hand"
    )
