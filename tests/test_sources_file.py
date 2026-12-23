"""The sources file: read strictly, with the file, line and column of every refusal, and the drift of a config from it."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import jsonschema
import pytest
import yaml
from conftest import says

from airflow_provider_rivet.sources import (
    INIT_FLAGS,
    SourcesFileError,
    _code_part,
    _composed,
    _pasted,
    _quoted_at,
    drift,
    flag_of,
    glob_matches,
    kept,
    read_sources_file,
    skipped_by_init,
    template_settings,
)
from airflow_provider_rivet.sources_schema import (
    SCHEMA_FILE,
    error_in_words,
    mark_of,
    meant,
    placeholders,
    position,
    schema,
    schema_errors,
)

ROOT = Path(__file__).resolve().parents[1]
HEAD = "version: 1\nstate_root: /opt/airflow/rivet-state\nstate_connection: rivet_state\n"
TEMPLATE_CONFIG = """\
source:
  type: mysql
  url_env: RIVET_SOURCE_URL
  tls: {mode: disable}
load:
  target: bigquery
  project: my-project
  dataset: rivet_shop
exports:
  - name: shop_cdc
    mode: cdc
    tables: [a, b]
    destination: {type: gcs, bucket: my-bucket, prefix: shop/cdc/}
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "rivet_sources.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def refusal(tmp_path: Path, text: str) -> str:
    with pytest.raises(SourcesFileError, match=re.escape(str(tmp_path / "rivet_sources.yaml"))) as caught:
        read_sources_file(write(tmp_path, text))
    return str(caught.value).replace(str(tmp_path / "rivet_sources.yaml"), "F")


def test_each_source_takes_the_template_under_the_defaults_under_its_own(tmp_path: Path) -> None:
    (tmp_path / "rivet").mkdir()
    (tmp_path / "rivet" / "shop.yaml").write_text(TEMPLATE_CONFIG)
    spec = read_sources_file(
        write(
            tmp_path,
            HEAD
            + 'template: shop\ndefaults:\n  bigquery_dataset: "rivet_{name}"\n  tls: require\n'
            + "sources:\n  shop:\n  analytics:\n    tls: disable\n    include: [visitors]\n",
        )
    )
    assert spec.config_dir == tmp_path / "rivet" and spec.mode == "cdc" and spec.source_connection == "{name}"
    analytics = spec.sources["analytics"]
    assert analytics.settings == {
        "gcs_bucket": "my-bucket",
        "bigquery_project": "my-project",
        "tls": "disable",
        "bigquery_dataset": "rivet_analytics",
        "include": ["visitors"],
    }
    assert analytics.init_args() == [
        "--tls",
        "disable",
        "--gcs-bucket",
        "my-bucket",
        "--bigquery-project",
        "my-project",
        "--bigquery-dataset",
        "rivet_analytics",
    ]
    assert spec.sources["shop"].settings == {"bigquery_dataset": "rivet_shop", "tls": "require"}
    assert analytics.state_database() == "rivet_state_analytics"


def test_a_source_s_own_init_args_flag_wins_over_the_template_s_setting(tmp_path: Path) -> None:
    (tmp_path / "rivet").mkdir()
    (tmp_path / "rivet" / "shop.yaml").write_text(TEMPLATE_CONFIG)
    text = HEAD + "template: shop\nsources:\n  shop:\n  b:\n    init_args: [--gcs-bucket, other]\n"
    b = read_sources_file(write(tmp_path, text)).sources["b"]
    assert "gcs_bucket" not in b.settings and b.settings["bigquery_project"] == "my-project"
    assert b.init_args().count("--gcs-bucket") == 1 and "other" in b.init_args()
    text = HEAD + "template: shop\ndefaults:\n  init_args: [--gcs-bucket, other]\nsources:\n  shop:\n  b: {}\n"
    assert "gcs_bucket" not in read_sources_file(write(tmp_path, text)).sources["b"].settings


def test_state_database_connection_names_the_connection_s_own(tmp_path: Path) -> None:
    spec = read_sources_file(write(tmp_path, HEAD + "sources:\n  shop:\n    state_database: connection\n  b: {}\n"))
    assert spec.sources["shop"].state_database() is None
    assert spec.sources["b"].state_database() == "rivet_state_b"


def test_a_template_config_writing_to_two_buckets_names_both_and_asks_for_one(tmp_path: Path) -> None:
    (tmp_path / "rivet").mkdir()
    second = "  - name: shop_b\n    mode: cdc\n    tables: [c]\n    destination: {type: gcs, bucket: other, prefix: b/}\n"
    (tmp_path / "rivet" / "shop.yaml").write_text(TEMPLATE_CONFIG + second)
    config = tmp_path / "rivet" / "shop.yaml"
    said = f"{config} writes to more than one GCS bucket (my-bucket, other): name `gcs_bucket` in `defaults`"
    with pytest.raises(SourcesFileError, match=f"^{re.escape(said)}$"):
        read_sources_file(write(tmp_path, HEAD + "template: shop\nsources:\n  shop:\n  b: {}\n"))


def test_name_is_replaced_in_the_keys_of_a_mapping_too(tmp_path: Path) -> None:
    text = HEAD + 'defaults:\n  env_from_variables:\n    "X_{name}": "v_{name}"\nsources:\n  shop: {}\n'
    assert read_sources_file(write(tmp_path, text)).sources["shop"].settings == {"env_from_variables": {"X_shop": "v_shop"}}


def test_a_byte_order_mark_at_the_start_is_read_past(tmp_path: Path) -> None:
    spec = read_sources_file(write(tmp_path, "\ufeff" + HEAD + "mode: batch\nsources:\n  shop: {}\n"))
    assert (spec.mode, list(spec.sources)) == ("batch", ["shop"])
    text = "\ufeffversion: 2\nstate_root: /x\nstate_connection: s\nsources:\n  a: {}\n"
    assert says(refusal(tmp_path, text), "version", "F:1:10")


def test_a_template_with_no_config_yet_is_reported_not_refused(tmp_path: Path) -> None:
    spec = read_sources_file(write(tmp_path, HEAD + "template: a\nsources:\n  a: {}\n  b: {}\n"))
    assert spec.template_missing and "template `a`" in spec.template_missing


HEREDOC = (
    "A heredoc (`cat <<EOF`) pasted together with the commands after it writes them into the file; "
    "keep only the YAML here and run the commands in the shell"
)
ALIAS = 'starts with `*`, which YAML reads as an alias, not text: quote the glob, "*_tmp"'


@pytest.mark.parametrize(
    ("text", "said"),
    [
        (HEAD + "sources:\n  a:\n    exclude: [*_tmp]\n", f"F:6:15: `*_tmp` {ALIAS}"),
        (HEAD + "sources:\n  a:\n    exclude:\n      - *_tmp\n", f"F:7:9: `*_tmp` {ALIAS}"),
        (
            HEAD + "defaults: &defs\n  tls: disable\nsources:\n  a: *defs\n",
            "F:7:6: `*defs` is a YAML alias of the anchor `&defs`; a sources file reads no anchors or aliases: write the "
            "value out",
        ),
        (
            HEAD + "defaults: &d\n  tls: disable\nsources:\n  a: *d\n",
            "F:7:6: `*d` is a YAML alias of the anchor `&d`; a sources file reads no anchors or aliases: write the value out",
        ),
        (
            HEAD + "defaults: &d\n  tls: disable\nsources:\n  a:\n    exclude: [*]\n",
            'F:8:15: `*` starts with `*`, which YAML reads as an alias, not text: quote the glob, "*"',
        ),
        (HEAD + "sources:\n  a:\n    datset: x\n", "F:6:5: unknown key `datset`; did you mean `bigquery_dataset`?"),
        (HEAD + "sources:\n  a:\n    dataset: x\n", "F:6:5: unknown key `dataset`; did you mean `bigquery_dataset`?"),
        (HEAD + "sources:\n  a:\n    tables: [x]\n", "F:6:5: unknown key `tables`; did you mean `include`?"),
        (HEAD + "sources:\n  a:\n    bucket: x\n", "F:6:5: unknown key `bucket`; did you mean `gcs_bucket`?"),
        (
            HEAD + "sources:\n  a:\n    tls: off\n",
            "F:6:10: `sources.a.tls`: `off` is not one of disable, require, verify-ca, verify-full",
        ),
        (
            HEAD + 'defaults:\n  bigquery_dataset: "rivet_{dsn}"\nsources:\n  a: {}\n',
            "F:5:21: `{dsn}` is no placeholder of this file; the one placeholder is `{name}`, the source's name",
        ),
        (HEAD + "sources:\n  A-b: {}\n", "F:5:3: `sources`: `A-b` is not a name of lower-case letters, digits and `_`"),
        (
            "version: 1\nstate_root: \u201c/x\u201d\nstate_connection: s\nsources:\n  a: {}\n",
            "F:2:13: `\u201c` is a typographic quote (copied from a messenger or a word processor); "
            "YAML quotes with a straight \" or '",
        ),
        (
            HEAD + "sources:\n  a:\u00a0{}\n",
            "F:5:5: a no-break space (U+00A0), which a messenger or a word processor puts in copied text; "
            "retype the line with plain spaces",
        ),
        (HEAD + "sources:\n\ta: {}\n", "F:5:1: a tab in the indentation; YAML indents with spaces only"),
        (
            HEAD + "sources:\n  a: {}\nEOF\ndocker compose up -d\n",
            f"F:6:1: this line looks like a shell command, not YAML: `EOF`. {HEREDOC}\n"
            f"F:7:1: this line looks like a shell command, not YAML: `docker compose up -d`. {HEREDOC}",
        ),
        (
            HEAD + "sources:\n  a: {}\ncat <<EOF > dags/x.py\n",
            f"F:6:1: this line looks like a shell command, not YAML: `cat <<EOF > dags/x.py`. {HEREDOC}",
        ),
        (
            HEAD + "sources:\n  a: {}\n  a: {}\n",
            "F:6:3: `a` is written twice in one mapping; YAML would keep only the last one silently; write it once",
        ),
        (
            HEAD + "sources:\n  a:\n    include: orders\n",
            "F:6:14: `sources.a.include`: is str 'orders', expected array: write [orders] or one `- orders` per line",
        ),
        ("version: 2\nstate_root: /x\nstate_connection: s\nsources:\n  a: {}\n", "F:1:10: `version`: is 2; the only one is 1"),
        ("version: 1\nstate_root: /x\nsources:\n  a: {}\n", "F:1:1: `(top)`: `state_connection` is required"),
        (HEAD + "sources: {}\n", "F:4:10: `sources`: names no source; add one under `sources:`"),
        (
            HEAD + 'sources:\n  a:\n    tls: disable\n    init_args: ["--tls=require"]\n',
            "F:6:5: source `a`: init_args sets --tls, which its settings already set; keep one",
        ),
        (HEAD + "template: z\nsources:\n  a: {}\n", "F:4:11: template `z` is not a source of this file (a)"),
        (HEAD + "sources:\n  a: [\n", "F:6:1: not YAML: expected the node content, but found '<stream end>'"),
        ("", "F: the file is empty; see docs/dags-from-file.md for its shape"),
    ],
)
def test_a_refusal_names_the_line_the_column_and_what_was_meant(tmp_path: Path, text: str, said: str) -> None:
    assert refusal(tmp_path, text) == said


def test_a_comment_may_hold_what_a_value_may_not(tmp_path: Path) -> None:
    text = HEAD + '# docker compose up -d, \u201cquoted\u201d, [*_tmp]\nsources:\n  a:\n    exclude: ["*_tmp"]  # *_old\n'
    assert read_sources_file(write(tmp_path, text)).sources["a"].settings == {"exclude": ["*_tmp"]}


def test_a_cron_schedule_with_stars_reads_unquoted_and_quoted(tmp_path: Path) -> None:
    text = HEAD + 'defaults:\n  schedule: 0 4-18/2 * * *\nsources:\n  a:\n    schedule: "*/30 * * * *"\n  b: {}\n'
    spec = read_sources_file(write(tmp_path, text))
    assert spec.sources["a"].settings["schedule"] == "*/30 * * * *" and spec.sources["b"].settings["schedule"] == "0 4-18/2 * * *"


@pytest.mark.parametrize(
    "schedule",
    [
        "@once",
        "@continuous",
        "@hourly",
        "@daily",
        "@weekly",
        "@monthly",
        "@quarterly",
        "@yearly",
        "0 6 * * *",
        "*/5 * * * *",
        "null",
    ],
)
def test_a_schedule_airflow_reads_is_accepted(tmp_path: Path, schedule: str) -> None:
    spec = read_sources_file(write(tmp_path, HEAD + f"sources:\n  a:\n    schedule: {schedule!r}\n".replace("'null'", "null")))
    assert spec.sources["a"].settings["schedule"] == (None if schedule == "null" else schedule)


@pytest.mark.parametrize("schedule", ["every day", "", "@dayly", "0 6 * *", "0 0 * * 8"])
def test_a_schedule_airflow_cannot_read_is_the_source_s_problem_with_its_line_and_the_others_are_read(
    tmp_path: Path, schedule: str
) -> None:
    text = HEAD + f"sources:\n  ok: {{}}\n  late:\n    schedule: {schedule!r}\n"
    spec = read_sources_file(write(tmp_path, text))
    assert spec.sources["ok"].problem is None
    problem = spec.sources["late"].problem
    assert problem.startswith(f"{tmp_path / 'rivet_sources.yaml'}:7:15:") and repr(schedule) in problem


def test_a_schedule_from_the_defaults_is_the_problem_of_each_source_that_takes_it_at_the_line_of_the_defaults(
    tmp_path: Path,
) -> None:
    spec = read_sources_file(
        write(tmp_path, HEAD + "defaults:\n  schedule: every day\nsources:\n  a: {}\n  b:\n    schedule: '@daily'\n")
    )
    assert spec.sources["a"].problem.split(":")[1:3] == ["5", "13"] and spec.sources["b"].problem is None


def test_every_error_of_a_file_is_reported_at_once(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + 'defaults:\n  bigquery_dataset: "{dsn}"\nsources:\n  a:\n    datset: x\n    tls: off\n')
    assert said.count("\n") == 2 and "{dsn}" in said and "datset" in said and "`off`" in said


def test_the_schema_is_a_valid_json_schema_with_one_key_per_init_flag() -> None:
    doc = json.loads(SCHEMA_FILE.read_text())
    jsonschema.Draft202012Validator.check_schema(doc)
    assert set(INIT_FLAGS) <= set(doc["$defs"]["settings"]["properties"])
    assert schema() == doc


def test_the_example_validates_against_the_schema_as_an_editor_reads_it() -> None:
    example = yaml.safe_load((ROOT / "examples" / "rivet_sources.yaml").read_text())
    validator = jsonschema.Draft202012Validator(schema())
    assert [e.message for e in validator.iter_errors(example)] == []
    assert sorted(example["sources"]) == ["analytics", "billing", "shop"]
    example["sources"]["billing"]["datset"] = "x"
    [error] = validator.iter_errors(example)
    assert list(error.absolute_path) == ["sources", "billing"] and "'datset': 'x'" in error.message


@pytest.mark.parametrize(
    ("pattern", "name", "matches"),
    [
        ("orders", "orders", True),
        ("orders", "orders2", False),
        ("ord*", "orders", True),
        ("*_tmp", "x_tmp", True),
        ("*_tmp", "x_tmp_old", False),
        ("ord?rs", "orders", True),
        ("Orders", "orders", False),
        ("a[1]", "a[1]", True),
        ("a.b", "axb", False),
        ("*", "", True),
    ],
)
def test_a_glob_matches_as_rivet_init_matches_it(pattern: str, name: str, matches: bool) -> None:
    assert glob_matches(pattern, name) is matches


def test_exclude_wins_and_no_include_keeps_all() -> None:
    assert kept("orders", (), ()) and not kept("orders", ("orders",), ("ord*",)) and not kept("users", ("orders",), ())


STREAM = {
    "load": {"target": "bigquery", "tables": {"clicks": {"layout": "base_buffer"}}},
    "exports": [
        {"name": "analytics_cdc", "mode": "cdc", "tables": ["pageviews", "visitors", "clicks"]},
        {"name": "snap", "table": "snapshots", "mode": "full"},
    ],
}


def test_drift_names_each_extra_table_and_where_it_is_written() -> None:
    found = drift(STREAM, "cdc", ["pageviews", "visitors", "sessions"], [])
    assert list(found.extra) == ["clicks"] and list(found.missing) == ["sessions"]
    assert found.places["clicks"] == ["`tables:` of export `analytics_cdc`", "`load.tables.clicks`"]
    assert says(found.text(Path("/c/analytics.yaml")), "tables:", "analytics_cdc", "load.tables.clicks", "/c/analytics.yaml")


def test_no_drift_when_the_config_captures_what_the_file_says() -> None:
    assert not drift(STREAM, "cdc", ["*"], [])
    assert not drift(STREAM, "cdc", [], ["*_old"])
    assert drift(STREAM, "cdc", [], ["clicks"]).extra == ["clicks"]
    assert not drift(STREAM, "cdc", ["pageviews", "visitors", "clicks", "gone"], ["gone"])
    assert not drift(STREAM, "cdc", ["pageviews", "?isitors", "clicks"], []), "a glob with `?` names no table that is missing"


def test_a_table_init_left_out_of_the_stream_is_not_missing() -> None:
    text = "exports:\n  # SKIPPED user-events: its name cannot be a `table:` shortcut\n  # SKIPPED 'Orders': its name\n"
    assert skipped_by_init(text) == ["user-events", "Orders"]
    assert skipped_by_init("  # SKIPPED 'Xmas-sales': its name\n") == ["Xmas-sales"]
    found = drift(STREAM, "cdc", ["pageviews", "visitors", "clicks", "user-events", "sessions"], [], skipped_by_init(text))
    assert list(found.missing) == ["sessions"]


def test_a_table_named_with_its_database_and_schema_is_compared_by_its_last_part() -> None:
    doc = {"exports": [{"name": "c", "mode": "cdc", "tables": ["shop.dbo.orders"]}]}
    assert not drift(doc, "cdc", ["orders"], [])


def test_a_mongo_collection_with_a_dot_is_compared_whole() -> None:
    doc = {"source": {"type": "mongo"}, "exports": [{"name": "c", "mode": "cdc", "tables": ["events.2024"]}]}
    assert not drift(doc, "cdc", ["events.2024"], []) and not drift(doc, "cdc", ["events.*"], [])
    assert drift(doc, "cdc", ["2024"], []).extra == ["events.2024"]


def test_a_batch_source_compares_its_batch_exports_by_schema_less_name() -> None:
    doc = {"exports": [{"name": "dbo_orders", "table": "dbo.orders"}, {"name": "dbo_users", "table": "dbo.users"}]}
    found = drift(doc, "batch", ["orders"], [])
    assert list(found.extra) == ["dbo.users"] and found.places["dbo.users"] == ["export `dbo_users`"]
    assert list(found.missing) == []


def test_a_query_export_is_the_table_it_is_named_after_so_a_batch_config_that_captures_the_include_does_not_drift() -> None:
    doc = {
        "exports": [
            {"name": "orders", "query": "SELECT * FROM orders", "mode": "full"},
            {"name": "customers", "query": "SELECT * FROM customers", "mode": "full"},
        ]
    }
    assert not drift(doc, "batch", ["orders", "customers"], ["*_tmp"])
    found = drift(doc, "batch", ["orders", "customers"], ["customers"])
    assert list(found.extra) == ["customers"] and found.places["customers"] == ["export `customers`"]
    assert not found.missing
    assert list(drift(doc, "batch", ["orders", "customers", "returns"], []).missing) == ["returns"]
    assert not drift({"exports": [{"query": "SELECT 1"}]}, "batch", ["orders"], []).extra


def test_a_hash_starts_a_comment_only_after_a_blank_and_outside_quotes() -> None:
    assert _code_part("a: b # c") == "a: b "
    assert _code_part("# c") == ""
    assert _code_part("a: b#c") == "a: b#c"
    assert _code_part('a: "x # y" # c') == 'a: "x # y" '
    assert _code_part("a: 'x # y'") == "a: 'x # y'"
    assert _code_part("a:\t# c") == "a:\t"
    assert _code_part("a: X # c") == "a: X "


def test_a_position_inside_a_quoted_scalar_is_quoted() -> None:
    assert _quoted_at('k: "a *b"', 7) is True and _quoted_at("k: 'a *b'", 7) is True
    assert _quoted_at('k: "a" *b', 7) is False and _quoted_at("k: *b", 3) is False


def test_pasted_text_is_found_on_every_line_and_a_comment_is_no_command() -> None:
    f = Path("F")
    assert list(_pasted(f, "\ufeffa: 1\n")) == []
    found = list(_pasted(f, "a:\u00a0{}\nb:\u00a0{}\n"))
    assert [m.split(": ")[0] for m in found] == ["F:1:3", "F:2:3"]
    assert list(_pasted(f, "# docker compose up -d\n")) == []
    assert list(_pasted(f, "a: 1 # cat <<EOF\n")) == []
    assert list(_pasted(f, "docker compose up -d\n")) == [
        "F:1:1: this line looks like a shell command, not YAML: `docker compose up -d`. A heredoc (`cat <<EOF`) pasted "
        "together with the commands after it writes them into the file; keep only the YAML here and run the commands in "
        "the shell"
    ]


def test_an_alias_error_of_yaml_says_to_quote_the_glob(tmp_path: Path) -> None:
    with pytest.raises(SourcesFileError, match="must be quoted") as caught:
        _composed(tmp_path / "f.yaml", "a: *nowhere\n")
    assert str(caught.value).endswith('; a glob that starts with `*` must be quoted: "*_tmp"')


def test_a_position_without_a_mark_is_the_first_column_of_the_first_line() -> None:
    assert position(None) == (1, 1)


def test_the_mark_of_a_path_is_the_deepest_one_the_file_has() -> None:
    root, a = object(), object()
    assert mark_of({(): root, ("a",): a}, ["a", "b", "c"]) is a
    assert mark_of({(): root, ("a",): a}, ["x", "y"]) is root
    assert mark_of({("a",): a}, ["x"]) is None and mark_of({}, []) is None


def test_a_misspelt_key_of_the_defaults_is_met_with_the_setting_it_resembles(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "defaults:\n  datset: x\nsources:\n  a: {}\n")
    assert says(said, "datset", "bigquery_dataset", "F:5:3")


def test_a_misspelt_placeholder_in_a_list_is_named_where_it_stands(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + 'defaults:\n  exclude:\n    - "x_{dsn}"\nsources:\n  a: {}\n')
    assert said.startswith("F:6:7: `{dsn}` is no placeholder")


def test_a_key_with_no_likeness_is_met_with_the_keys_that_exist(tmp_path: Path) -> None:
    keys = ", ".join(sorted(schema()["$defs"]["settings"]["properties"]))
    assert says(refusal(tmp_path, HEAD + "sources:\n  a:\n    zzzzzzzz: x\n"), "zzzzzzzz", "F:6:5", str(keys))
    top = ", ".join(sorted(schema()["properties"]))
    assert says(refusal(tmp_path, HEAD + "zzzzzzzz: x\nsources:\n  a: {}\n"), "zzzzzzzz", "F:4:1", str(top))


def test_a_key_is_met_with_the_setting_whose_last_word_it_is(tmp_path: Path) -> None:
    multi = [k for k in schema()["$defs"]["settings"]["properties"] if k.count("_") >= 2]
    assert multi != []
    key = multi[0]
    last = key.split("_", 1)[-1]
    assert refusal(tmp_path, HEAD + f"sources:\n  a:\n    {last}: x\n").endswith(f"did you mean `{key}`?")


def test_a_setting_of_the_wrong_kind_and_an_empty_one_are_told_apart(tmp_path: Path) -> None:
    assert says(refusal(tmp_path, HEAD + "sources:\n  a:\n    gcs_bucket: [x]\n"), "sources.a.gcs_bucket", "F:6:17")
    assert says(refusal(tmp_path, HEAD + 'sources:\n  a:\n    gcs_bucket: ""\n'), "sources.a.gcs_bucket", "F:6:17")


def test_a_source_s_own_init_args_follow_the_flags_its_settings_make() -> None:
    from airflow_provider_rivet.sources import Source

    assert Source("a", {"tls": "disable", "init_args": ["--x", "1"]}).init_args() == ["--tls", "disable", "--x", "1"]


def test_a_source_error_names_the_line_of_the_source(tmp_path: Path) -> None:
    text = HEAD + 'sources:\n  a:\n    tls: disable\n    init_args: ["--tls=require"]\n'
    assert refusal(tmp_path, text).startswith("F:6:5: source `a`: init_args sets --tls")


def test_a_pasted_invisible_character_is_named_with_the_remedy() -> None:
    assert list(_pasted(Path("F"), "a:\u00a0{}\n")) == [
        "F:1:3: a no-break space (U+00A0), which a messenger or a word processor puts in copied text; retype the line with "
        "plain spaces"
    ]


def test_an_alias_is_found_before_a_quote_the_line_leaves_open() -> None:
    [found] = _pasted(Path("F"), 'exclude: [*_tmp, "a\n')
    assert found.startswith("F:1:11: `*_tmp` starts with `*`")
    assert _quoted_at("a: X *b", 5) is False


def test_the_mark_of_a_path_skips_only_the_part_the_file_lacks() -> None:
    a, b = object(), object()
    assert mark_of({("a",): a, ("a", "b"): b}, ["a", "b", "c"]) is b


def test_a_file_that_is_not_yaml_is_refused_at_the_place_yaml_gave(tmp_path: Path) -> None:
    assert says(refusal(tmp_path, HEAD + "sources:\n  a: [\n"), "F:6:1", "<stream")


def test_a_file_whose_top_level_is_a_list_is_refused_as_such(tmp_path: Path) -> None:
    assert refusal(tmp_path, "- a\n- b\n").startswith("F:1:1: `(top)`: is list ['a', 'b'], expected object")


def test_a_setting_that_may_be_text_or_null_names_both_types(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "sources:\n  a:\n    schedule: [x]\n")
    assert says(said, "sources.a.schedule", "F:6:15")


def test_a_file_that_starts_with_the_letter_of_a_mark_is_read_whole(tmp_path: Path) -> None:
    assert "F:1:1: unknown key `Xxx`" in refusal(tmp_path, "Xxx: 1\n" + HEAD + "sources:\n  a: {}\n")


def test_the_config_folder_is_the_one_the_file_names(tmp_path: Path) -> None:
    assert read_sources_file(write(tmp_path, HEAD + "config_dir: confs\nsources:\n  a: {}\n")).config_dir == tmp_path / "confs"


def test_a_quote_left_open_is_refused_where_yaml_found_the_end(tmp_path: Path) -> None:
    assert says(refusal(tmp_path, HEAD + "sources:\n  a: 'x\n"), "F:6:1")


def test_a_schema_error_of_a_kind_no_one_worded_is_told_as_the_validator_said_it() -> None:
    from types import SimpleNamespace

    assert says(
        error_in_words(SimpleNamespace(validator="uniqueItems", message="['a', 'a'] has non-unique elements")),
        "['a', 'a']",
        "non-unique",
    )


def test_a_type_error_that_is_no_list_given_as_text_has_no_hint() -> None:
    error = SimpleNamespace(validator="type", validator_value=["string", "null"], instance=3, message="")
    text = error_in_words(error)
    assert says(text, "is int 3", "expected string or null") and text.endswith("null")


def test_an_empty_text_where_one_is_needed_is_called_empty() -> None:
    assert error_in_words(SimpleNamespace(validator="minLength", message="x")) == "is empty"


def test_every_placeholder_of_a_list_is_found(tmp_path: Path) -> None:
    found = placeholders(tmp_path / "f", {"a": "{x}", "b": ["{y}", "{z}"]}, {})
    assert says(" ".join(found), "{x}", "{y}", "{z}") and len(found) == 3


def test_an_unknown_key_with_no_mark_of_its_own_is_placed_at_its_mapping(tmp_path: Path) -> None:
    mark = yaml.Mark("f", 0, 6, 4, "", 0)
    doc = {"version": 1, "state_root": "/x", "state_connection": "s", "sources": {"a": {"datset": 1}}}
    found = schema_errors(tmp_path / "f", doc, {("sources",): mark})
    assert len(found) == 1 and says(found[0], tmp_path / "f", ":7:5:", "`datset`", "`bigquery_dataset`")


def test_a_load_that_is_no_mapping_gives_no_bigquery_project(tmp_path: Path) -> None:
    config = tmp_path / "shop.yaml"
    config.write_text("load: [bigquery]\nexports: []\n")
    assert "bigquery_project" not in template_settings(config)


def test_the_array_hint_is_given_only_to_a_text_where_a_list_is_wanted() -> None:
    number = error_in_words(SimpleNamespace(validator="type", validator_value="array", instance=3))
    assert says(number, "is int 3", "expected array") and number.endswith("array")
    text = error_in_words(SimpleNamespace(validator="type", validator_value="object", instance="x"))
    assert says(text, "is str 'x'", "expected object") and text.endswith("object")


def test_unknown_keys_of_different_types_are_all_reported_in_order(tmp_path: Path) -> None:
    doc = {"version": 1, "state_root": "/x", "state_connection": "s", "sources": {"a": {}}, 2: 1, "b": 1}
    found = [line for line in schema_errors(tmp_path / "f", doc, {}) if "unknown key" in line]
    assert [line.split("unknown key ")[1].split(";")[0] for line in found] == ["`2`", "`b`"]


def test_a_yaml_error_with_no_mark_names_the_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise yaml.MarkedYAMLError(problem="boom")

    monkeypatch.setattr(yaml, "compose", broken)
    with pytest.raises(SourcesFileError, match="boom") as caught:
        _composed(tmp_path / "f.yaml", "a: 1\n")
    assert says(caught.value, tmp_path / "f.yaml", "not YAML", "boom") and not str(caught.value).startswith("None")


def test_a_project_of_a_load_that_is_not_bigquery_is_not_a_bigquery_project(tmp_path: Path) -> None:
    config = tmp_path / "shop.yaml"
    config.write_text("load: {target: clickhouse, project: p}\nexports: []\n")
    assert "bigquery_project" not in template_settings(config)


def test_a_long_shell_line_is_quoted_up_to_sixty_characters() -> None:
    line = "docker compose up -d " + "x" * 60
    found = list(_pasted(Path("f"), line + "\n"))
    assert len(found) == 1 and f"`{line[:60]}`" in found[0] and line[:61] not in found[0]


def test_only_the_part_after_the_first_underscore_is_a_hint() -> None:
    assert meant("q_r", ["p_q_r", "r_x"]) == "p_q_r"
    assert meant("r", ["p_q_r", "r_x"]) is None


def test_a_file_that_cannot_be_read_or_is_not_utf8_or_has_a_yaml_error_with_no_place_names_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "sources.yaml"
    path.mkdir()
    with pytest.raises(SourcesFileError, match=re.escape(str(path))):
        read_sources_file(path)
    path.rmdir()
    path.write_bytes(b"abc\xff")
    with pytest.raises(SourcesFileError, match=r"UTF-8 at byte 3"):
        read_sources_file(path)
    path.write_text("sources: {}\n")

    def broken(*_: object, **__: object) -> None:
        raise yaml.YAMLError("odd")

    monkeypatch.setattr(yaml, "compose", broken)
    with pytest.raises(SourcesFileError, match=re.escape(f"{path}: not YAML")):
        read_sources_file(path)


def test_a_short_flag_with_its_value_attached_is_the_short_flag() -> None:
    assert flag_of("-oX") == "-o" and flag_of("-o=X") == "-o" and flag_of("--out=x") == "--out"


def test_the_schema_is_read_as_utf8_whatever_the_locale_says(monkeypatch: pytest.MonkeyPatch) -> None:
    read: list[object] = []
    real = Path.read_text

    def spy(self: Path, encoding: object = None, *args: object, **kwargs: object) -> str:
        read.append(encoding)
        return real(self, "utf-8")

    monkeypatch.setattr(Path, "read_text", spy)
    schema()
    assert read == ["utf-8"]
