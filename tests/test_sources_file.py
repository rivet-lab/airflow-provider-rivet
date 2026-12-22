"""The sources file: read strictly, with the file, line and column of every refusal, and the drift of a config from it."""

from __future__ import annotations

import json
import re
from pathlib import Path

import jsonschema
import pytest
import yaml

from airflow_provider_rivet.sources import (
    INIT_FLAGS,
    SCHEMA_FILE,
    Drift,
    SourcesFileError,
    _code_part,
    _composed,
    _flag,
    _keys_of,
    _mark_of,
    _meant,
    _pasted,
    _position,
    _quoted_at,
    _said,
    drift,
    glob_matches,
    kept,
    read_sources_file,
    schema,
    skipped_by_init,
    template_settings,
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
    assert refusal(tmp_path, text) == "F:1:10: `version`: is 2; the only one is 1"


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
    assert found.text(Path("/c/analytics.yaml")) == (
        "/c/analytics.yaml captures clicks, which the sources file leaves out "
        "(`clicks`: `tables:` of export `analytics_cdc`, `load.tables.clicks`); "
        "the sources file includes sessions, which /c/analytics.yaml does not capture"
    )


def test_no_drift_when_the_config_captures_what_the_file_says() -> None:
    assert not drift(STREAM, "cdc", ["*"], [])
    assert not drift(STREAM, "cdc", [], ["*_old"])
    assert drift(STREAM, "cdc", [], ["clicks"]).extra == ["clicks"]
    assert not drift(STREAM, "cdc", ["pageviews", "visitors", "clicks", "gone"], ["gone"])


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
    assert _position(None) == (1, 1)


def test_the_mark_of_a_path_is_the_deepest_one_the_file_has() -> None:
    root, a = object(), object()
    assert _mark_of({(): root, ("a",): a}, ["a", "b", "c"]) is a
    assert _mark_of({(): root, ("a",): a}, ["x", "y"]) is root
    assert _mark_of({("a",): a}, ["x"]) is None and _mark_of({}, []) is None


def test_a_misspelt_key_of_the_defaults_is_met_with_the_setting_it_resembles(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "defaults:\n  datset: x\nsources:\n  a: {}\n")
    assert said == "F:5:3: unknown key `datset`; did you mean `bigquery_dataset`?"


def test_a_misspelt_placeholder_in_a_list_is_named_where_it_stands(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + 'defaults:\n  exclude:\n    - "x_{dsn}"\nsources:\n  a: {}\n')
    assert said.startswith("F:6:7: `{dsn}` is no placeholder")


def test_a_key_with_no_likeness_is_met_with_the_keys_that_exist(tmp_path: Path) -> None:
    keys = ", ".join(sorted(schema()["$defs"]["settings"]["properties"]))
    assert (
        refusal(tmp_path, HEAD + "sources:\n  a:\n    zzzzzzzz: x\n")
        == f"F:6:5: unknown key `zzzzzzzz`; the keys here are {keys}"
    )
    top = ", ".join(sorted(schema()["properties"]))
    assert (
        refusal(tmp_path, HEAD + "zzzzzzzz: x\nsources:\n  a: {}\n") == f"F:4:1: unknown key `zzzzzzzz`; the keys here are {top}"
    )


def test_a_key_is_met_with_the_setting_whose_last_word_it_is(tmp_path: Path) -> None:
    multi = [k for k in schema()["$defs"]["settings"]["properties"] if k.count("_") >= 2]
    assert multi != []
    key = multi[0]
    last = key.split("_", 1)[-1]
    assert refusal(tmp_path, HEAD + f"sources:\n  a:\n    {last}: x\n").endswith(f"did you mean `{key}`?")


def test_a_setting_of_the_wrong_kind_and_an_empty_one_are_told_apart(tmp_path: Path) -> None:
    assert (
        refusal(tmp_path, HEAD + "sources:\n  a:\n    gcs_bucket: [x]\n")
        == "F:6:17: `sources.a.gcs_bucket`: is list ['x'], expected string"
    )
    assert refusal(tmp_path, HEAD + 'sources:\n  a:\n    gcs_bucket: ""\n') == "F:6:17: `sources.a.gcs_bucket`: is empty"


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
    assert _mark_of({("a",): a, ("a", "b"): b}, ["a", "b", "c"]) is b


def test_a_file_that_is_not_yaml_is_refused_at_the_place_yaml_gave(tmp_path: Path) -> None:
    assert (
        refusal(tmp_path, HEAD + "sources:\n  a: [\n") == "F:6:1: not YAML: expected the node content, but found '<stream end>'"
    )


def test_a_file_whose_top_level_is_a_list_is_refused_as_such(tmp_path: Path) -> None:
    assert refusal(tmp_path, "- a\n- b\n").startswith("F:1:1: `(top)`: is list ['a', 'b'], expected object")


def test_a_setting_that_may_be_text_or_null_names_both_types(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "sources:\n  a:\n    schedule: [x]\n")
    assert said == "F:6:15: `sources.a.schedule`: is list ['x'], expected string or null"


def test_a_file_that_starts_with_the_letter_of_a_mark_is_read_whole(tmp_path: Path) -> None:
    assert "F:1:1: unknown key `Xxx`" in refusal(tmp_path, "Xxx: 1\n" + HEAD + "sources:\n  a: {}\n")


def test_the_config_folder_is_the_one_the_file_names(tmp_path: Path) -> None:
    assert read_sources_file(write(tmp_path, HEAD + "config_dir: confs\nsources:\n  a: {}\n")).config_dir == tmp_path / "confs"


def test_a_quote_left_open_is_refused_where_yaml_found_the_end(tmp_path: Path) -> None:
    assert refusal(tmp_path, HEAD + "sources:\n  a: 'x\n") == "F:6:1: not YAML: found unexpected end of stream"


def test_a_schema_error_of_a_kind_no_one_worded_is_told_as_the_validator_said_it() -> None:
    from types import SimpleNamespace

    assert _said(SimpleNamespace(validator="uniqueItems", message="['a', 'a'] has non-unique elements")) == (
        "['a', 'a'] has non-unique elements"
    )


def test_a_hash_after_a_letter_starts_no_comment() -> None:
    assert _code_part("a#  b") == "a#  b"
    assert _code_part("a: X#c") == "a: X#c"


def test_a_flag_is_what_comes_before_the_first_equals_of_a_long_option() -> None:
    assert _flag("--tls=disable") == "--tls" and _flag("--x=a=b") == "--x" and _flag("--tls") == "--tls"
    assert _flag("a=b") == "a=b" and _flag("-x=1") == "-x=1"


def test_a_misspelt_key_is_met_with_the_setting_an_alias_or_its_likeness_names() -> None:
    allowed = _keys_of(schema(), ["defaults"])
    assert _meant("tls_mode", allowed) == "tls" and _meant("state_db", allowed) == "state_database"
    assert _meant("tables", allowed) == "include" and _meant("from_variables", allowed) == "env_from_variables"
    assert _meant("zzzzzz", allowed) is None


def test_a_tab_in_the_indentation_is_found_after_blanks_and_only_there() -> None:
    f = Path("F")
    assert list(_pasted(f, "  \ta: 1\n")) == ["F:1:3: a tab in the indentation; YAML indents with spaces only"]
    assert list(_pasted(f, "X\ta\n")) == []


def test_a_byte_order_mark_is_pasted_text_anywhere_but_the_start_of_the_file() -> None:
    [found] = _pasted(Path("F"), "a: \ufeffb\n")
    assert found.startswith("F:1:4: ") and "U+FEFF" in found
    assert list(_pasted(Path("F"), "a: 1\n\ufeffb: 2\n"))[0].startswith("F:2:1: ")


def test_a_typographic_quote_is_told_in_full_and_each_line_has_its_own() -> None:
    found = list(_pasted(Path("F"), "a: \u201cx\u201d\nb: \u2018y\u2019\n"))
    assert found == [
        "F:1:4: `\u201c` is a typographic quote (copied from a messenger or a word processor); YAML quotes with a straight \" or '",
        "F:2:4: `\u2018` is a typographic quote (copied from a messenger or a word processor); YAML quotes with a straight \" or '",
    ]


def test_a_shell_line_is_quoted_up_to_sixty_characters() -> None:
    [found] = _pasted(Path("F"), "docker compose up -d " + "x" * 80 + "\n")
    quoted = found.split("`")[1]
    assert len(quoted) == 60 and quoted.startswith("docker compose up -d xxx")


def test_a_list_of_texts_names_each_placeholder_it_holds(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + 'defaults:\n  init_args: ["{a}", "ok"]\nsources:\n  s: {}\n')
    assert said.count("is no placeholder of this file") == 1
    twice = refusal(tmp_path, HEAD + 'defaults:\n  init_args: ["{a}", "{b}"]\nsources:\n  s: {}\n')
    assert twice.count("is no placeholder of this file") == 2


def test_a_key_written_twice_in_a_list_item_is_refused_naming_the_file(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "sources:\n  a:\n    include:\n      - x: 1\n        x: 2\n")
    assert said == "F:8:9: `x` is written twice in one mapping; YAML would keep only the last one silently; write it once"


def test_a_value_that_is_text_where_an_object_is_wanted_gets_no_list_hint(tmp_path: Path) -> None:
    assert refusal(tmp_path, HEAD + "defaults: x\nsources:\n  a: {}\n") == "F:4:11: `defaults`: is str 'x', expected object"


def test_a_key_that_is_a_collection_is_read_as_the_text_of_its_place() -> None:
    doc, _ = _composed(Path("F"), "? [a]\n: 1\n")
    [key] = list(doc)
    assert "line 1, column 3" in key


def test_a_yaml_error_with_no_place_names_only_the_file(monkeypatch: pytest.MonkeyPatch) -> None:
    def marked(*args: object, **kwargs: object) -> None:
        raise yaml.MarkedYAMLError(None, None, "what went wrong", None)

    monkeypatch.setattr("airflow_provider_rivet.sources.yaml.compose", marked)
    with pytest.raises(SourcesFileError, match="what went wrong") as caught:
        _composed(Path("F"), "x")
    assert str(caught.value) == "F: not YAML: what went wrong"


def test_a_yaml_error_that_is_no_marked_one_is_told_as_it_is(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise yaml.YAMLError("boom")

    monkeypatch.setattr("airflow_provider_rivet.sources.yaml.compose", broken)
    with pytest.raises(SourcesFileError, match="boom") as caught:
        _composed(Path("F"), "x")
    assert str(caught.value) == "F: not YAML: boom"


def test_a_file_that_cannot_be_read_names_why(tmp_path: Path) -> None:
    gone = tmp_path / "gone.yaml"
    with pytest.raises(SourcesFileError, match="cannot read") as caught:
        read_sources_file(gone)
    assert str(caught.value) == f"{gone}: cannot read the sources file: No such file or directory"


def test_a_file_that_is_not_utf8_names_the_byte(tmp_path: Path) -> None:
    path = tmp_path / "rivet_sources.yaml"
    path.write_bytes(b"version: 1\n\xff\xfe")
    with pytest.raises(SourcesFileError, match="not UTF-8") as caught:
        read_sources_file(path)
    assert str(caught.value) == f"{path}: not UTF-8 at byte 11; save the file as UTF-8"


def test_every_pasted_line_is_reported_one_to_a_line(tmp_path: Path) -> None:
    said = refusal(tmp_path, "version: 1\nstate_root: \u201c/x\u201d\nstate_connection: \u201cs\u201d\nsources:\n  a: {}\n")
    assert [line.split(": ")[0] for line in said.split("\n")] == ["F:2:13", "F:3:19"]


def test_every_schema_error_is_reported_one_to_a_line(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "sources:\n  a:\n    tls: off\n    datset: x\n")
    assert [line.split(": ")[0] for line in said.split("\n")] == ["F:6:10", "F:7:5"]


def test_every_source_error_is_reported_one_to_a_line(tmp_path: Path) -> None:
    taken = '    tls: disable\n    init_args: ["--tls=require"]\n'
    said = refusal(tmp_path, HEAD + f"sources:\n  a:\n{taken}  b:\n{taken}")
    assert [line.split(": ")[0] for line in said.split("\n")] == ["F:6:5", "F:9:5"]


def test_the_flags_a_source_sets_twice_are_listed_with_commas(tmp_path: Path) -> None:
    said = refusal(
        tmp_path,
        HEAD + 'sources:\n  a:\n    tls: disable\n    gcs_bucket: b\n    init_args: ["--tls=require", "--gcs-bucket=c"]\n',
    )
    assert said == "F:6:5: source `a`: init_args sets --gcs-bucket, --tls, which its settings already set; keep one"


def test_a_template_that_is_no_source_lists_the_sources_with_commas(tmp_path: Path) -> None:
    said = refusal(tmp_path, HEAD + "template: z\nsources:\n  a: {}\n  b: {}\n")
    assert said.endswith("template `z` is not a source of this file (a, b)")


def test_a_file_with_a_byte_order_mark_is_read(tmp_path: Path) -> None:
    path = tmp_path / "rivet_sources.yaml"
    path.write_bytes(("\ufeff" + HEAD + "sources:\n  a: {}\n").encode())
    spec = read_sources_file(path)
    assert spec.path == path and list(spec.sources) == ["a"] and spec.template_missing is None


def test_the_mode_and_an_absolute_config_folder_of_the_file_are_kept(tmp_path: Path) -> None:
    spec = read_sources_file(write(tmp_path, HEAD + "mode: batch\nconfig_dir: /etc/rivet\nsources:\n  a: {}\n"))
    assert spec.mode == "batch" and spec.config_dir == Path("/etc/rivet")
    assert read_sources_file(write(tmp_path, HEAD + "sources:\n  a: {}\n")).mode == "cdc"


def test_a_template_whose_config_is_readable_leaves_nothing_missing(tmp_path: Path) -> None:
    (tmp_path / "rivet").mkdir()
    (tmp_path / "rivet" / "a.yaml").write_text(TEMPLATE_CONFIG)
    spec = read_sources_file(write(tmp_path, HEAD + "template: a\nsources:\n  a: {}\n  b: {}\n"))
    assert spec.template_missing is None and spec.sources["b"].settings["gcs_bucket"] == "my-bucket"


def config_with(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "a.yaml"
    path.write_text(text)
    return path


def test_the_template_names_its_bucket_project_and_tls_mode(tmp_path: Path) -> None:
    assert template_settings(config_with(tmp_path, TEMPLATE_CONFIG)) == {
        "gcs_bucket": "my-bucket",
        "bigquery_project": "my-project",
        "tls": "disable",
    }


def test_a_template_that_names_two_buckets_is_refused_naming_both(tmp_path: Path) -> None:
    text = (
        TEMPLATE_CONFIG
        + "  - name: two\n    mode: cdc\n    tables: [c]\n    destination: {type: gcs, bucket: other, prefix: x/}\n"
    )
    path = config_with(tmp_path, text)
    with pytest.raises(SourcesFileError, match="more than one GCS bucket") as caught:
        template_settings(path)
    assert str(caught.value) == f"{path} writes to more than one GCS bucket (my-bucket, other): name `gcs_bucket` in `defaults`"


def test_only_a_gcs_destination_with_a_bucket_names_the_bucket(tmp_path: Path) -> None:
    extra = (
        "  - name: s3\n    mode: cdc\n    tables: [c]\n    destination: {type: s3, bucket: aws-bucket}\n"
        "  - name: none\n    mode: cdc\n    tables: [d]\n"
        "  - name: nobucket\n    mode: cdc\n    tables: [e]\n    destination: {type: gcs}\n"
    )
    assert template_settings(config_with(tmp_path, TEMPLATE_CONFIG + extra))["gcs_bucket"] == "my-bucket"


def test_a_project_counts_only_for_bigquery_and_only_in_a_mapping(tmp_path: Path) -> None:
    elsewhere = TEMPLATE_CONFIG.replace("target: bigquery", "target: clickhouse")
    assert "bigquery_project" not in template_settings(config_with(tmp_path, elsewhere))
    plain = TEMPLATE_CONFIG.replace(
        "load:\n  target: bigquery\n  project: my-project\n  dataset: rivet_shop\n", "load: bigquery\n"
    )
    assert "bigquery_project" not in template_settings(config_with(tmp_path, plain))


def test_a_source_that_is_no_mapping_or_a_tls_that_is_none_gives_no_tls_mode(tmp_path: Path) -> None:
    text = TEMPLATE_CONFIG.replace(
        "source:\n  type: mysql\n  url_env: RIVET_SOURCE_URL\n  tls: {mode: disable}\n", "source: just-text\n"
    )
    assert "tls" not in template_settings(config_with(tmp_path, text))
    text = TEMPLATE_CONFIG.replace("tls: {mode: disable}", "tls: require")
    assert "tls" not in template_settings(config_with(tmp_path, text))


def test_a_drift_is_told_with_the_commas_and_semicolons_of_its_list() -> None:
    found = Drift(extra=["a", "b"], missing=["m", "n"], places={"a": ["w1", "w2"], "b": ["w3"]})
    assert found.text(Path("/c/x.yaml")) == (
        "/c/x.yaml captures a, b, which the sources file leaves out (`a`: w1, w2; `b`: w3); "
        "the sources file includes m, n, which /c/x.yaml does not capture"
    )


def test_a_table_is_compared_by_its_last_name_and_a_schema_qualified_include_is_met() -> None:
    doc = {"exports": [{"name": "o", "table": "db.dbo.orders", "mode": "full"}]}
    assert not drift(doc, "batch", ["orders"], [])
    qualified = {"exports": [{"name": "o", "table": "dbo.orders", "mode": "full"}]}
    assert not drift(qualified, "batch", ["orders", "dbo.orders"], [])


def test_an_include_with_a_question_mark_is_no_literal_name() -> None:
    assert list(drift(STREAM, "cdc", ["page?iews", "sessions"], []).missing) == ["sessions"]


def test_an_include_the_exclude_takes_away_is_missing_from_nowhere() -> None:
    assert list(drift(STREAM, "cdc", ["pageviews", "visitors", "clicks", "sessions"], ["sessions"]).missing) == []


def test_a_glob_stars_run_across_a_new_line() -> None:
    assert glob_matches("a*", "a\nb") is True and glob_matches("a?c", "a\nc") is True
