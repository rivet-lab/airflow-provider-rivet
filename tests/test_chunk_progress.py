"""The progress of a first load: what the chunk checkpoint says, how a heartbeat words it, and the settings line of `init`."""

from __future__ import annotations

import json
import logging
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import Rig
from test_dags_from_file import dags_folder, parse

from airflow_provider_rivet import chunks
from airflow_provider_rivet.chunks import ChunkWatch, _rows, _span, chunk_text, counts, written
from airflow_provider_rivet.events import Event
from airflow_provider_rivet.invocation import session
from airflow_provider_rivet.operators import RivetRunOperator
from airflow_provider_rivet.operators.init_logic import settings_line
from airflow_provider_rivet.sources_origin import origins_of
from airflow_provider_rivet.tasklog import TaskLog


def checkpoint(done: int, total: int, rows: int = 100, failed: int = 0, status: str = "in_progress") -> dict[str, Any]:
    """A `rivet state chunks --json` answer of `total` chunks, `done` completed with `rows` each."""
    tasks = [{"chunk_index": i, "status": "completed", "rows_written": rows} for i in range(done)]
    tasks += [{"chunk_index": done + i, "status": "failed", "rows_written": None} for i in range(failed)]
    tasks += [{"chunk_index": done + failed + i, "status": "pending", "rows_written": None} for i in range(total - done - failed)]
    return {"export": "e", "run_id": "r", "status": status, "tasks": tasks}


def test_the_counts_are_those_of_a_run_in_progress_only() -> None:
    assert counts(checkpoint(2, 5, rows=1000, failed=1)) == {"done": 2, "failed": 1, "total": 5, "rows": 2000}
    assert counts(checkpoint(5, 5, status="completed")) is None
    assert counts(None) is None and counts([]) is None and counts({"status": "in_progress", "tasks": []}) is None
    assert counts({"status": "in_progress", "tasks": ["x"]}) is None
    odd = {"status": "in_progress", "tasks": [{"status": "completed", "rows_written": -5}, {"status": "completed"}]}
    assert counts(odd) == {"done": 2, "failed": 0, "total": 2, "rows": 0}


class Answers:
    """`subprocess.run` that answers each call with the next text, and records how it was called."""

    def __init__(self, *texts: str, code: int = 0) -> None:
        self.texts, self.code, self.calls = list(texts), code, []

    def __call__(self, argv: Any, **kwargs: Any) -> Any:
        self.calls.append((argv, kwargs))
        return SimpleNamespace(returncode=self.code, stdout=self.texts.pop(0))


def watch(monkeypatch: pytest.MonkeyPatch, answers: Answers) -> ChunkWatch:
    monkeypatch.setattr(chunks.subprocess, "run", answers)
    return ChunkWatch(["rivet", "state", "chunks"], {"A": "b"}, "/work")


def test_the_estimate_comes_from_the_chunks_done_since_the_first_sight(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = Answers(*(json.dumps(checkpoint(done, 10)) for done in (3, 3, 5, 10)))
    w = watch(monkeypatch, answers)
    assert w.beat(60.0) == {"done": 3, "failed": 0, "total": 10, "rows": 300}
    assert "eta" not in w.beat(120.0)
    assert w.beat(160.0)["eta"] == 250
    assert "eta" not in w.beat(200.0)
    argv, kwargs = answers.calls[0]
    assert argv == ["rivet", "state", "chunks"] and kwargs["env"] == {"A": "b"} and kwargs["cwd"] == "/work"
    assert kwargs["timeout"] == chunks.STATE_READ_TIMEOUT and kwargs["stdin"] == subprocess.DEVNULL


def test_no_checkpoint_in_progress_is_said_and_an_unreadable_state_is_not(monkeypatch: pytest.MonkeyPatch) -> None:
    assert watch(monkeypatch, Answers("null")).beat(60.0) == {"none": True}
    assert watch(monkeypatch, Answers(json.dumps(checkpoint(4, 4, status="completed")))).beat(60.0) == {"none": True}
    assert watch(monkeypatch, Answers("", code=0)).beat(60.0) is None
    assert watch(monkeypatch, Answers("{}", code=1)).beat(60.0) is None

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired("rivet", 20)

    monkeypatch.setattr(chunks.subprocess, "run", refuse)
    assert ChunkWatch(["rivet"], {}, "/").beat(60.0) is None


def test_a_heartbeat_words_the_chunks_and_says_once_that_there_are_none() -> None:
    step: dict[str, Any] = {}
    assert chunk_text(None, step) == "" and chunk_text("x", step) == ""
    done = {"done": 18, "failed": 0, "total": 30, "rows": 3_600_000, "eta": 420}
    text = chunk_text(done, step)
    assert all(part in text for part in ("18/30", "60% of chunks", "3.6M rows", "7 min", "estimated"))
    small = {"done": 1, "failed": 2, "total": 3, "rows": 950}
    text = chunk_text(small, step)
    assert all(part in text for part in ("1/3", "33% of chunks", "950 rows", "2 failed")) and "left" not in text
    assert chunk_text({"done": 1, "failed": 0, "total": 2, "rows": 12_000, "eta": 45}, step).endswith(
        "about 45 s left, estimated from the chunk rate so far"
    )
    assert "12K rows" in chunk_text({"done": 1, "failed": 0, "total": 2, "rows": 12_000}, step)
    assert chunk_text({"done": 1, "failed": 0, "total": 2, "rows": 1, "eta": 7500}, step).endswith(
        "about 2 h 5 min left, estimated from the chunk rate so far"
    )
    first = chunk_text({"none": True}, step)
    assert "no chunk progress" in first and "chunk_checkpoint: true" in first and chunk_text({"none": True}, step) == ""


def test_a_cdc_stream_is_not_told_to_set_chunk_checkpoint() -> None:
    cdc = chunk_text({"none": True}, {}, cdc=True)
    assert "no chunk progress" in cdc and "chunk_checkpoint" not in cdc


def test_the_task_log_carries_the_chunks_in_the_heartbeat() -> None:
    lines: list[tuple[int, str]] = []
    log = TaskLog("run", "orders", None, lambda level, text: lines.append((level, text)))
    log.record({"event": Event.START, "step": "run"})
    beat = {"event": Event.PROGRESS, "step": "run", "stderr_bytes": 0, "elapsed": 61.0, "idle": 4.0}
    log.record({**beat, "chunks": {"done": 1, "failed": 0, "total": 4, "rows": 5}})
    (shown,) = [t for lv, t in lines if lv == logging.INFO]
    assert shown.startswith("rivet run running for 1m 1s") and "chunks 1/4 (25% of chunks), 5 rows" in shown


def test_the_task_log_gives_the_checkpoint_tip_to_a_batch_run_only() -> None:
    shown: dict[str, str] = {}
    for command in ("run", "cdc_run"):
        lines: list[tuple[int, str]] = []
        log = TaskLog(command, "orders", None, lambda level, text, sink=lines: sink.append((level, text)))
        log.record({"event": Event.START, "step": "run"})
        log.record(
            {"event": Event.PROGRESS, "step": "run", "stderr_bytes": 0, "elapsed": 61.0, "idle": 4.0, "chunks": {"none": True}}
        )
        shown[command] = lines[-1][1]
    assert "chunk_checkpoint: true" in shown["run"] and "chunk_checkpoint" not in shown["cdc_run"]


def test_a_running_step_of_one_export_reads_its_chunk_checkpoint_into_the_heartbeat(
    rig: Rig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.scenario(run={"sleep": 1.5, "started": str(tmp_path / "started")})
    seen: list[ChunkWatch] = []

    def spy(argv: list[str], env: Any, cwd: str, files: Any = ()) -> ChunkWatch:
        seen.append(ChunkWatch(argv, env, cwd, files))
        seen[-1].read = lambda: checkpoint(1, 2)  # type: ignore[method-assign]
        return seen[-1]

    monkeypatch.setattr(session, "ChunkWatch", spy)
    payload, _ = rig.run(rig.operator(RivetRunOperator, export="users", progress_every=0.5))
    assert payload["decision"] == "success", payload
    argv = seen[0].argv
    assert argv[1:3] == ["state", "chunks"] and argv[argv.index("--export") + 1] == "users" and argv[-1] == "--json"
    assert argv[argv.index("--config") + 1].endswith(".yaml")
    assert seen[0].files_argv[1:3] == ["state", "files"] and seen[0].files_argv[-1] == "--json"
    assert rig.events(Event.PROGRESS)[0]["chunks"] == {"done": 1, "failed": 0, "total": 2, "rows": 100}


def test_the_settings_line_names_where_each_value_came_from() -> None:
    args = ["--gcs-bucket", "b", "--tls=require", "--bigquery-project", "p", "--clickhouse-password", "s3cret", "--schema"]
    origins = {"gcs_bucket": "template `shop` (its config)", "tls": "`defaults` of the sources file"}
    line = settings_line(args, origins)
    assert line is not None and "s3cret" not in line
    assert [part.split(" from ")[0].split(" takes ")[-1] for part in line.split("; ")] == [
        "tls `require`",
        "gcs_bucket `b`",
        "bigquery_project `p`",
    ]
    assert "from template `shop`" in line and "from `defaults`" in line and "from `init_args`" in line
    assert settings_line(["--clickhouse-password", "s3cret"], origins) is None and settings_line([], {}) is None


def test_the_origin_of_a_setting_is_its_own_entry_then_defaults_then_the_template() -> None:
    own = {"tls": "disable"}
    inherited = {"tls": "require", "gcs_bucket": "b", "bigquery_project": "p"}
    got = origins_of(own, {"bigquery_project": "q"}, inherited, "shop")
    assert got == {
        "tls": "the source's own entry",
        "bigquery_project": "`defaults` of the sources file",
        "gcs_bucket": "template `shop` (its config)",
    }
    assert origins_of(None, None, {}, None) == {}


def test_the_init_task_of_a_source_knows_where_its_settings_came_from(tmp_path: Path) -> None:
    folder = dags_folder(tmp_path, shop="a")
    dags = parse(folder)
    init = dags["rivet_billing_cdc"].get_task("init")
    assert init.init_origins and all(isinstance(k, str) and isinstance(v, str) for k, v in init.init_origins.items())


def listed(*parts: tuple[str, str, int]) -> list[dict[str, Any]]:
    """A `state files --json` list, newest first: (run_id, created_at, row_count) of each part."""
    return [{"run_id": r, "created_at": at, "row_count": n, "file_name": "f"} for r, at, n in parts]


def test_the_parts_written_are_those_of_the_newest_run_after_the_step_began() -> None:
    parts = listed(("r2", "2026-12-22T10:05", 30), ("r2", "2026-12-22T10:04", 20), ("r1", "2026-12-22T10:03", 99))
    assert written(parts, "2026-12-22T10:00") == {"parts": 2, "rows": 50, "at_least": False}
    assert written(parts, "2026-12-22T10:06") is None and written([], "") is None and written("x", "") is None
    assert written([*parts, "junk", {"created_at": 5}], "2026-12-22T10:04")["parts"] == 2
    long = [{"run_id": "r", "created_at": "2026-12-22T10:05", "row_count": 1}] * chunks.FILES_SEEN
    assert written(long, "")["at_least"] is True


def test_an_export_with_no_checkpoint_shows_the_parts_it_wrote(monkeypatch: pytest.MonkeyPatch) -> None:
    files = json.dumps(listed(("r", "9999-01-01T00:00", 250_000), ("r", "9999-01-01T00:00", 250_000)))
    monkeypatch.setattr(chunks.subprocess, "run", Answers("null", files))
    w = ChunkWatch(["c"], {}, "/", ["f"])
    got = w.beat(60.0)
    assert got == {"none": True, "written": {"parts": 2, "rows": 500_000, "at_least": False}}
    text = chunk_text(got, {})
    assert "2 parts" in text and "500K rows" in text and "no percent" in text and "chunk_checkpoint" not in text
    one = chunk_text({"none": True, "written": {"parts": 1, "rows": 5, "at_least": True}}, {})
    assert "at least" in one and "1 part," in one
    monkeypatch.setattr(chunks.subprocess, "run", Answers("null"))
    assert ChunkWatch(["c"], {}, "/").beat(60.0) == {"none": True}


def test_the_row_and_time_words_change_at_their_boundaries() -> None:
    assert [_rows(n) for n in (0, 999, 1000, 1500, 999_999, 1_000_000, 2_500_000)] == [
        "0 rows",
        "999 rows",
        "1K rows",
        "1K rows",
        "999K rows",
        "1.0M rows",
        "2.5M rows",
    ]
    assert [_span(n) for n in (0, 59, 60, 89, 3599, 3600, 7500)] == [
        "0 s",
        "59 s",
        "1 min",
        "1 min",
        "60 min",
        "1 h 0 min",
        "2 h 5 min",
    ]


def test_a_part_with_no_rows_or_a_negative_count_adds_none() -> None:
    parts = listed(("r", "2026-12-22T10:05", 0), ("r", "2026-12-22T10:04", -7), ("r", "2026-12-22T10:03", 4))
    assert written(parts, "")["rows"] == 4
    assert written([{"run_id": "r", "created_at": "2026-12-22T10:05", "row_count": None}], "")["rows"] == 0


def test_only_a_run_or_apply_step_of_one_export_with_a_known_config_is_watched() -> None:
    def make(export: str | None, config: str | None, cwd: str | None = "/w") -> Any:
        req = SimpleNamespace(export=export, env={"E": "1"}, cwd=cwd, config="/c/x.yaml")
        return SimpleNamespace(req=req, config_read=config, pf=SimpleNamespace(binary="/bin/rivet"))

    watch = session.Session._watch
    assert watch(make("orders", "/c/x.yaml"), "plan") is None and watch(make("orders", "/c/x.yaml"), "load") is None
    assert watch(make(None, "/c/x.yaml"), "run") is None and watch(make("", "/c/x.yaml"), "run") is None
    assert watch(make("orders", None), "run") is None
    for step in ("run", "apply"):
        w = watch(make("orders", "/cfg.yaml"), step)
        assert w.argv == ["/bin/rivet", "state", "chunks", "--config", "/cfg.yaml", "--export", "orders", "--json"]
        assert w.files_argv == [
            "/bin/rivet",
            "state",
            "files",
            "--config",
            "/cfg.yaml",
            "--export",
            "orders",
            "--last",
            str(chunks.FILES_SEEN),
            "--json",
        ]
        assert (w.env, w.cwd) == ({"E": "1"}, "/w")
    assert watch(make("orders", "/cfg.yaml", cwd=None), "run").cwd == "/c"


def test_a_part_with_no_creation_time_is_not_counted_and_the_first_sight_gives_no_estimate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert written([{"run_id": "r", "row_count": 5}], "2026") is None
    answers = Answers(json.dumps(checkpoint(3, 10)), json.dumps(checkpoint(5, 10)))
    w = watch(monkeypatch, answers)
    assert "eta" not in w.beat(60.0) and "eta" not in w.beat(60.0)
    assert answers.calls[0][1]["text"] is True


def test_the_percent_is_of_the_chunks_and_a_whole_part_count_has_no_at_least() -> None:
    assert "96% of chunks" in chunk_text({"done": 29, "failed": 0, "total": 30, "rows": 1}, {})
    seen = chunk_text({"none": True, "written": {"parts": 2, "rows": 5, "at_least": False}}, {})
    assert "checkpoint: 2 parts" in seen
    assert "progress: rivet records none for this export" in chunk_text({"none": True}, {}, cdc=True)


def test_a_session_has_no_config_read_until_one_is_asked_for(tmp_path: Path) -> None:
    from test_invocation_session import session as make_session

    assert make_session(tmp_path, state=False).config_read is None


def test_a_sources_file_says_which_layer_gave_each_setting(tmp_path: Path) -> None:
    from airflow_provider_rivet.sources import read_sources_file

    (tmp_path / "rivet").mkdir()
    (tmp_path / "rivet" / "shop.yaml").write_text(
        "source: {type: mysql, url_env: U}\nexports:\n  - name: s\n    mode: cdc\n    tables: [a]\n"
        "    destination: {type: gcs, bucket: bk}\n"
    )
    head = "version: 1\nstate_root: /s\nstate_connection: c\ntemplate: shop\n"
    path = tmp_path / "rivet_sources.yaml"
    path.write_text(head + "defaults:\n  tls: require\nsources:\n  shop:\n  b:\n    bigquery_dataset: d\n")
    origins = read_sources_file(path).sources["b"].origins
    assert (
        "defaults" in origins["tls"] and "own entry" in origins["bigquery_dataset"] and "template `shop`" in origins["gcs_bucket"]
    )


def test_the_boundaries_of_the_counts_the_estimate_and_the_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _rows(1_050_000) == "1.1M rows"
    one = {"status": "in_progress", "tasks": [{"status": "completed", "rows_written": 1}, {"status": "pending"}]}
    assert counts(one)["rows"] == 1
    answers = Answers(json.dumps(checkpoint(3, 10)), json.dumps(checkpoint(4, 10)), "null", "[]")
    w = watch(monkeypatch, answers)
    w.files_argv = ["files"]
    assert w.beat(60.0).get("eta") is None and w.beat(120.0)["eta"] == 360
    assert w.beat(180.0) == {"none": True}
    assert answers.calls[3][0] == ["files"] and answers.calls[0][1]["capture_output"] is True


def test_the_settings_line_names_init_args_for_a_flag_nobody_else_gave() -> None:
    line = settings_line(["--tls=require", "--gcs-bucket", "b"], {})
    assert line is not None and line.count("from `init_args`") == 2


def test_a_heartbeat_gives_the_checkpoint_the_seconds_the_step_ran(
    rig: Rig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.scenario(run={"sleep": 1.5, "started": str(tmp_path / "started")})
    elapsed: list[Any] = []

    def spy(argv: list[str], env: Any, cwd: str, files: Any = ()) -> ChunkWatch:
        w = ChunkWatch(argv, env, cwd, files)
        w.read = lambda argv=None: checkpoint(1, 2)  # type: ignore[method-assign]
        real = w.beat
        w.beat = lambda seconds: elapsed.append(seconds) or real(seconds)  # type: ignore[method-assign]
        return w

    monkeypatch.setattr(session, "ChunkWatch", spy)
    payload, _ = rig.run(rig.operator(RivetRunOperator, export="users", progress_every=0.5))
    assert payload["decision"] == "success" and elapsed and all(isinstance(e, float) and e > 0 for e in elapsed)


def test_a_watch_notes_its_start_in_utc() -> None:
    assert ChunkWatch(["c"], {}, "/").since.endswith("+00:00")


def test_a_value_with_an_equals_sign_is_shown_whole() -> None:
    line = settings_line(["--gcs-bucket=a=b"], {})
    assert line is not None and "`a=b`" in line


def test_a_done_chunk_with_no_rows_adds_none() -> None:
    doc = {
        "status": "in_progress",
        "tasks": [{"status": "completed", "rows_written": 0}, {"status": "completed", "rows_written": 3}],
    }
    assert counts(doc)["rows"] == 3
