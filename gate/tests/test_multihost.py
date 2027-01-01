"""The multi-host leg's SQLite cell: every extract of the run refused before rivet started, nothing else accepted."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from gate import multihost
from gate.multihost import SQLITE_MULTI_HOST, TABLES, MultiHost, cdc_prefix, without_checkpoint

FIXTURES = Path(__file__).parent / "fixtures"


def judge(state: str, tasks: dict[str, str], codes: dict[str, str | None]) -> list[str]:
    stand = SimpleNamespace(
        tasks=lambda dag, run_id: {t: {"state": s} for t, s in tasks.items()},
        xcom=lambda dag, run_id, task: {"preflight_refusal": codes.get(task)},
    )
    leg = MultiHost.__new__(MultiHost)
    leg.stand = stand
    return leg.sqlite_refused(state, "run")


def test_a_run_whose_extracts_were_all_refused_passes() -> None:
    tasks = {"apply.a": "failed", "apply.b": "failed", "watcher": "failed"}
    assert judge("failed", tasks, {"apply.a": SQLITE_MULTI_HOST, "apply.b": SQLITE_MULTI_HOST}) == []


@pytest.mark.parametrize(
    ("state", "tasks", "codes"),
    [
        ("success", {"apply.a": "success"}, {}),  # rivet ran on SQLite state across hosts
        ("failed", {"apply.a": "failed", "apply.b": "success"}, {"apply.a": SQLITE_MULTI_HOST}),  # one ran
        ("failed", {"apply.a": "failed"}, {"apply.a": "RIVET_AIRFLOW_STATE_DIR_MISSING"}),  # refused for another reason
        ("failed", {"apply.a": "failed"}, {"apply.a": None}),  # rivet started and failed
    ],
)
def test_anything_but_the_refusal_of_every_extract_fails(state: str, tasks: dict, codes: dict) -> None:
    assert judge(state, tasks, codes)


def test_the_cdc_tables_are_looked_up_under_the_prefix_init_wrote() -> None:
    # Mutant: the prefix hard-coded as `cdc/` (0.32.2 writes the stream under `rivet/cdc/`): the baseline never found.
    leg = MultiHost.__new__(MultiHost)
    leg.cdc_prefix = cdc_prefix((FIXTURES / "init_mysql_cdc.yaml").read_text())
    asked: list[str] = []
    leg.files = lambda p, under: asked.append(under) or set()
    leg._new_snapshots(None, 1)
    assert asked == [f"rivet/cdc/{t}/snapshot" for t in TABLES]


def test_the_checkpoint_of_the_stream_is_dropped_and_nothing_else() -> None:
    text = (FIXTURES / "init_mysql_cdc.yaml").read_text()
    out = without_checkpoint(text)
    assert "      checkpoint:" not in out and out.count("chunk_checkpoint: true") == text.count("chunk_checkpoint: true") == 2
    assert len(out.splitlines()) == len(text.splitlines()) - 1


@pytest.mark.parametrize("text", ["a: 1\n", "cdc:\n  checkpoint: a\n  checkpoint: b\n"])
def test_a_config_with_no_or_two_checkpoints_is_refused(text: str) -> None:
    with pytest.raises(ValueError):
        without_checkpoint(text)


def killing(counts: list[int], monkeypatch) -> tuple[list[tuple[str, str]], list[dict]]:
    """`paused_then_killed` on a host whose paused-apply kill finds `counts` processes poll by poll."""
    monkeypatch.setattr(multihost.time, "sleep", lambda s: None)
    routes: list[tuple[str, str]] = []
    leg = MultiHost.__new__(MultiHost)
    leg.stand = SimpleNamespace(route=lambda queue, host: routes.append((queue, host)))
    leg.v = multihost.Verdicts("3.3.2")
    polls = iter(counts)
    leg.kill_paused = lambda host: next(polls, 0)
    leg.paused_then_killed("multihost/retry", "a", "b")
    return routes, leg.v.rows


def test_the_apply_is_waited_for_as_a_process_not_as_the_first_pause(monkeypatch) -> None:
    routes, rows = killing([0, 0, 1], monkeypatch)
    assert [r["status"] for r in rows] == ["PASS", "PASS"] and routes == [("gate_b", "b")]


@pytest.mark.parametrize(("counts", "failed"), [([], {"paused-on-a", "killed-on-a"}), ([2], {"killed-on-a"})])
def test_no_paused_apply_or_two_of_them_fail_the_cells(monkeypatch, counts: list[int], failed: set[str]) -> None:
    monkeypatch.setattr(multihost, "PAUSE_WITHIN", 0.01 if not counts else 300)
    _, rows = killing(counts, monkeypatch)
    assert {r["cell"].rsplit("/", 1)[1] for r in rows if r["status"] == "FAIL"} == failed


def test_a_task_that_never_started_has_no_hosts_instead_of_ending_the_leg() -> None:
    def tries(dag: str, run_id: str, task: str) -> list[dict]:
        if task == "apply.never":
            raise multihost.urllib.error.HTTPError("http://x", 404, "Not Found", {}, None)  # type: ignore[arg-type]
        return [{"hostname": "w-a.example", "try_number": 1}]

    leg = MultiHost.__new__(MultiHost)
    leg.stand = SimpleNamespace(tries=tries)
    assert leg.hostnames("d", "r", ["apply.ok", "apply.never"]) == {"apply.ok": ["w-a.example"], "apply.never": []}


def test_a_server_error_is_still_raised() -> None:
    def tries(dag: str, run_id: str, task: str) -> list[dict]:
        raise multihost.urllib.error.HTTPError("http://x", 500, "Server Error", {}, None)  # type: ignore[arg-type]

    leg = MultiHost.__new__(MultiHost)
    leg.stand = SimpleNamespace(tries=tries)
    with pytest.raises(multihost.urllib.error.HTTPError, match="500"):
        leg.hostnames("d", "r", ["apply.x"])
