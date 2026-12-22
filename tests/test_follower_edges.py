"""The stderr follower and the heartbeat records, driven in the calling thread (a thread's code is not traced to its tests)."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Any

import pytest

from airflow_provider_rivet import stderr
from airflow_provider_rivet.events import Event
from airflow_provider_rivet.stderr import Follower
from tests.test_invocation_session import session


class Waits:
    """A stop event that answers each `wait` from a list, then says stop."""

    def __init__(self, *answers: bool) -> None:
        self.answers = list(answers)
        self.asked: list[float] = []

    def wait(self, timeout: float) -> bool:
        self.asked.append(timeout)
        return self.answers.pop(0) if self.answers else True


def follower(path: Path, lines: list[str] | None = None, beats: list[Any] | None = None, every: float | None = None) -> Follower:
    return Follower(
        path,
        lines.append if lines is not None else None,
        (lambda *b: beats.append(b)) if beats is not None else None,
        every,
    )


def test_a_follower_starts_empty_beats_each_second_and_runs_its_own_daemon_thread(tmp_path: Path) -> None:
    f = follower(tmp_path / "err.log")
    assert (f.offset, f.partial, f.size, f.poll) == (0, b"", 0, 1.0)
    assert f.thread.name == "rivet-stderr-err.log" and f.thread.daemon is True and f.stop.is_set() is False


def test_a_drain_reads_only_what_the_file_gained_and_decodes_what_is_not_text(tmp_path: Path) -> None:
    path = tmp_path / "err.log"
    path.write_bytes(b"one\r\ntwo\n\xff bad\npart")
    lines: list[str] = []
    f = follower(path, lines)
    f._drain()
    assert lines == ["one", "two", "\ufffd bad"] and f.partial == b"part" and f.offset == len(b"one\r\ntwo\n\xff bad\npart")
    f._drain()
    assert lines == ["one", "two", "\ufffd bad"]
    with open(path, "ab") as out:
        out.write(b"ial\nmore")
    f._drain()
    assert lines[-1] == "partial" and f.partial == b"more"
    f._drain(final=True)
    assert lines[-1] == "more" and f.partial == b""


def test_a_drain_reads_no_further_than_the_size_it_saw(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "err.log"
    path.write_bytes(b"a\nb\nc\n")
    real = os.stat

    def short(p: Any, *args: Any, **kwargs: Any) -> Any:
        found = real(p, *args, **kwargs)
        return os.stat_result((*found[:6], 3, *found[7:])) if str(p) == str(path) else found

    monkeypatch.setattr(os, "stat", short)
    lines: list[str] = []
    f = follower(path, lines)
    f._drain()
    assert lines == ["a"] and f.partial == b"b" and f.offset == 3


def test_the_time_the_file_grew_moves_only_when_it_grows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "err.log"
    path.write_bytes(b"abc")
    f = follower(path, beats=[])
    f.grew = 0.0
    clock = iter([10.0, 20.0, 30.0])
    monkeypatch.setattr(stderr.time, "monotonic", lambda: next(clock))
    f._drain()
    assert (f.size, f.grew) == (3, 10.0)
    f._drain()
    assert (f.size, f.grew) == (3, 10.0)
    path.write_bytes(b"abcd")
    f._drain()
    assert (f.size, f.grew) == (4, 20.0)


def test_a_drain_of_a_missing_file_changes_nothing(tmp_path: Path) -> None:
    lines: list[str] = []
    f = follower(tmp_path / "never.log", lines)
    f._drain(final=True)
    assert lines == [] and f.size == 0


def test_the_follower_drains_each_poll_and_beats_only_when_a_beat_is_due(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "err.log"
    path.write_bytes(b"xy\n")
    lines: list[str] = []
    beats: list[Any] = []
    f = follower(path, lines, beats, every=10.0)
    f.poll, f.started, f.grew, f.beat = 0.25, 100.0, 107.0, 100.0
    f.stop = Waits(False, False, False)  # type: ignore[assignment]
    clock = iter([105.0, 111.0, 112.0, 113.0])
    monkeypatch.setattr(stderr.time, "monotonic", lambda: next(clock))
    f._run()
    assert f.stop.asked == [0.25] * 4 and lines == ["xy"]
    assert beats == [(11.0, 3, 6.0)] and f.beat == 111.0


def test_without_a_beat_callback_or_an_interval_nothing_beats(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "err.log"
    path.write_bytes(b"x\n")
    monkeypatch.setattr(stderr.time, "monotonic", lambda: 1000.0)
    beats: list[Any] = []
    quiet = follower(path, [], beats=None, every=1.0)
    quiet.stop = Waits(False)  # type: ignore[assignment]
    quiet._run()
    never = follower(path, [], beats, every=None)
    never.stop = Waits(False)  # type: ignore[assignment]
    never._run()
    assert beats == []


def test_a_session_s_heartbeat_record_carries_the_step_time_size_idle_time_and_where_to_follow(tmp_path: Path) -> None:
    s = session(tmp_path)
    seen: list[dict[str, Any]] = []
    s.emit = seen.append  # type: ignore[assignment]
    s.req.stream_stderr = True
    s.req.progress_every = 5.0
    f = s._follow("load", tmp_path / "load.stderr.log")
    assert f.on_line is not None and f.every == 5.0 and f.path == tmp_path / "load.stderr.log"
    f.on_line("hello")
    f.on_beat(12.5, 2048, 3.5)  # type: ignore[misc]
    assert seen == [
        {"event": Event.STDERR, "step": "load", "line": "hello"},
        {
            "event": Event.PROGRESS,
            "step": "load",
            "elapsed": 12.5,
            "stderr_bytes": 2048,
            "idle": 3.5,
            "stderr_path": str(tmp_path / "load.stderr.log"),
        },
    ]
    s.req.stream_stderr = False
    assert s._follow("load", tmp_path / "x.log").on_line is None
    assert isinstance(threading.current_thread(), threading.Thread)
