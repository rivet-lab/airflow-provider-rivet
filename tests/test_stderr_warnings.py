"""The WARN lines of rivet's stderr and the head window they are read from."""

from __future__ import annotations

from pathlib import Path

from airflow_provider_rivet import stderr


def test_only_warn_lines_are_read_each_text_once_in_order() -> None:
    lines = [
        "[2027-01-01T12:00:00Z WARN rivet::a] first",
        "[2027-01-01T12:00:00Z INFO rivet::a] not this",
        "[2027-01-01T12:00:01Z WARN rivet::b] second",
        "[2027-01-01T12:00:02Z WARN rivet::c] first",
        "WARN without a timestamp",
        '{"class": "x"}',
    ]
    assert stderr.warning_texts(lines) == ["first", "second"]


def test_the_head_window_drops_a_line_it_cut_and_keeps_a_whole_small_file(tmp_path: Path, monkeypatch: object) -> None:
    path = tmp_path / "e.log"
    path.write_text("a\nb\n")
    assert stderr.head_lines(path) == ["a", "b"]
    monkeypatch.setattr(stderr, "STDERR_TAIL", 9)  # type: ignore[attr-defined]
    path.write_text("aaa\nbbb\nccc\n")
    assert stderr.head_lines(path) == ["aaa", "bbb"]
    monkeypatch.setattr(stderr, "STDERR_TAIL", 5)  # type: ignore[attr-defined]
    path.write_text("aa\nb\n")
    assert stderr.head_lines(path) == ["aa", "b"]


def test_the_head_window_takes_one_byte_past_itself_and_reads_bad_bytes_as_replacements(
    tmp_path: Path, monkeypatch: object
) -> None:
    path = tmp_path / "e.log"
    monkeypatch.setattr(stderr, "STDERR_TAIL", 11)  # type: ignore[attr-defined]
    path.write_text("aaa\nbbb\nccc\nddd\n")
    assert stderr.head_lines(path) == ["aaa", "bbb"]
    path.write_bytes(b"a\xff\n")
    assert stderr.head_lines(path) == ["a\ufffd"]
    monkeypatch.setattr(stderr, "STDERR_TAIL", 10)  # type: ignore[attr-defined]
    path.write_text("aaa\nbbb\nccc\n")
    assert stderr.head_lines(path) == ["aaa", "bbb"]
