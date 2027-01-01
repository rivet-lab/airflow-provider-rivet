"""rivet's stderr file, read in one place: the tail a step classifies, and the lines and heartbeats of a running step."""

from __future__ import annotations

import os
import re
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

STDERR_TAIL = 1 << 20  # bytes from the end of the file; rivet's error is the last thing it writes
JSON_ERRORS = (ValueError, RecursionError)  # a value nested past the parser's depth is not JSON either


def lines_of(text: str) -> list[str]:
    """The lines of rivet's stderr, cut at "\\n" only, a trailing "\\r" dropped (`str.splitlines` also cuts at U+2028)."""
    pieces = text.split("\n")
    if pieces and pieces[-1] == "":
        pieces.pop()
    return [piece.removesuffix("\r") for piece in pieces]


def tail_lines(path: Path) -> tuple[list[str], bool]:
    """The whole lines of the last STDERR_TAIL bytes, and whether a line cut by the window was lost with no whole one."""
    with open(path, "rb") as handle:
        size = handle.seek(0, os.SEEK_END)
        start = max(0, size - STDERR_TAIL)
        handle.seek(max(0, start - 1))
        data = handle.read()
    if start == 0:
        return lines_of(data.decode(errors="replace")), False
    cut = data[:1] != b"\n"
    body = data[1:]
    if cut:
        newline = body.find(b"\n")
        body = body[newline + 1 :] if newline >= 0 else b""
    return lines_of(body.decode(errors="replace")), cut and not body.strip()


WARN_LINE = re.compile(r"^\[\S+ WARN [^\]]*\] (.+)$")


def head_lines(path: Path) -> list[str]:
    """The whole lines of the first STDERR_TAIL bytes: where rivet says what it made of the config."""
    with open(path, "rb") as handle:
        data = handle.read(STDERR_TAIL + 1)
    lines = lines_of(data.decode(errors="replace"))
    return lines[:-1] if len(data) > STDERR_TAIL and lines else lines


def warning_texts(lines: list[str]) -> list[str]:
    """The text of each WARN line rivet logged, once each, in the order it came."""
    found = (m.group(1) for m in map(WARN_LINE.match, lines) if m)
    return list(dict.fromkeys(found))


class Follower:
    """Follows rivet's stderr file while the process runs: new lines to `on_line`, and `on_beat(elapsed, size, idle)`."""

    def __init__(
        self,
        path: Path,
        on_line: Callable[[str], None] | None,
        on_beat: Callable[[float, int, float], None] | None,
        every: float | None,
        poll: float = 1.0,
    ) -> None:
        self.path, self.on_line, self.on_beat, self.every, self.poll = path, on_line, on_beat, every, poll
        self.offset, self.partial, self.size = 0, b"", 0
        self.started = self.grew = self.beat = time.monotonic()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name=f"rivet-stderr-{path.name}", daemon=True)

    def __enter__(self) -> Follower:
        if self.on_line or (self.on_beat and self.every):
            self.thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        if self.thread.is_alive():
            self.stop.set()
            self.thread.join()
        self._drain(final=True)

    def _run(self) -> None:
        """Drain the file every `poll` seconds and beat every `every`, until the step ends."""
        while not self.stop.wait(self.poll):  # pragma: no mutate - a loop that never starts hangs the thread tests
            self._drain()
            now = time.monotonic()
            if self.on_beat and self.every and now - self.beat >= self.every:
                self.beat = now
                self.on_beat(now - self.started, self.size, now - self.grew)

    def _drain(self, final: bool = False) -> None:
        """Note what the file gained; pass each whole line, and on the `final` drain the unfinished one too."""
        try:
            size = os.stat(self.path).st_size
        except OSError:
            return
        if size > self.size:
            self.size, self.grew = size, time.monotonic()
        if not self.on_line:
            return
        with open(self.path, "rb") as handle:
            handle.seek(self.offset)
            data = handle.read()
        self.offset += len(data)
        *whole, self.partial = (self.partial + data).split(b"\n")
        if final and self.partial:
            whole, self.partial = [*whole, self.partial], b""
        for line in whole:
            self.on_line(line.removesuffix(b"\r").decode(errors="replace"))
