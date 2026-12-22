"""The descriptors of the locks one task holds; `locks.export_lock` fills them and every step passes them to rivet."""

from __future__ import annotations


class LockSet:
    """The file descriptors of the locks `export_lock` holds."""

    def __init__(self) -> None:
        self.fds: tuple[int, ...] = ()
