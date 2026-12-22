"""`RivetDriftOperator`: the last task of a source's DAG, red when the config differs from the sources file's include and exclude."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .._compat import AirflowFailException, BaseOperator
from ..preflight import read_config
from ..sources import drift, skipped_by_init


class RivetDriftOperator(BaseOperator):
    """Fails after the run's tasks when the config captures a table the sources file leaves out, or lacks one it includes.

    The run loads what the config describes first: the data is not held back, and the red run says which tables the
    config does not match, so an `include` added after the first run is not ignored without a trace.
    """

    ui_color = "#fef7e0"
    template_fields: Sequence[str] = ("config", "include", "exclude")

    def __init__(
        self, *, config: str, mode: str, include: Sequence[str] = (), exclude: Sequence[str] = (), **kwargs: Any
    ) -> None:
        super().__init__(**kwargs)
        self.config = config
        self.mode = mode
        self.include = list(include)
        self.exclude = list(exclude)

    def execute(self, context: Any) -> None:
        """Compare the config with the include and exclude; fail, without a retry, naming where each table is written."""
        found = drift(
            read_config(self.config), self.mode, self.include, self.exclude, skipped_by_init(Path(self.config).read_text())
        )
        if found:
            raise AirflowFailException(
                f"{found.text(Path(self.config))}. This run loaded what the config describes. Edit the config at the places "
                "named, or give the sources file the tables the config captures, or set `drift: warn` to accept the "
                "difference. Do not move the config aside once the source has started: its checkpoint and state would be lost."
            )
