"""The operators with no rivet command: the wave barrier, the refused config and the run watcher."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from .._compat import (
    AirflowFailException,
    BaseOperator,
)
from ..result import REFUSED, unstarted
from .base import XCOM_KEY


class RivetWaveBarrier(BaseOperator):
    """Does nothing: an ordering point between two waves, run when the wave before it has finished."""

    ui_color = "#f1f3f4"

    def execute(self, context: Any) -> None:
        """Nothing to run."""
        return None


class RivetConfigRefused(BaseOperator):
    """The one task of a source's DAG whose config could not be built into rivet tasks: it fails, naming the refusal, so
    the DAG is there to be seen and its run is red, and the other sources of the DAG file are built as they are."""

    ui_color = "#fce8e6"
    template_fields: Sequence[str] = ()

    def __init__(self, *, refusal: str, code: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.refusal = refusal
        self.code = code

    def execute(self, context: Any) -> None:
        """Publish the refusal as every refused task does, then fail without retry."""
        context["ti"].xcom_push(key=XCOM_KEY, value=unstarted("config", REFUSED, self.code))
        raise AirflowFailException(self.refusal)


class RivetRunWatcher(BaseOperator):
    """Fails when any task of the run failed, so the DAG run is failed whichever tasks are its leaves."""

    ui_color = "#f1f3f4"

    def execute(self, context: Any) -> None:
        """Runs only under `trigger_rule="one_failed"`; always fails."""
        raise AirflowFailException("a task of this DAG run failed; see the failed and upstream_failed tasks")
