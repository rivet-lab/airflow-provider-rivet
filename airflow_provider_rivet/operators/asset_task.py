"""`RivetAssetOperator`: the task that tells Airflow a warehouse table has new data, after its load (and compaction) did it."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from .._compat import AirflowSkipException, BaseOperator
from .base import XCOM_KEY

CHANGED = ("loaded", "compacted")


def units_of(pulled: Any) -> list[Mapping[str, Any]]:
    """The units of the XCom payloads an upstream task pulled (one payload, a list of them, or none)."""
    payloads = [] if pulled is None else [pulled] if isinstance(pulled, dict) else list(pulled)
    return [u for p in payloads if isinstance(p, dict) for u in p.get("units") or [] if isinstance(u, dict)]


def landed_rows(units: Sequence[Mapping[str, Any]], table: str) -> int | None:
    """The rows `table` was loaded with, or None when no unit of it loaded or compacted new data.

    A unit counts when rivet says it loaded or compacted and did not say it moved no rows; a unit that reports no row
    count counts as one that moved some (and adds none to the total)."""
    mine = [u for u in units if u.get("status") in CHANGED and u.get("table") in (None, table) and u.get("rows") != 0]
    if not mine:
        return None
    return sum(u["rows"] for u in mine if u.get("status") == "loaded" and isinstance(u.get("rows"), int))


class RivetAssetOperator(BaseOperator):
    """Succeeds, and so updates its asset, only when the load or compaction before it put new data in the table.

    A load that found nothing new (`skipped`), a compaction with nothing to merge and a failed or refused upstream leave
    the asset as it was: the task is skipped, and an Airflow skip raises no asset event."""

    ui_color = "#e6f4ea"
    template_fields: Sequence[str] = ()

    def __init__(self, *, export: str | None, table: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.export = export
        self.table = table

    def execute(self, context: Any) -> dict[str, Any]:
        """Update the asset when an upstream task's units say the table changed, else skip."""
        ti = context["ti"]
        units = units_of(ti.xcom_pull(task_ids=sorted(self.upstream_task_ids), key=XCOM_KEY))
        rows = landed_rows(units, self.table)
        if rows is None:
            raise AirflowSkipException(f"`{self.table}` has no new data: nothing was loaded or compacted into it")
        extra = {"export": self.export, "table": self.table, "rows": rows}
        context["outlet_events"][self.outlets[0]].extra = extra
        self.log.info("asset %s updated: %s", getattr(self.outlets[0], "uri", self.outlets[0]), extra)
        return extra
