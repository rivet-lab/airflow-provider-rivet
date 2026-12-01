"""The locks of each scope overlap: a coarse scope (the whole config, an export) takes every lock of the finer scopes
inside it, so a load of one table and a load of the whole config that holds it never run side by side, and two configs
with one export name but different sources do not wait for each other (issue #152)."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from airflow_provider_rivet import invocation
from airflow_provider_rivet.invocation import Busy, Request

EXPORTS = [{"name": "orders", "tables": ["users", "items"]}, {"name": "clicks", "table": "events"}]
SOURCE = {"type": "postgres", "url_env": "SRC_URL"}


def scope_session(
    tmp_path: Path,
    command: str,
    export: str | None = None,
    table: str | None = None,
    source: dict | None = SOURCE,
    exports: list | None = None,
) -> SimpleNamespace:
    config = tmp_path / "rivet.yaml"
    config.write_text("")
    (tmp_path / "state").mkdir(exist_ok=True)
    pf = {"exports": EXPORTS if exports is None else exports, "source": source}
    return SimpleNamespace(
        pf=SimpleNamespace(state_dir=tmp_path / "state", config=pf),
        req=SimpleNamespace(command=command, export=export, table=table, config=str(config), lock_wait=0),
        emit=lambda record: None,
        stopped=None,
        lock_fds=(),
    )


def holds(s: SimpleNamespace, other: SimpleNamespace) -> bool:
    """True when `other` is Busy while `s` holds its locks."""
    with invocation._export_lock(s):
        try:
            with invocation._export_lock(other):
                return False
        except Busy:
            return True


@pytest.mark.parametrize(
    ("coarse", "fine"),
    [
        (("load", None, None), ("load", "orders", "users")),
        (("compact", None, None), ("compact", "orders", "items")),
        (("load", "orders", None), ("load", "orders", "users")),
        (("load", None, None), ("load", "clicks", "events")),
        (("load", "orders", None), ("load", "orders", None)),
    ],
)
def test_a_coarse_load_scope_and_a_finer_one_it_covers_exclude_each_other(tmp_path: Path, coarse, fine) -> None:
    """Issue #152: a whole-config load and a per-table load of the same table lose the race every time, in either order."""
    whole = scope_session(tmp_path, *coarse)
    table = scope_session(tmp_path, *fine)
    assert holds(whole, table)
    assert holds(table, whole)


def test_two_loads_of_different_tables_of_one_export_do_not_wait_for_each_other(tmp_path: Path) -> None:
    assert not holds(scope_session(tmp_path, "load", "orders", "users"), scope_session(tmp_path, "load", "orders", "items"))


def test_a_run_of_the_whole_config_and_a_run_of_its_export_exclude_each_other(tmp_path: Path) -> None:
    assert holds(scope_session(tmp_path, "run"), scope_session(tmp_path, "run", "orders"))


def test_run_locks_are_keyed_by_export_and_source(tmp_path: Path) -> None:
    """Issue #152: two configs with one export name and two sources do not serialise; the same source does."""
    other_source = {"type": "postgres", "url_env": "OTHER_URL"}
    assert not holds(scope_session(tmp_path, "run", "orders"), scope_session(tmp_path, "run", "orders", source=other_source))
    assert holds(scope_session(tmp_path, "run", "orders"), scope_session(tmp_path, "run", "orders"))


def test_the_locks_of_a_scope_are_taken_in_one_order_and_never_twice(tmp_path: Path) -> None:
    paths = [p for p, _ in invocation._lock_paths(scope_session(tmp_path, "load", None, None))]
    assert paths == sorted(paths) and len(paths) == len(set(paths))


def test_the_locks_are_ordered_by_the_text_of_their_path(tmp_path: Path) -> None:
    """An export named `table` puts `table.lock` and the `table/` folder where text order and path order disagree."""
    s = scope_session(tmp_path, "load", exports=[{"name": "table", "tables": ["t"]}, {"name": "zed", "tables": []}])
    found = invocation._lock_paths(s)
    paths, units = [p for p, _ in found], [u for _, u in found]
    assert len(paths) == 3 and paths != sorted(paths) and units != sorted(units)
    assert paths == sorted(paths, key=str)


def test_an_export_the_config_does_not_hold_takes_its_own_lock_and_no_table_lock(tmp_path: Path) -> None:
    paths = invocation._lock_paths(scope_session(tmp_path, "load", "ghost"))
    assert [unit for _, unit in paths] == ["export `ghost`"]


def test_a_source_is_keyed_by_its_content_whatever_the_order_of_its_keys(tmp_path: Path) -> None:
    reordered = dict(reversed(list(SOURCE.items())))
    assert holds(scope_session(tmp_path, "run", "orders"), scope_session(tmp_path, "run", "orders", source=reordered))


def test_a_source_with_a_value_json_cannot_write_is_still_keyed(tmp_path: Path) -> None:
    odd = {"type": "postgres", "url_env": Path("SRC_URL")}
    assert holds(scope_session(tmp_path, "run", "orders", source=odd), scope_session(tmp_path, "run", "orders", source=odd))


@pytest.mark.parametrize(("command", "folder"), [("run", "run"), ("load", "locks")])
def test_the_lock_of_a_config_without_exports_sits_in_its_scope_folder(tmp_path: Path, command: str, folder: str) -> None:
    """Only a run's locks live in the private `run` folder; a load's whole-config lock is beside the export locks."""
    ((path, unit),) = invocation._lock_paths(scope_session(tmp_path, command, exports=[]))
    assert unit == "the config" and path.parent.name == folder


URL = "postgresql://rivet:S3cretPw@db:5432/shop"
URL_PARTS = ("S3cretPw", "postgresql", "5432", "db_5432", "shop")


def test_a_run_lock_and_its_busy_text_carry_no_part_of_the_source_url(tmp_path: Path) -> None:
    """Issue #152 review B1: the lock file named the resolved source, so its password reached the Busy text and events."""
    source = {"type": "postgres", "url": URL}
    events: list[dict] = []
    held, waiting = (scope_session(tmp_path, "run", "orders", source=source) for _ in range(2))
    held.emit = waiting.emit = events.append
    with invocation._export_lock(held):
        with pytest.raises(Busy, match="stayed held for 0 s") as busy, invocation._export_lock(waiting):
            pass
    text = (str(busy.value) + json.dumps(events)).replace(str(tmp_path), "").lower()
    names = " ".join(p.name for p, _ in invocation._lock_paths(held)).lower()
    assert events and "orders" in text
    for part in URL_PARTS:
        assert part.lower() not in text and part.lower() not in names, part


def test_two_sources_that_differ_only_in_a_password_do_not_share_a_run_lock(tmp_path: Path) -> None:
    one = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL})
    two = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL.replace("S3cretPw", "Other")})
    assert not holds(one, two)


def real_session(tmp_path: Path, command: str, export: str | None, table: str | None) -> invocation._Session:
    config = tmp_path / "rivet.yaml"
    config.write_text("")
    (tmp_path / "state").mkdir(exist_ok=True)
    exports = [{"name": "orders", "tables": ["dbo.orders", "items"]}]
    pf = SimpleNamespace(
        state_dir=tmp_path / "state", state_kind="sqlite", config={"exports": exports, "source": SOURCE}, binary="rivet"
    )
    request = Request(
        command, str(config), {}, export=export, table=table, label=("dag", "run", "task", 1), log_keep=None, lock_wait=0
    )
    return invocation._Session(request, pf, lambda e: None, None)  # type: ignore[arg-type]


@pytest.mark.parametrize("command", ["load", "compact"])
def test_a_schema_qualified_table_load_and_the_whole_config_or_its_export_lock_the_same_file(
    tmp_path: Path, command: str
) -> None:
    """Issue #152 review B2: a table load folds `dbo.orders` to `dbo_orders`; the whole and export locks used the raw name."""
    sessions = [real_session(tmp_path, command, e, t) for e, t in ((None, None), ("orders", None), ("orders", "dbo.orders"))]
    whole, export, table = (invocation._lock_paths(s) for s in sessions)
    assert table[0][0] in {p for p, _ in whole} and table[0][0] in {p for p, _ in export}
    assert holds(sessions[0], sessions[2]) and holds(sessions[1], sessions[2]) and holds(sessions[2], sessions[0])


def test_keyed_name_is_the_readable_name_and_a_digest_of_the_name_and_the_secrets() -> None:
    import hashlib

    name = invocation.keyed_name("A b" + "x" * 100, "p@ss", 7)
    readable, digest = name.rsplit("-", 1)
    assert readable == ("A_b" + "x" * 100)[:80]
    assert digest == hashlib.sha256(json.dumps(["A b" + "x" * 100, "p@ss", "7"]).encode()).hexdigest()[:12]
    assert invocation.keyed_name("a", "one") != invocation.keyed_name("a", "two")
    assert invocation.keyed_name("a", "one") != invocation.keyed_name("a", "one", "")
    assert invocation.keyed_name("orders", "S3cretPw").startswith("orders-")
