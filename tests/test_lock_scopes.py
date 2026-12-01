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
from airflow_provider_rivet.source_key import source_identity

EXPORTS = [{"name": "orders", "tables": ["users", "items"]}, {"name": "clicks", "table": "events"}]
SOURCE = {"type": "postgres", "url_env": "SRC_URL"}


def scope_session(
    tmp_path: Path,
    command: str,
    export: str | None = None,
    table: str | None = None,
    source: dict | None = SOURCE,
    exports: list | None = None,
    env: dict | None = None,
) -> SimpleNamespace:
    config = tmp_path / "rivet.yaml"
    config.write_text("")
    (tmp_path / "state").mkdir(exist_ok=True)
    pf = {"exports": EXPORTS if exports is None else exports, "source": source}
    return SimpleNamespace(
        pf=SimpleNamespace(state_dir=tmp_path / "state", config=pf),
        req=SimpleNamespace(command=command, export=export, table=table, config=str(config), lock_wait=0, env=env or {}),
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
    assert len(paths) == 4 and paths != sorted(paths) and units != sorted(units)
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


def test_two_sources_that_differ_only_in_their_credentials_share_a_run_lock(tmp_path: Path) -> None:
    """Issue #152 review N3: rivet's lease is keyed by engine, host, port and database, so is the run lock."""
    one = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL})
    two = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL.replace("rivet:S3cretPw", "bob:Other")})
    assert holds(one, two)
    assert [p for p, _ in invocation._lock_paths(one)] == [p for p, _ in invocation._lock_paths(two)]


def test_a_url_and_a_url_env_that_name_one_database_share_a_run_lock(tmp_path: Path) -> None:
    named = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL})
    from_env = scope_session(
        tmp_path, "run", "orders", source={"type": "postgres", "url_env": "DB_URL"}, env={"DB_URL": "postgres://x:y@DB/shop"}
    )
    assert holds(named, from_env)


@pytest.mark.parametrize("other", ["postgresql://rivet:S3cretPw@db:5432/other", "postgresql://rivet:S3cretPw@db2:5432/shop"])
def test_a_source_of_another_database_or_host_does_not_share_a_run_lock(tmp_path: Path, other: str) -> None:
    one = scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": URL})
    assert not holds(one, scope_session(tmp_path, "run", "orders", source={"type": "postgres", "url": other}))


def test_sql_server_urls_of_one_database_property_share_a_run_lock_whatever_their_credentials(tmp_path: Path) -> None:
    """Issue #152 review F3: a `;password=` pair holding `@` took the host from its tail, and the pairs of the URL were dropped."""
    url = "sqlserver://h:1433;database=a;user=sa;password=p@secret"
    one = scope_session(tmp_path, "run", "orders", source={"type": "mssql", "url": url})
    same = scope_session(
        tmp_path, "run", "orders", source={"type": "mssql", "url": url.replace("sa;password=p@secret", "bob;password=q@other")}
    )
    other = scope_session(tmp_path, "run", "orders", source={"type": "mssql", "url": url.replace("database=a", "database=b")})
    assert holds(one, same)
    assert not holds(one, other)


@pytest.mark.parametrize(
    ("source", "env", "identity"),
    [
        ({"type": "postgres", "url": "postgresql://alice:pw1@DB:5432/Shop?sslmode=require#x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://bob:pw2@db/shop/"}, {}, "postgres://db:5432/shop"),
        ({"type": "mysql", "url": "mysql://u:p@ss@db/shop"}, {}, "mysql://db:3306/shop"),
        ({"type": "postgres", "url": "postgresql://rivet:p%40ss@w:rd/x#?@db:5432/shop?s=1"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p@a:1,b/shop"}, {}, "postgres://a:1,b:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p@db:/shop"}, {}, "postgres://db:5432/shop"),
        ({"type": "mssql", "url": "sqlserver://db:1433;database=shop;user=sa;password=pw"}, {}, "mssql://db:1433;database=shop"),
        ({"type": "mssql", "url": "sqlserver://h;user=sa;password=p@secret;database=shop"}, {}, "mssql://h:1433;database=shop"),
        ({"type": "mssql", "url": "sqlserver://h;user=sa;password=p@other;database=shop"}, {}, "mssql://h:1433;database=shop"),
        ({"type": "mssql", "url": "sqlserver://h:1433;databaseName=shop;password=p@x/y"}, {}, "mssql://h:1433;databasename=shop"),
        ({"type": "mssql", "url": "sqlserver://h;password=p@secret"}, {}, "mssql://h:1433"),
        (
            {"type": "mssql", "url": "sqlserver://h;password={p@secret;database=evil};database=shop"},
            {},
            "mssql://h:1433;database=shop",
        ),
        ({"type": "mssql", "url": "sqlserver://u:p@h:1433;password=x@y;database=s"}, {}, "mssql://h:1433;database=s"),
        (
            {"type": "mssql", "url": "sqlserver://h:1433;instanceName=i;database=s;user=sa"},
            {},
            "mssql://h:1433;database=s;instancename=i",
        ),
        (
            {"type": "mssql", "url": "sqlserver://h:1433;database=s;instanceName=i"},
            {},
            "mssql://h:1433;database=s;instancename=i",
        ),
        ({"type": "mssql", "url": "sqlserver://h:1433;database=a"}, {}, "mssql://h:1433;database=a"),
        ({"type": "mssql", "url": "sqlserver://h:1433;database=b"}, {}, "mssql://h:1433;database=b"),
        ({"type": "postgres", "url": "postgresql://alice@db/shop?password=x@y"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://bob@db/shop?password=x@y"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://alice@db/shop?sslpassword=k@z"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://bob@db/shop?sslpassword=k@z"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://alice@db/shop#frag@x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://bob@db/shop#frag@x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://db:5432/shop?options=svc:a@b"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p@db/shop/pwd=x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p@ss@db/shop?x=a@b"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p/w@x@h/db"}, {}, "postgres://h:5432/db"),
        ({"type": "postgres", "url": "postgresql://a:1,b:2/shop?options=svc:a@b"}, {}, "postgres://a:1,b:2/shop"),
        (
            {"type": "mssql", "url": "sqlserver://h:1433;InstanceName=i;DATABASE=s"},
            {},
            "mssql://h:1433;database=s;instancename=i",
        ),
        ({"type": "postgres", "url": "host=db dbname=shop user=u password=hunter2"}, {}, "postgres://db:5432/shop"),
        ({"type": "mssql", "url": "Server=db;Port=1444;Initial Catalog=shop;Pwd=x"}, {}, "mssql://db:1444/shop"),
        ({"type": "postgres", "url_env": "U"}, {"U": "postgres://x:y@db:5432/shop"}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "${U}"}, {"U": "postgres://x:y@db:5432/shop"}, "postgres://db:5432/shop"),
        ({"type": "postgres", "host": "DB", "database": "shop", "user": "u"}, {}, "postgres://db:5432/shop"),
        ({"type": "mysql", "host": "db", "port": 3307, "database": "shop"}, {}, "mysql://db:3307/shop"),
        ({"type": "postgres", "url_file": "/run/U"}, {}, "postgres:url_file=/run/u"),
        ({"type": "postgres", "url_env": "NOPE"}, {}, "postgres:url_env=nope"),
        ({"type": "postgres", "url_secret": "S", "url_env": "NOPE"}, {}, "postgres:url_env=nope,url_secret=s"),
        (None, {}, ":"),
        ({"type": "weird", "host": "h"}, {}, "weird://h:/"),
        ({"type": "weird", "url": "weird://u:p@h/db"}, {}, "weird://h:/db"),
        ({"type": "weird", "url": "host=h dbname=db password=x"}, {}, "weird://h:/db"),
        ({"type": "postgres", "url": "postgresql://user@db:5432/shop"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://db:5433/shop"}, {}, "postgres://db:5433/shop"),
        ({"type": "postgres", "url": "postgresql://db:5432/shop?next=http://x/y"}, {}, "postgres://db:5432/shop"),
        ({"type": "mongo", "url": "mongodb://u:pw@db:27017/shop?password=a://b"}, {}, "mongo://db:27017/shop"),
        ({"type": "postgres", "url": "postgresql://u@db/shop?password=x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u@db/other?password=x"}, {}, "postgres://db:5432/other"),
        ({"type": "postgres", "url": "postgresql://u:p;pwd=y@db/shop"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:a-password=z@db/shop"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://db/shop/pwd=x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://db/shop;password=x"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "host=h dbname=d password='x host=evil' port=1"}, {}, "postgres://h:1/d"),
        ({"type": "mssql", "url": "Server=db;Password={a;Host=evil};Initial Catalog=s"}, {}, "mssql://db:1433/s"),
        ({"type": "mssql", "url": 'Server=db;Pwd="a;Database=evil";Database=s'}, {}, "mssql://db:1433/s"),
        ({"type": "postgres", "url": "host=h db.password=a dbname=d"}, {}, "postgres://h:5432/d"),
        ({"type": "postgres", "url": "host=h dbname=d password='x'port=7"}, {}, "postgres://h:7/d"),
        ({"type": "mssql", "url": "server=db:1444;database=shop;password=p"}, {}, "mssql://db:1444/shop"),
        ({"type": "postgres", "url": "postgresql://db/shop?contact=a@b"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://u:p/ss@db/shop"}, {}, "postgres://db:5432/shop"),
        ({"type": "postgres", "url": "postgresql://db/shopX/"}, {}, "postgres://db:5432/shopx"),
        ({"type": "postgres", "url": "postgresql://db/a/b"}, {}, "postgres://db:5432/a/b"),
        ({"type": "postgres", "url": "postgresql://u:p@[::1]:5433/shop"}, {}, "postgres://[::1]:5433/shop"),
        ({"type": "postgres", "url": "postgresql://[::1]/shop"}, {}, "postgres://[::1]:5432/shop"),
        ({"type": "postgres", "url": "dbname=db password=x"}, {}, "postgres://:5432/db"),
        ({"type": "postgres", "url": "host=h password=x"}, {}, "postgres://h:5432/"),
    ],
)
def test_the_identity_of_a_source_holds_the_engine_host_port_and_database_and_no_credential(source, env, identity) -> None:
    assert source_identity(source, env) == identity


class _NamedOnly(dict):
    """An environment that refuses any lookup that is not by a name."""

    def get(self, key, default=None):
        """The value of a name, a failure for anything else."""
        if not isinstance(key, str):
            raise TypeError("the environment is read by name only")
        return super().get(key, default)


def test_a_source_that_names_no_url_env_reads_no_environment_variable() -> None:
    assert source_identity({"type": "postgres", "url_file": "/run/url"}, _NamedOnly()) == "postgres:url_file=/run/url"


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


@pytest.mark.parametrize("command", ["load", "compact"])
def test_a_table_load_that_names_no_export_and_the_whole_config_or_an_export_lock_the_same_file(
    tmp_path: Path, command: str
) -> None:
    """Issue #152 review N1: a table load without an export took a lock nothing else took."""
    sessions = [real_session(tmp_path, command, e, t) for e, t in ((None, None), ("orders", None), (None, "dbo.orders"))]
    whole, export, table = (invocation._lock_paths(s) for s in sessions)
    assert {p for p, _ in table} <= {p for p, _ in whole} and {p for p, _ in table} <= {p for p, _ in export}
    assert holds(sessions[0], sessions[2]) and holds(sessions[1], sessions[2]) and holds(sessions[2], sessions[0])
    assert [unit for _, unit in table] == ["table `dbo_orders` of `orders`"]


def test_a_table_load_that_names_no_export_takes_the_lock_of_every_export_that_holds_the_table(tmp_path: Path) -> None:
    exports = [{"name": "a", "tables": ["s.t"]}, {"name": "b", "table": "s_t"}, {"name": "c", "tables": ["other"]}]
    found = invocation._lock_paths(scope_session(tmp_path, "load", None, "s_t", exports=exports))
    assert [unit for _, unit in found] == ["table `s_t` of `a`", "table `s_t` of `b`"]
    assert len({p for p, _ in found}) == 2


def test_a_table_load_of_one_export_does_not_take_the_lock_of_another_export_that_holds_the_table(tmp_path: Path) -> None:
    exports = [{"name": "a", "tables": ["t"]}, {"name": "b", "tables": ["t"]}]
    one, other = (scope_session(tmp_path, "load", e, "t", exports=exports) for e in ("a", "b"))
    assert [unit for _, unit in invocation._lock_paths(one)] == ["table `t` of `a`"]
    assert not holds(one, other)


def test_a_table_no_export_holds_keeps_the_lock_it_always_took(tmp_path: Path) -> None:
    ((path, unit),) = invocation._lock_paths(scope_session(tmp_path, "load", None, "ghost"))
    assert path.parent.name == "table" and path.name == f"{invocation.hashed_name('', 'ghost')}.lock"
    assert unit == "table `ghost`"


def test_an_export_without_a_name_takes_no_lock_and_is_not_an_export_called_none(tmp_path: Path) -> None:
    exports = [{"tables": ["x"]}, {"name": None, "tables": ["y"]}, {"name": "orders", "tables": ["t"]}]
    found = invocation._lock_paths(scope_session(tmp_path, "load", exports=exports))
    assert [unit for _, unit in found if "None" in unit or "`x`" in unit or "`y`" in unit] == []
    assert len(found) == 2
    run = invocation._lock_paths(scope_session(tmp_path, "run", exports=exports))
    assert [unit for _, unit in run] == ["export `orders` of the config"]


QUERY_EXPORTS = [{"name": "events", "query": "select 1"}, {"name": "dbo.audit", "query": "select 2"}]


@pytest.mark.parametrize("command", ["load", "compact"])
@pytest.mark.parametrize(
    ("one", "other"),
    [
        ((None, None), (None, "events")),
        (("events", None), (None, "events")),
        (("events", None), ("events", "events")),
        ((None, None), ("events", "events")),
        ((None, "events"), ("events", "events")),
        ((None, None), (None, "dbo_audit")),
        (("dbo.audit", None), (None, "dbo_audit")),
    ],
)
def test_an_export_that_names_no_table_is_locked_by_the_table_rivet_loads_it_under(
    tmp_path: Path, command: str, one, other
) -> None:
    """Issue #152 review F2: rivet loads a `query:` export under the export's own name, which `--table` accepts."""
    first, second = (scope_session(tmp_path, command, e, t, exports=QUERY_EXPORTS) for e, t in (one, other))
    assert holds(first, second) and holds(second, first)


def test_a_query_export_and_a_table_of_another_name_do_not_exclude_each_other(tmp_path: Path) -> None:
    first = scope_session(tmp_path, "load", "events", None, exports=QUERY_EXPORTS)
    assert not holds(first, scope_session(tmp_path, "load", None, "clicks", exports=QUERY_EXPORTS))
    assert not holds(first, scope_session(tmp_path, "load", "dbo.audit", None, exports=QUERY_EXPORTS))


def test_keyed_name_is_the_readable_name_and_a_digest_of_the_name_and_the_keys() -> None:
    import hashlib

    name = invocation.keyed_name("A b" + "x" * 100, "p@ss", 7)
    readable, digest = name.rsplit("-", 1)
    assert readable == ("A_b" + "x" * 100)[:80]
    assert digest == hashlib.sha256(json.dumps(["A b" + "x" * 100, "p@ss", "7"]).encode()).hexdigest()[:12]
    assert invocation.keyed_name("a", "one") != invocation.keyed_name("a", "two")
    assert invocation.keyed_name("a", "one") != invocation.keyed_name("a", "one", "")
    assert invocation.keyed_name("orders", "S3cretPw").startswith("orders-")
