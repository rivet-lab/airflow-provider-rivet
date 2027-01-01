from __future__ import annotations

import types
from typing import Any

import pytest

from airflow_provider_rivet import checks
from airflow_provider_rivet.checks import FAIL, PASS, SKIP, WARN, Check

WAL = "SHOW wal_level"
ROLE = "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user"
FREE = "SELECT current_setting('max_replication_slots')::int - (SELECT count(*) FROM pg_replication_slots)"
SLOTS = "SELECT array_agg(slot_name) FROM pg_replication_slots"
SERVER = types.SimpleNamespace(
    host="pg-host", port=6543, schema="admin", login="repl_user", password="pw", conn_type="postgres", extra_dejson={}
)


class Db:
    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers, self.closed, self.asked, self.last = answers, False, [], None

    def cursor(self) -> Db:
        return self

    def __enter__(self) -> Db:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def execute(self, sql: str) -> None:
        self.asked.append(sql)
        self.last = self.answers.get(sql)

    def fetchone(self) -> Any:
        return self.last

    def close(self) -> None:
        self.closed = True


def run(answers: dict[str, Any], slot: str | None = None) -> tuple[list[Check], Db]:
    db = Db(answers)
    return checks.postgres_source(SERVER, slot, connect=lambda _: db), db


def good(**over: Any) -> dict[str, Any]:
    return {WAL: ("logical",), ROLE: (True,), FREE: (2,), SLOTS: (None,)} | over


def statuses(found: list[Check]) -> list[str]:
    return [c.status for c in found]


def test_three_checks_come_back_in_a_fixed_order_with_their_names() -> None:
    found, _ = run(good())
    assert [c.name for c in found] == ["postgres wal_level", "postgres replication role", "postgres replication slots"]
    assert statuses(found) == [PASS, PASS, PASS]


def test_every_probe_query_is_asked_and_the_connection_is_closed() -> None:
    _, db = run(good())
    assert db.asked == [WAL, ROLE, FREE, SLOTS] and db.closed is True


def test_the_connection_is_closed_when_a_probe_raises() -> None:
    class Boom(Db):
        def cursor(self) -> Db:
            raise RuntimeError("boom")

    db = Boom({})
    with pytest.raises(RuntimeError):
        checks.postgres_source(SERVER, connect=lambda _: db)
    assert db.closed is True


def test_a_failed_connect_is_a_single_fail_named_postgres_cdc_naming_the_host() -> None:
    def refuse(_: Any) -> Any:
        raise OSError("down")

    found = checks.postgres_source(SERVER, connect=refuse)
    assert [(c.name, c.status) for c in found] == [("postgres cdc", FAIL)]
    assert "pg-host" in found[0].detail and "OSError" in found[0].detail


def test_connect_receives_the_source_itself() -> None:
    seen: list[Any] = []
    checks.postgres_source(SERVER, connect=lambda c: seen.append(c) or Db(good()))
    assert seen == [SERVER]


@pytest.mark.parametrize(("wal", "status"), [("logical", PASS), ("replica", FAIL), ("minimal", FAIL), (None, FAIL)])
def test_wal_level_passes_only_for_logical(wal: str | None, status: str) -> None:
    found, _ = run(good(**{WAL: (wal,)}))
    assert found[0].status == status
    assert statuses(found[1:]) == [PASS, PASS]


@pytest.mark.parametrize(("role", "status"), [(True, PASS), (False, FAIL), (None, FAIL)])
def test_the_replication_role_passes_only_when_it_may_replicate(role: bool | None, status: str) -> None:
    found, _ = run(good(**{ROLE: (role,)}))
    assert found[1].status == status
    assert [found[0].status, found[2].status] == [PASS, PASS]


def test_a_failing_role_names_the_login_in_its_fix() -> None:
    found, _ = run(good(**{ROLE: (False,)}))
    assert "repl_user" in found[1].fix


@pytest.mark.parametrize(("free", "status"), [(5, PASS), (1, PASS), (0, FAIL), (-1, FAIL), (None, FAIL)])
def test_a_free_slot_is_needed_when_the_stream_has_none(free: int | None, status: str) -> None:
    found, _ = run(good(**{FREE: None if free is None else (free,)}))
    assert found[2].status == status
    assert statuses(found[:2]) == [PASS, PASS]


def test_the_free_slot_count_is_reported() -> None:
    found, _ = run(good(**{FREE: (7,)}))
    assert "7" in found[2].detail


def test_an_existing_slot_of_the_stream_passes_even_with_no_free_slot() -> None:
    found, _ = run(good(**{FREE: (0,), SLOTS: (["other", "mine"],)}), slot="mine")
    assert found[2].status == PASS and "mine" in found[2].detail


def test_a_slot_the_server_lacks_falls_back_to_the_free_count() -> None:
    assert run(good(**{FREE: (0,), SLOTS: (["other"],)}), slot="mine")[0][2].status == FAIL
    assert run(good(**{FREE: (1,), SLOTS: (["other"],)}), slot="mine")[0][2].status == PASS


def test_no_slot_in_the_config_matches_no_server_slot() -> None:
    found, _ = run(good(**{FREE: (0,), SLOTS: (["other"],)}), slot=None)
    assert found[2].status == FAIL


def test_a_server_with_no_slot_list_does_not_crash() -> None:
    found, _ = run(good(**{SLOTS: None}), slot="mine")
    assert found[2].status == PASS
    found, _ = run(good(**{SLOTS: (None,)}), slot="mine")
    assert found[2].status == PASS


def test_the_slot_is_matched_by_membership_not_by_substring() -> None:
    found, _ = run(good(**{FREE: (0,), SLOTS: (["mine_2"],)}), slot="mine")
    assert found[2].status == FAIL


def test_the_slot_param_defaults_to_none_and_connect_to_the_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    used: list[Any] = []
    monkeypatch.setattr(checks.base, "optional_modules", lambda *names: used.append(names) or None)
    found = checks.postgres_source(SERVER)
    assert used == [("psycopg2",)]
    assert [(c.name, c.status) for c in found] == [("postgres cdc", SKIP)]
    assert isinstance(found[0].detail, str) and found[0].detail
    assert "SHOW wal_level" in found[0].fix


def test_a_replication_role_and_one_without_are_described_differently() -> None:
    yes = run(good())[0][1]
    no = run(good(**{ROLE: (False,)}))[0][1]
    assert yes.detail != no.detail and "REPLICATION" in no.detail


def test_a_full_server_carries_a_fix_for_the_slots_check() -> None:
    found, _ = run(good(**{FREE: (0,)}))
    assert isinstance(found[2].fix, str) and "max_replication_slots" in found[2].fix


def test_the_driver_connects_with_a_postgresql_url_of_the_source(monkeypatch: pytest.MonkeyPatch) -> None:
    urls: list[str] = []
    db = Db(good())
    fake = types.SimpleNamespace(connect=lambda url: urls.append(url) or db)
    monkeypatch.setattr(checks.base, "optional_modules", lambda *names: fake)
    source = types.SimpleNamespace(**(vars(SERVER) | {"conn_type": "mysql"}))
    found = checks.postgres_source(source, "mine")
    assert len(urls) == 1 and urls[0].startswith("postgresql://") and "pg-host:6543" in urls[0]
    assert statuses(found) == [PASS, PASS, PASS] and db.closed is True


def test_a_driver_connect_error_is_a_fail_not_a_skip(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(url: str) -> Any:
        raise OSError("down")

    monkeypatch.setattr(checks.base, "optional_modules", lambda *names: types.SimpleNamespace(connect=refuse))
    monkeypatch.setattr(checks.base, "sleep", lambda s: None)
    found = checks.postgres_source(SERVER)
    assert [(c.name, c.status) for c in found] == [("postgres cdc", FAIL)]


PUBS = "SELECT array_agg(pubname) FROM pg_publication"
CREATE = "SELECT rolsuper OR has_database_privilege(current_user, current_database(), 'CREATE') FROM pg_roles WHERE rolname = current_user"
FOREIGN = (
    "SELECT array_agg(t) FROM unnest(ARRAY['public.orders', 'it''s']::text[]) t WHERE to_regclass(t) IS NOT NULL "
    "AND NOT pg_has_role(current_user, (SELECT relowner FROM pg_class WHERE oid = to_regclass(t)), 'USAGE')"
)


def publication(answers: dict[str, Any], slot: str | None = "s1", tables: tuple[str, ...] = ("public.orders", "it's")) -> Check:
    db = Db(good(**answers))
    found = checks.postgres_source(SERVER, slot, connect=lambda _: db, publication=True, tables=tables)
    assert found[:3] == checks.postgres_source(SERVER, slot, connect=lambda _: Db(good(**answers)))
    return found[3]


def test_no_publication_check_is_made_without_the_flag() -> None:
    found, db = run(good(), slot="s1")
    assert len(found) == 3 and PUBS not in db.asked and CREATE not in db.asked


def test_an_existing_slot_keeps_its_plugin_and_no_publication_is_asked_for() -> None:
    check = publication({SLOTS: (["s1"],)})
    assert (check.name, check.status) == ("postgres publication", PASS) and "keeps its plugin" in check.detail


def test_a_publication_of_the_slots_name_is_enough() -> None:
    check = publication({PUBS: (["s1"],)})
    assert (check.name, check.status) == ("postgres publication", PASS) and "`s1` exists" in check.detail


def test_a_role_that_may_create_and_owns_the_tables_passes() -> None:
    check = publication({CREATE: (True,), FOREIGN: (None,)})
    assert (check.name, check.status) == ("postgres publication", PASS) and "may create" in check.detail


def test_a_role_without_create_fails_with_the_publication_to_make() -> None:
    check = publication({CREATE: (False,)})
    assert (check.name, check.status) == ("postgres publication", FAIL) and "no CREATE on the database" in check.detail
    assert "the slot is named" not in check.detail and check.detail.endswith("on the database")
    assert "CREATE PUBLICATION s1 FOR TABLE ONLY public.orders, it's;" in check.fix
    assert "GRANT CREATE ON DATABASE <db> TO repl_user" in check.fix


def test_a_role_that_does_not_own_a_table_fails_naming_it() -> None:
    check = publication({CREATE: (True,), FOREIGN: (["public.orders"],)})
    assert check.status == FAIL and "does not own public.orders" in check.detail


def test_before_the_slot_has_a_name_the_same_gap_is_a_warning() -> None:
    check = publication({CREATE: (False,)}, slot=None, tables=())
    assert check.status == WARN and "`<slot>`" in check.detail and "the slot is named when the config exists" in check.detail
    assert "CREATE PUBLICATION <slot> FOR TABLE ONLY <tables>;" in check.fix


def test_with_no_tables_named_only_create_is_asked() -> None:
    db = Db(good(**{CREATE: (True,)}))
    found = checks.postgres_source(SERVER, "s1", connect=lambda _: db, publication=True)
    assert found[3].status == PASS and len(db.asked) == 6 and not any("to_regclass" in q for q in db.asked)
