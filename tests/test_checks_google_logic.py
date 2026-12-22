"""Logic of the Google checks: which calls are made with which arguments, which status comes out."""

from __future__ import annotations

import re
import types
from typing import Any

import pytest

from airflow_provider_rivet.checks import FAIL, PASS, SKIP, WARN, google

TIMEOUT = google.GOOGLE_TIMEOUT


def names(host: str, text: str) -> bool:
    return re.search(rf"(?<![A-Za-z]){re.escape(host)}(?![A-Za-z])", text) is not None


def error(name: str, **attrs: Any) -> Exception:
    return type(name, (Exception,), attrs)("boom")


class Handle:
    def __init__(self, location: str = "US") -> None:
        self.location, self.blobs = location, []

    def blob(self, name: str) -> Any:
        record = types.SimpleNamespace(name=name, calls=[])
        self.blobs.append(record)
        record.upload_from_string = lambda data, **kw: record.calls.append(("upload", data, kw))
        record.delete = lambda **kw: record.calls.append(("delete", kw))
        return record


class Storage:
    def __init__(self, handle: Handle | None = None, fail_on: str | None = None, exc: Exception | None = None) -> None:
        self.handle, self.calls, self.fail_on, self.exc = handle, [], fail_on, exc

    def lookup_bucket(self, *args: Any, **kw: Any) -> Handle | None:
        self.calls.append(("lookup", args, kw))
        if self.fail_on == "lookup":
            raise self.exc
        return self.handle

    def list_blobs(self, *args: Any, **kw: Any) -> list:
        self.calls.append(("list", args, kw))
        if self.fail_on == "list":
            raise self.exc
        return []


class BigQuery:
    def __init__(self, location: str = "US", fail_on: str | None = None, exc: Exception | None = None) -> None:
        self.location, self.fail_on, self.exc, self.calls, self.results = location, fail_on, exc, [], []

    def get_dataset(self, *args: Any, **kw: Any) -> Any:
        self.calls.append(("get_dataset", args, kw))
        if self.fail_on == "get":
            raise self.exc
        return types.SimpleNamespace(location=self.location)

    def query(self, *args: Any, **kw: Any) -> Any:
        self.calls.append(("query", args, kw))
        if self.fail_on == "query":
            raise self.exc
        return types.SimpleNamespace(result=lambda **rkw: self.results.append(rkw))


class Libs:
    def __init__(self, key_error: Exception | None = None, project: str | None = "own") -> None:
        self.made, self.read, self.asked, self.key_error, self.project = [], [], [], key_error, project
        self.auth = types.SimpleNamespace(load_credentials_from_file=self.load)
        self.lib = types.SimpleNamespace(Client=lambda *a, **kw: self.made.append((a, kw)) or "client")

    def load(self, path: str, scopes: list[str]) -> Any:
        self.read.append((path, scopes))
        if self.key_error:
            raise self.key_error
        return "creds", self.project

    def module(self, name: str) -> Any:
        self.asked.append(name)
        return self.auth if name == "google.auth" else self.lib


def install(monkeypatch: pytest.MonkeyPatch, libs: Libs | None) -> None:
    monkeypatch.setattr(google.base, "optional_modules", libs.module if libs else lambda *_: None)


def test_default_credentials_without_project_make_a_bare_client(monkeypatch: pytest.MonkeyPatch) -> None:
    libs = Libs()
    install(monkeypatch, libs)
    assert google._google_client("google.cloud.storage", None) == "client"
    assert libs.made == [((), {})] and libs.asked == ["google.cloud.storage"] and libs.read == []


def test_default_credentials_with_project_pass_that_project(monkeypatch: pytest.MonkeyPatch) -> None:
    libs = Libs()
    install(monkeypatch, libs)
    google._google_client("google.cloud.bigquery", "", "proj")
    assert libs.made == [((), {"project": "proj"})]


def test_a_key_file_project_falls_back_to_the_files_own_and_explicit_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    libs = Libs()
    install(monkeypatch, libs)
    google._google_client("google.cloud.bigquery", "/k.json")
    google._google_client("google.cloud.bigquery", "/k.json", "proj")
    assert libs.made == [((), {"credentials": "creds", "project": "own"}), ((), {"credentials": "creds", "project": "proj"})]
    assert libs.read == [("/k.json", [google.GCP_SCOPE])] * 2


def test_a_missing_library_gives_no_client_and_reads_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, None)
    assert google._google_client("google.cloud.storage", "/k.json") is None


@pytest.mark.parametrize("name", ["Forbidden", "Unauthorized", "Unauthenticated", "PermissionDenied", "PermissionError"])
def test_denied_by_exception_name(name: str) -> None:
    assert google._denied(error(name)) is True


@pytest.mark.parametrize("code", [401, 403])
def test_denied_by_http_code(code: int) -> None:
    assert google._denied(error("Other", code=code)) is True


@pytest.mark.parametrize("code", [400, 402, 404, 500, None, "403"])
def test_other_codes_and_names_are_not_denied(code: Any) -> None:
    assert google._denied(error("Other", code=code)) is False
    assert google._denied(error("Other", CODE=403)) is False
    assert google._denied(error("Other")) is False


def test_credentials_failed_names_the_check_the_source_and_the_error() -> None:
    found = google._credentials_failed("the name", "/k.json", ValueError("bad"))
    assert (found.name, found.status) == ("the name", FAIL)
    assert "/k.json" in found.detail and "ValueError" in found.detail and "bad" in found.detail
    default = google._credentials_failed("n", None, ValueError("bad"))
    assert "None" not in default.detail and "/k.json" not in default.detail and default.fix


def test_gcs_without_the_library_is_a_named_skip_with_a_fix(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, None)
    (found,), location = google.gcs("bk", "p/")
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", SKIP, None)
    assert isinstance(found.detail, str) and found.detail and "bk" in found.fix


def test_gcs_unreadable_key_is_a_failure_named_for_the_check(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, Libs(key_error=ValueError("bad key")))
    (found,), location = google.gcs("bk", "p/", key_file="/k.json")
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", FAIL, None)
    assert "/k.json" in found.detail and "bad key" in found.detail


def test_gcs_looks_the_bucket_up_by_name_with_the_timeout_and_no_retry() -> None:
    client = Storage(Handle())
    google.gcs("bk", "p/", client=client)
    assert client.calls[0] == ("lookup", ("bk",), {"timeout": TIMEOUT, "retry": None})


def test_gcs_unreadable_bucket_is_a_named_failure_without_location() -> None:
    client = Storage(Handle(), fail_on="lookup", exc=error("Boom"))
    (found,), location = google.gcs("bk", "p/", client=client)
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", FAIL, None)
    assert "Boom" in found.detail and names("storage.googleapis.com", found.fix)


def test_gcs_refusal_on_lookup_keeps_the_role_and_other_errors_name_the_host() -> None:
    (denied,), _ = google.gcs("bk", "", client=Storage(fail_on="lookup", exc=error("Forbidden")))
    (down,), _ = google.gcs("bk", "", client=Storage(fail_on="lookup", exc=error("Down")))
    assert not names("storage.googleapis.com", denied.fix) and names("storage.googleapis.com", down.fix)


def test_gcs_missing_bucket_is_a_named_failure_with_a_fix() -> None:
    (found,), location = google.gcs("bk", "p/", client=Storage(None))
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", FAIL, None)
    assert isinstance(found.detail, str) and found.detail and "bk" in found.fix


def test_gcs_writes_an_empty_unique_object_under_the_prefix_then_lists_then_deletes() -> None:
    handle, client = Handle("EU"), Storage()
    client.handle = handle
    google.gcs("bk", "rivet/x/", client=client)
    google.gcs("bk", "rivet/x/", client=client)
    first, second = handle.blobs
    assert first.name.startswith("rivet/x/") and len(first.name) > len("rivet/x/") and first.name != second.name
    assert first.calls == [("upload", b"", {"timeout": TIMEOUT}), ("delete", {"timeout": TIMEOUT})]
    assert client.calls[1] == ("list", ("bk",), {"prefix": "rivet/x/", "max_results": 1, "timeout": TIMEOUT})


def test_gcs_success_names_the_check_and_returns_the_location() -> None:
    (found,), location = google.gcs("bk", "p/", client=Storage(Handle("EU")))
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", PASS, "EU")
    assert isinstance(found.detail, str) and "EU" in found.detail


@pytest.mark.parametrize("step", ["list", "upload"])
def test_gcs_write_or_list_failure_keeps_the_location_and_names_the_check(step: str) -> None:
    handle = Handle("EU")
    if step == "upload":
        handle.blob = lambda name: types.SimpleNamespace(
            upload_from_string=lambda *a, **kw: (_ for _ in ()).throw(error("Down")), delete=lambda **kw: None
        )
        client = Storage(handle)
    else:
        client = Storage(handle, fail_on="list", exc=error("Down"))
    (found,), location = google.gcs("bk", "p/", client=client)
    assert (found.name, found.status, location) == ("gcs gs://bk/p/", FAIL, "EU")
    assert "Down" in found.detail and names("storage.googleapis.com", found.fix)


def test_gcs_delete_failure_is_a_failure_and_a_refusal_keeps_the_role() -> None:
    handle = Handle("EU")
    original = handle.blob

    def blob(name: str) -> Any:
        record = original(name)
        record.delete = lambda **kw: (_ for _ in ()).throw(error("Forbidden"))
        return record

    handle.blob = blob
    (found,), location = google.gcs("bk", "p/", client=Storage(handle))
    assert found.status == FAIL and location == "EU" and not names("storage.googleapis.com", found.fix)
    assert "Forbidden" in found.detail


def test_bigquery_without_the_library_is_a_named_skip_with_a_fix(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, None)
    (found,) = google.bigquery("pr", "ds", None)
    assert (found.name, found.status) == ("bigquery pr.ds", SKIP)
    assert isinstance(found.detail, str) and found.detail and "pr" in found.fix and "ds" in found.fix


def test_bigquery_unreadable_key_is_a_named_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    install(monkeypatch, Libs(key_error=ValueError("bad key")))
    (found,) = google.bigquery("pr", "ds", None, key_file="/k.json")
    assert (found.name, found.status) == ("bigquery pr.ds", FAIL)
    assert "/k.json" in found.detail and "ValueError" in found.detail and "bad key" in found.detail


def test_bigquery_builds_its_client_for_the_project_from_the_key_file(monkeypatch: pytest.MonkeyPatch) -> None:
    libs = Libs()
    install(monkeypatch, libs)
    google.bigquery("pr", "ds", None, key_file="/k.json")
    assert libs.made == [((), {"credentials": "creds", "project": "pr"})]


def test_bigquery_reads_the_dataset_by_reference_with_the_timeout_and_no_retry() -> None:
    client = BigQuery()
    google.bigquery("pr", "ds", None, client=client)
    assert client.calls[0] == ("get_dataset", ("pr.ds",), {"timeout": TIMEOUT, "retry": None})


def test_bigquery_missing_dataset_is_a_named_failure_with_its_own_text() -> None:
    (found,) = google.bigquery("pr", "ds", None, client=BigQuery(fail_on="get", exc=error("NotFound")))
    assert (found.name, found.status) == ("bigquery pr.ds", FAIL)
    assert "NotFound" not in found.detail and not names("bigquery.googleapis.com", found.fix) and "pr:ds" in found.fix


def test_bigquery_other_read_errors_show_the_error_and_route_by_refusal() -> None:
    (down,) = google.bigquery("pr", "ds", None, client=BigQuery(fail_on="get", exc=error("Down")))
    (denied,) = google.bigquery("pr", "ds", None, client=BigQuery(fail_on="get", exc=error("Forbidden")))
    assert (down.name, down.status) == ("bigquery pr.ds", FAIL) and "Down" in down.detail
    assert names("bigquery.googleapis.com", down.fix) and not names("bigquery.googleapis.com", denied.fix)
    assert "Forbidden" in denied.detail and "does not exist" not in denied.detail


def test_bigquery_success_is_a_single_named_pass_with_the_location() -> None:
    (found,) = google.bigquery("pr", "ds", "US", client=BigQuery("US"))
    assert (found.name, found.status) == ("bigquery pr.ds", PASS)
    assert isinstance(found.detail, str) and "US" in found.detail


def test_bigquery_creates_and_drops_a_uniquely_named_twelve_hex_table_with_timeouts() -> None:
    client = BigQuery()
    google.bigquery("pr", "ds", None, client=client)
    google.bigquery("pr", "ds", None, client=client)
    first, second = [c for c in client.calls if c[0] == "query"]
    pattern = r"CREATE TABLE `pr\.ds\._rivet_airflow_preflight_([0-9a-f]{12})` \(id INT64\); DROP TABLE `pr\.ds\._rivet_airflow_preflight_\1`;"
    assert re.fullmatch(pattern, first[1][0]) and first[1][0] != second[1][0]
    assert first[2] == {"timeout": TIMEOUT, "retry": None}
    assert client.results == [{"timeout": TIMEOUT}] * 2


def test_bigquery_location_mismatch_is_a_named_warning_after_the_pass_with_a_fix() -> None:
    found = google.bigquery("pr", "ds", "EU", client=BigQuery("US"))
    assert [c.status for c in found] == [PASS, WARN]
    assert found[1].name == "bigquery pr.ds location"
    assert "US" in found[1].detail and "EU" in found[1].detail and found[1].fix


def test_bigquery_query_failure_is_a_named_failure_after_any_warning() -> None:
    found = google.bigquery("pr", "ds", "EU", client=BigQuery("US", fail_on="query", exc=error("Down")))
    assert [c.status for c in found] == [WARN, FAIL]
    assert found[1].name == "bigquery pr.ds" and "Down" in found[1].detail
    assert names("bigquery.googleapis.com", found[1].fix)


def test_bigquery_query_refusal_keeps_the_roles_not_the_network_advice() -> None:
    (found,) = google.bigquery("pr", "ds", None, client=BigQuery(fail_on="query", exc=error("Forbidden")))
    assert found.status == FAIL and "Forbidden" in found.detail and not names("bigquery.googleapis.com", found.fix)
