"""Logic of the shared check helpers and of the discovery checks that the other check tests leave unpinned."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from airflow_provider_rivet.checks import base, discovery


def test_optional_returns_the_leaf_of_a_dotted_module() -> None:
    assert base.optional_modules("os.path") is os.path


def test_optional_skips_a_missing_module_and_takes_the_next() -> None:
    import json

    assert base.optional_modules("rivet_no_such_module_a", "json") is json


def test_optional_is_none_when_nothing_imports() -> None:
    assert base.optional_modules("rivet_no_such_module_a", "rivet_no_such_module_b") is None


def test_write_probe_makes_a_hidden_probe_file_and_removes_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    removed: list[str] = []
    real_unlink = os.unlink

    def record(p: str) -> None:
        removed.append(p)
        real_unlink(p)

    monkeypatch.setattr(base.os, "unlink", record)
    base.write_probe(tmp_path)
    assert [Path(p).parent for p in removed] == [tmp_path]
    assert Path(removed[0]).name.startswith(".rivet-airflow-probe-")
    assert not Path(removed[0]).exists()


def test_folder_probes_itself_when_it_exists(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[Path] = []
    monkeypatch.setattr(base, "write_probe", probed.append)
    check = base.folder("state", tmp_path)
    assert (check.name, check.status, probed) == ("state", base.PASS, [tmp_path])


def test_folder_probes_the_nearest_existing_parent_of_a_missing_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[Path] = []
    monkeypatch.setattr(base, "write_probe", probed.append)
    check = base.folder("state", tmp_path / "a" / "b")
    assert (check.status, probed) == (base.PASS, [tmp_path])
    assert not (tmp_path / "a").exists()


def test_folder_probes_the_path_itself_when_no_parent_exists(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[Path] = []
    monkeypatch.setattr(base, "write_probe", probed.append)
    with monkeypatch.context() as m:
        m.setattr(Path, "exists", lambda self: False)
        check = base.folder("state", tmp_path)
    assert (check.status, probed) == (base.PASS, [tmp_path])


def test_folder_that_cannot_be_written_fails_under_its_own_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_: Path) -> None:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(base, "write_probe", refuse)
    check = base.folder("state", tmp_path)
    assert (check.name, check.status) == ("state", base.FAIL)
    assert check.fix != ""


def test_a_must_exist_folder_that_is_missing_fails_without_a_probe(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probed: list[Path] = []
    monkeypatch.setattr(base, "write_probe", probed.append)
    check = base.folder("dags", tmp_path / "missing", must_exist=True)
    assert (check.name, check.status, probed) == ("dags", base.FAIL, [])


def test_not_writable_names_the_folder_itself_as_owner_when_no_parent_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as m:
        m.setattr(Path, "exists", lambda self: False)
        found, fix = base.not_writable(tmp_path, OSError(13, "denied"))
    assert f"{tmp_path} is owned by" in found
    assert fix != ""


def test_baseline_without_tables_is_a_named_warning_with_a_fix() -> None:
    check = discovery.baseline({"source_type": "mysql", "tables": []}, "/cfg/a.yaml")
    assert (check.name, check.status) == ("baseline", base.WARN)
    assert isinstance(check.fix, str) and len(check.fix) > 0


def test_baseline_reading_everything_in_one_select_is_a_named_pass() -> None:
    tables = [{"schema": "", "table": "t", "row_estimate": 5, "suggested_mode": "full"}]
    check = discovery.baseline({"source_type": "mysql", "tables": tables}, "/cfg/a.yaml")
    assert (check.name, check.status) == ("baseline", base.PASS)


def test_discovery_args_drop_a_leading_positional_before_any_flag() -> None:
    assert discovery.discovery_args(["stray", "--include", "a"]) == ["--include", "a"]


def test_discovery_args_of_nothing_is_empty() -> None:
    assert discovery.discovery_args([]) == []
