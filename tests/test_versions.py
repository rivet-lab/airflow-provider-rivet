"""A provider and a rivet-cli that do not fit are said at DAG parse time: the builders log the mismatch once, and the
quickstart and per-source DAG files refuse an older provider with the version to install, not an ImportError of a name."""

from __future__ import annotations

import ast
import importlib.metadata
import logging
import runpy
from pathlib import Path

import pytest

from airflow_provider_rivet import __version__, dags, versions

ROOT = Path(__file__).resolve().parents[1]
GUARDED = (ROOT / "quickstart" / "dags" / "rivet_quickstart.py", ROOT / "examples" / "rivet_cdc_per_source.py")


@pytest.mark.parametrize(
    ("text", "parts"),
    [("0.32.2", (0, 32, 2)), ("0.33.0rc1", (0, 33, 0)), (" 1.2.3.post4", (1, 2, 3)), ("0.32", None), ("dev", None)],
)
def test_a_version_is_read_by_its_leading_three_numbers(text: str, parts: tuple[int, int, int] | None) -> None:
    assert versions.version_tuple(text) == parts


def fake_rivet_cli(monkeypatch: pytest.MonkeyPatch, have: str | None) -> None:
    """Install `have` as rivet-cli's version (None: not installed), and forget what was warned."""
    monkeypatch.setattr(versions, "installed", lambda dist: have if dist == "rivet-cli" else __version__)
    monkeypatch.setattr(versions, "_warned", set())


def test_an_older_rivet_cli_is_a_mismatch_naming_both_versions_the_code_and_the_install(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_rivet_cli(monkeypatch, "0.30.1")
    text = versions.mismatch()
    assert text == (
        f"airflow-provider-rivet {__version__} needs rivet-cli>=0.32.2, and this Airflow has rivet-cli 0.30.1: each task "
        "is refused before rivet starts (RIVET_AIRFLOW_BINARY_TOO_OLD) unless its rivet_bin names a newer binary. pip "
        f"install 'airflow-provider-rivet=={__version__}' 'rivet-cli>=0.32.2' in the image every Airflow service runs "
        "(scheduler, DAG processor, workers)"
    )


@pytest.mark.parametrize("have", ["0.32.2", "0.33.0rc1", "1.0.0", None, "dev"])
def test_a_rivet_cli_that_fits_or_is_not_a_package_is_no_mismatch(monkeypatch: pytest.MonkeyPatch, have: str | None) -> None:
    fake_rivet_cli(monkeypatch, have)
    assert versions.mismatch() is None and versions.warn_mismatch() is None


def test_a_missing_distribution_reads_as_not_installed() -> None:
    assert versions.installed("airflow-provider-rivet-no-such-distribution") is None
    assert versions.installed("airflow-provider-rivet") == __version__


def test_building_a_dag_logs_the_mismatch_once_per_process(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake_rivet_cli(monkeypatch, "0.31.0")
    with caplog.at_level(logging.WARNING, logger=versions.log.name):
        dags._dag("first", [], {})
        dags._dag("second", [], {})
    said = [r.getMessage() for r in caplog.records if r.name == versions.log.name]
    assert len(said) == 1 and "this Airflow has rivet-cli 0.31.0" in said[0]


@pytest.mark.parametrize("dag_file", GUARDED, ids=lambda p: p.name)
def test_a_dag_file_refuses_an_older_provider_with_the_version_to_install(
    monkeypatch: pytest.MonkeyPatch, dag_file: Path
) -> None:
    monkeypatch.setattr(importlib.metadata, "version", lambda dist: "0.2.0")
    with pytest.raises(ImportError) as refused:
        runpy.run_path(str(dag_file))
    text = str(refused.value)
    assert f"{dag_file} needs airflow-provider-rivet>=0.4.0, and this Airflow has 0.2.0" in text
    assert "pip install 'airflow-provider-rivet>=0.4.0' in the image every Airflow service runs" in text


@pytest.mark.parametrize("dag_file", GUARDED, ids=lambda p: p.name)
def test_the_guard_asks_for_no_newer_provider_than_this_one(dag_file: Path) -> None:
    tree = ast.parse(dag_file.read_text())
    needs = next(
        ast.literal_eval(n.value)
        for n in tree.body
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "NEEDS_PROVIDER"
    )
    assert versions.version_tuple(needs) <= versions.version_tuple(__version__)
