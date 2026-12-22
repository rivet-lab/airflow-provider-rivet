"""dev/behaviour_diff.py: two commits snapshotted on the same inputs, secrets and clock values kept out of the diff."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def diff():
    spec = importlib.util.spec_from_file_location("behaviour_diff", ROOT / "dev" / "behaviour_diff.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_behaviour_snapshot_script_of_dev_is_run(diff) -> None:
    names = [p.name for p in diff.snapshot_scripts()]
    assert names == sorted(names) and {
        "behaviour_snapshot.py",
        "behaviour_snapshot_init.py",
        "behaviour_snapshot_operators.py",
        "behaviour_snapshot_preflight.py",
    } <= set(names)


def test_a_secret_named_variable_never_reaches_the_snapshot_text(diff) -> None:
    environ = {"RIVET_STATE_PASSWORD": "hunter2-secret", "API_TOKEN": "tok-12345", "PATH": "/usr/bin", "SHORT_KEY": "ab"}
    text = diff.redact("url=hunter2-secret token=tok-12345 path=/usr/bin ab", environ)
    assert text.count("<secret>") == 2
    assert "hunter2" not in text and "tok-1" not in text and "/usr/bin" in text


def test_the_environment_of_a_snapshot_holds_no_variable_of_the_caller(
    diff, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("RIVET_CLICKHOUSE_PASSWORD", "x-secret-value")
    monkeypatch.setenv("PATH", "/usr/bin")
    env = diff.clean_env(tmp_path)
    assert env["PATH"] == "/usr/bin" and env["HOME"] == str(tmp_path)
    assert "x-secret-value" not in " ".join(env.values())


def test_random_markers_and_clock_times_are_replaced_so_equal_behaviour_gives_equal_text(diff) -> None:
    one = diff.steady('{"marker": "c357531c361945db88c6fedef938faf0", "at": "2026-12-22T11:55:16.751375+00:00"}')
    two = diff.steady('{"marker": "a4afbd6b5fab4d3dab5b44db7ea7d1c8", "at": "2026-12-22T11:56:13.981872Z"}')
    assert one == two
    assert "<hex32>" in one and "<time>" in one


def test_equal_texts_have_no_diff_and_a_changed_value_names_its_line(diff) -> None:
    assert diff.unified("s", "a\nb", "a\nb") == []
    lines = diff.unified("s", '{\n "retries": 2\n}', '{\n "retries": 3\n}')
    assert "-" + ' "retries": 2' in lines and "+" + ' "retries": 3' in lines
