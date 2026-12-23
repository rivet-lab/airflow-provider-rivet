"""dev/mutants_cache.py: a killed mutant is not run again unless the function, a test that ran it or something it calls changed."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest

DEV = Path(__file__).resolve().parents[1] / "dev"
SPEC = importlib.util.spec_from_file_location("mutants_cache", DEV / "mutants_cache.py")
cache = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cache)
GATE_SPEC = importlib.util.spec_from_file_location("mutants_gate_for_cache", DEV / "mutants_gate.py")
gate = importlib.util.module_from_spec(GATE_SPEC)
GATE_SPEC.loader.exec_module(gate)

PKG = "pkg"
TEST_FILE = """\
import pytest
from helpers import shared

LIMIT = 3
UNUSED = 9


def helper(x):
    return x + LIMIT


@pytest.fixture
def box():
    return [1]


def test_a(box):
    assert helper(box[0]) == 4


def test_b():
    assert shared() == 1


@pytest.mark.parametrize("n", [1, 2])
def test_c(n):
    assert n < 5
"""


def repo(tmp_path: Path, text: str = TEST_FILE) -> Path:
    (tmp_path / "tests").mkdir(exist_ok=True)
    (tmp_path / "tests" / "test_x.py").write_text(text)
    (tmp_path / "tests" / "conftest.py").write_text("X = 1\n")
    (tmp_path / "tests" / "helpers.py").write_text("def shared():\n    return 1\n")
    return tmp_path


def print_of(root: Path, test: str) -> str:
    return cache.print_of_test(root, f"tests/test_x.py::{test}")


def test_a_test_print_follows_the_test_and_what_it_needs_in_its_file(tmp_path: Path) -> None:
    root = repo(tmp_path)
    before = {t: print_of(root, t) for t in ("test_a", "test_b", "test_c[1]", "test_c[2]")}
    assert before["test_c[1]"] == before["test_c[2]"]
    assert len(set(before.values())) == 3

    def after(old: str, new: str) -> dict[str, str]:
        (root / "tests" / "test_x.py").write_text(TEST_FILE.replace(old, new))
        return {t: print_of(root, t) for t in before}

    same = lambda changed: [t for t in before if before[t] == changed[t]]  # noqa: E731
    assert same(after("UNUSED = 9", "UNUSED = 10")) == list(before)
    assert same(after("LIMIT = 3", "LIMIT = 4")) == ["test_b", "test_c[1]", "test_c[2]"]
    assert same(after("return x + LIMIT", "return x + LIMIT + 0")) == ["test_b", "test_c[1]", "test_c[2]"]
    assert same(after("return [1]", "return [2]")) == ["test_b", "test_c[1]", "test_c[2]"]
    assert same(after("assert n < 5", "assert n < 6")) == ["test_a", "test_b"]
    assert same(after("[1, 2]", "[1, 2, 3]")) == ["test_a", "test_b"]


def test_a_test_added_to_the_file_changes_no_other_test_print(tmp_path: Path) -> None:
    root = repo(tmp_path)
    before = {t: print_of(root, t) for t in ("test_a", "test_b", "test_c[1]")}
    (root / "tests" / "test_x.py").write_text(TEST_FILE + "\n\ndef test_new():\n    assert True\n")
    assert {t: print_of(root, t) for t in before} == before


def test_code_that_runs_on_its_own_or_a_shared_file_changes_every_print_of_the_file(tmp_path: Path) -> None:
    root = repo(tmp_path)
    tests = ("test_a", "test_b", "test_c[1]")
    before = {t: print_of(root, t) for t in tests}
    for text in (
        TEST_FILE + "\n\n@pytest.fixture(autouse=True)\ndef reset():\n    pass\n",
        TEST_FILE + "\npytestmark = pytest.mark.slow\n",
        TEST_FILE + "\nprint('at import')\n",
    ):
        (root / "tests" / "test_x.py").write_text(text)
        assert all(print_of(root, t) != before[t] for t in tests)
    (root / "tests" / "test_x.py").write_text(TEST_FILE)
    (root / "tests" / "conftest.py").write_text("X = 2\n")
    assert all(print_of(root, t) != before[t] for t in tests)
    (root / "tests" / "conftest.py").write_text("X = 1\n")
    (root / "tests" / "helpers.py").write_text("def shared():\n    return 2\n")
    assert all(print_of(root, t) != before[t] for t in tests)


def test_a_test_in_a_class_or_one_that_asks_for_a_fixture_by_name_is_its_whole_file(tmp_path: Path) -> None:
    text = (
        TEST_FILE
        + "\n\nclass TestK:\n    def test_k(self):\n        assert True\n\n\ndef test_d(request):\n    request.getfixturevalue('box')\n"
    )
    root = repo(tmp_path, text)
    before = {t: print_of(root, t) for t in ("TestK::test_k", "test_d")}
    (root / "tests" / "test_x.py").write_text(text.replace("UNUSED = 9", "UNUSED = 10"))
    assert all(print_of(root, t) != before[t] for t in before)
    assert print_of(root, "test_gone") != "missing"
    assert cache.print_of_test(root, "tests/test_nowhere.py::test_a") == "missing"


def entry(functions: dict[str, str], tests: dict[str, str], calls: dict[str, list[str]], source: str = "m1") -> tuple[dict, dict]:
    stored = {
        "version": cache.VERSION,
        "environment": {},
        "functions": dict(functions),
        "tests": {t: {"print": p, "calls": calls[t]} for t, p in tests.items()},
        "killed": {"pkg.mod.x_f__mutmut_1": {"source": source, "tests": sorted(tests)}},
    }
    now = {"functions": dict(functions), "tests": dict(tests), "source": {"pkg.mod.x_f__mutmut_1": source}}
    return stored, now


NAME = "pkg.mod.x_f__mutmut_1"


def verdict(stored: dict, now: dict, same_environment: bool = True) -> tuple[list[str], list[str], dict[str, int]]:
    return cache.split([NAME, "pkg.mod.x_f__mutmut_2"], stored, now, same_environment)


def test_a_kill_stands_when_nothing_it_rests_on_changed_and_a_survivor_always_runs() -> None:
    stored, now = entry(
        {"pkg.mod.x_f": "f1", "pkg.mod.x_g": "g1"},
        {"tests/t.py::test_a": "t1"},
        {"tests/t.py::test_a": ["pkg.mod.x_f", "pkg.mod.x_g"]},
    )
    reused, rerun, reasons = verdict(stored, now)
    assert (reused, rerun) == ([NAME], ["pkg.mod.x_f__mutmut_2"])
    assert reasons == {"not killed before": 1}


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda s, n: n["functions"].update({"pkg.mod.x_f": "f2"}), "the function changed"),
        (lambda s, n: n["functions"].pop("pkg.mod.x_f"), "the function changed"),
        (lambda s, n: n["functions"].update({"pkg.mod.x_g": "g2"}), "a function on the path of a test that ran it changed"),
        (lambda s, n: n["tests"].update({"tests/t.py::test_a": "t2"}), "a test that ran it changed or is gone"),
        (lambda s, n: n["tests"].pop("tests/t.py::test_a"), "a test that ran it changed or is gone"),
        (lambda s, n: n["source"].update({NAME: "m2"}), "the mutation differs"),
    ],
)
def test_a_kill_does_not_stand_when_the_function_a_test_or_a_function_it_calls_changed(change, reason: str) -> None:
    stored, now = entry(
        {"pkg.mod.x_f": "f1", "pkg.mod.x_g": "g1"},
        {"tests/t.py::test_a": "t1"},
        {"tests/t.py::test_a": ["pkg.mod.x_f", "pkg.mod.x_g"]},
    )
    change(stored, now)
    reused, rerun, reasons = verdict(stored, now)
    assert reused == [] and NAME in rerun and reasons[reason] == 1


def test_a_test_added_since_does_not_put_a_kill_back_in_doubt() -> None:
    stored, now = entry({"pkg.mod.x_f": "f1"}, {"tests/t.py::test_a": "t1"}, {"tests/t.py::test_a": ["pkg.mod.x_f"]})
    now["tests"]["tests/t.py::test_new"] = "n1"
    assert verdict(stored, now)[0] == [NAME]


def test_a_changed_environment_runs_every_mutant_again() -> None:
    stored, now = entry({"pkg.mod.x_f": "f1"}, {"tests/t.py::test_a": "t1"}, {"tests/t.py::test_a": ["pkg.mod.x_f"]})
    reused, rerun, reasons = verdict(stored, now, same_environment=False)
    assert reused == [] and len(rerun) == 2 and reasons == {"the environment changed": 2}


def test_the_environment_follows_what_every_mutant_rests_on(tmp_path: Path) -> None:
    (tmp_path / PKG / "data").mkdir(parents=True)
    (tmp_path / PKG / "mod.py").write_text("LIMIT = 1\n\n\ndef f():\n    return LIMIT\n")
    (tmp_path / PKG / "data" / "schema.json").write_text("{}")
    (tmp_path / "dev").mkdir()
    (tmp_path / "dev" / "a.py").write_text("a")
    lock = next(n for n in cache.ALWAYS_READ_FILES if n.endswith(".lock"))
    (tmp_path / lock).write_text("lock")
    versions = {"python": "3.12", "mutmut": "3.8.0"}

    def env() -> dict[str, str]:
        return cache.environment(tmp_path, PKG, versions)

    base = env()
    (tmp_path / PKG / "mod.py").write_text("LIMIT = 1\n\n\ndef f():\n    return LIMIT + 0\n")
    assert env() == base
    for write, key in (
        (
            lambda: (tmp_path / PKG / "mod.py").write_text("LIMIT = 2\n\n\ndef f():\n    return LIMIT\n"),
            "package outside functions",
        ),
        (lambda: (tmp_path / PKG / "data" / "schema.json").write_text("{1}"), "package data files"),
        (lambda: (tmp_path / lock).write_text("lock2"), lock),
        (lambda: (tmp_path / "dev" / "a.py").write_text("b"), "dev/"),
        (lambda: versions.update(mutmut="3.9.0"), "version:mutmut"),
    ):
        write()
        changed = {k for k in env() if env()[k] != base.get(k)}
        assert key in changed
        base = env()


def test_a_missing_unreadable_or_foreign_cache_is_empty_and_says_why(tmp_path: Path) -> None:
    assert cache.load(None)[1] == "no cache file"
    assert cache.load(tmp_path / "none.json.gz")[1] == "no cache file"
    (tmp_path / "bad").write_bytes(b"not gzip")
    assert cache.load(tmp_path / "bad") == (cache.empty(), "cache file unreadable")
    foreign = tmp_path / "foreign"
    cache.save(foreign, {**cache.empty(), "version": 99})
    assert cache.load(foreign) == (cache.empty(), "cache file of another format")
    cache.save(foreign, {"x": 1})
    assert cache.load(foreign)[1] == "cache file of another format"
    cache.save(tmp_path / "ok", cache.empty())
    assert cache.load(tmp_path / "ok") == (cache.empty(), "")


def test_what_a_run_remembers_is_the_killed_mutants_with_their_tests_and_the_functions_those_call() -> None:
    now = {
        "functions": {"pkg.mod.x_f": "f1", "pkg.mod.x_g": "g1", "pkg.mod.x_h": "h1"},
        "tests": {"tests/t.py::test_a": "t1", "tests/t.py::test_b": "t2"},
        "source": {NAME: "m1"},
    }
    covering = {
        "pkg.mod.x_f": {"tests/t.py::test_a"},
        "pkg.mod.x_g": {"tests/t.py::test_a", "tests/t.py::test_b"},
        "pkg.mod.x_h": {"tests/t.py::test_b"},
    }
    kept = cache.remember([NAME], now, covering, {"k": "v"})
    assert kept["killed"] == {NAME: {"source": "m1", "tests": ["tests/t.py::test_a"]}}
    assert kept["tests"] == {"tests/t.py::test_a": {"print": "t1", "calls": ["pkg.mod.x_f", "pkg.mod.x_g"]}}
    assert kept["functions"] == {"pkg.mod.x_f": "f1", "pkg.mod.x_g": "g1"}
    assert kept["environment"] == {"k": "v"}
    assert cache.split([NAME], kept, now, True)[0] == [NAME]


def gate_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, statuses: dict[str, str], now_changes: dict | None = None
) -> list[list[str]]:
    names = [f"pkg.mod.x_f__mutmut_{n}" for n in (1, 2, 3)]
    ran: list[list[str]] = []
    monkeypatch.delenv("PLAN_MUTANTS", raising=False)
    monkeypatch.setenv("MUTANTS_CACHE", str(tmp_path / "shard.json.gz"))
    monkeypatch.setattr(gate, "changed_globs", lambda base: ["pkg.mod.x_f__mutmut_*"])
    monkeypatch.setattr(gate, "generate_mutants", lambda: None)
    monkeypatch.setattr(gate, "changed_lines", lambda base, spec="": {})
    monkeypatch.setattr(gate, "mutated_line", lambda name: None)
    monkeypatch.setattr(gate, "text_only", lambda name: False)
    monkeypatch.setattr(gate, "show", lambda names: None)
    monkeypatch.setattr(gate, "ROOT", tmp_path)
    monkeypatch.setattr(gate, "versions", lambda: {"python": "3", "mutmut": "3"})
    monkeypatch.setattr(gate, "covering_tests", lambda names: {"pkg.mod.x_f": {"tests/t.py::test_a"}})
    monkeypatch.setattr(gate.kept, "environment", lambda *a: {"e": "1"})
    monkeypatch.setattr(gate.kept, "function_prints", lambda *a: {"pkg.mod.x_f": "f1", **(now_changes or {})})
    monkeypatch.setattr(gate.kept, "print_of_test", lambda root, t, trees=None: "t1")
    monkeypatch.setattr(gate, "mutant_copies", lambda name: ("p", "m", [], [name[-1]]))
    monkeypatch.setattr(
        gate, "statuses", lambda: {n: statuses[n] for n in names if n in statuses} or {n: "not checked" for n in names}
    )

    def fake_run(args, label="", globs=None):
        ran.append(list(args))
        return subprocess.CompletedProcess([], 0, "", "")

    monkeypatch.setattr(gate, "run_mutmut", fake_run)
    return ran


def test_the_second_run_of_a_pull_request_runs_only_what_was_not_killed_or_is_in_doubt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    killed = {"pkg.mod.x_f__mutmut_1": "killed", "pkg.mod.x_f__mutmut_2": "killed", "pkg.mod.x_f__mutmut_3": "survived"}
    ran = gate_run(monkeypatch, tmp_path, killed)
    assert gate.gate_pr("main", None) == 1
    assert ran == [[f"pkg.mod.x_f__mutmut_{n}" for n in (1, 2, 3)]]
    assert "0 of 3 mutants kept from the previous run, 3 run (no cache file)" in capsys.readouterr().out
    saved, _ = cache.load(tmp_path / "shard.json.gz")
    assert sorted(saved["killed"]) == ["pkg.mod.x_f__mutmut_1", "pkg.mod.x_f__mutmut_2"]

    ran.clear()
    assert gate.gate_pr("main", None) == 1
    out = capsys.readouterr().out
    assert ran == [["pkg.mod.x_f__mutmut_3"]]
    assert "2 of 3 mutants kept from the previous run, 1 run" in out
    assert "1 run again: not killed before" in out

    ran.clear()
    monkeypatch.setattr(gate.kept, "function_prints", lambda *a: {"pkg.mod.x_f": "f2"})
    assert gate.gate_pr("main", None) == 1
    out = capsys.readouterr().out
    assert ran == [[f"pkg.mod.x_f__mutmut_{n}" for n in (1, 2, 3)]]
    assert "0 of 3 mutants kept from the previous run, 3 run" in out and "the function changed" in out


def test_a_broken_cache_runs_every_mutant(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
    ran = gate_run(monkeypatch, tmp_path, {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2, 3)})
    (tmp_path / "shard.json.gz").write_bytes(b"garbage")
    assert gate.gate_pr("main", None) == 0
    assert len(ran[0]) == 3 and "cache file unreadable" in capsys.readouterr().out


def test_the_cache_is_off_without_a_cache_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    ran = gate_run(monkeypatch, tmp_path, {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2, 3)})
    monkeypatch.delenv("MUTANTS_CACHE")
    assert gate.gate_pr("main", None) == 0 and gate.gate_pr("main", None) == 0
    assert len(ran) == 2 and not (tmp_path / "shard.json.gz").exists()


def test_every_function_of_a_module_is_printed_once_under_its_mutmut_name(tmp_path: Path) -> None:
    (tmp_path / PKG).mkdir()
    (tmp_path / PKG / "mod.py").write_text("def f():\n    return 1\n\n\nclass K:\n    def m(self):\n        return 2\n")
    (tmp_path / PKG / "__init__.py").write_text("def g():\n    return 3\n")
    prints = cache.function_prints(tmp_path, PKG, gate.package_functions)
    assert sorted(prints) == [f"{PKG}.mod.x_f", f"{PKG}.mod.xǁKǁm", f"{PKG}.x_g"]


def test_a_kill_with_no_test_recorded_is_never_kept() -> None:
    now = {"functions": {"pkg.mod.x_f": "f1"}, "tests": {}, "source": {NAME: "m1"}}
    assert cache.remember([NAME], now, {}, {})["killed"] == {}
    stored, now = entry({"pkg.mod.x_f": "f1"}, {}, {})
    reused, rerun, reasons = verdict(stored, now)
    assert reused == [] and NAME in rerun and reasons["no test was recorded for it"] == 1


def test_the_tests_are_read_from_what_mutmut_measured_and_no_measure_is_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    monkeypatch.setattr(gate, "ROOT", tmp_path)
    assert gate.covering_tests([NAME]) is None
    assert "left no test measure" in capsys.readouterr().out
    stats = tmp_path / "mutants" / "mutmut-stats.json"
    stats.parent.mkdir()
    stats.write_text(
        '{"tests_by_mangled_function_name": {"pkg.mod.x_f": ["mutants/tests/t.py::test_a"], "pkg.mod.x_other": ["x"]}}'
    )
    assert gate.covering_tests([NAME]) == {"pkg.mod.x_f": {"tests/t.py::test_a"}}


def test_a_failed_run_fails_the_gate_and_keeps_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    gate_run(monkeypatch, tmp_path, {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2, 3)})
    ran = []

    def failing(args, label="", globs=None):
        ran.append(list(args))
        return subprocess.CompletedProcess([], 1, "failed to collect stats", "")

    monkeypatch.setattr(gate, "run_mutmut", failing)
    assert gate.gate_pr("main", None) == 1
    assert len(ran[0]) == 3 and "mutmut run exited 1" in capsys.readouterr().out
    assert not (tmp_path / "shard.json.gz").exists()


def test_a_shard_whose_mutants_are_all_kept_runs_no_mutmut_and_keeps_what_it_had(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    ran = gate_run(monkeypatch, tmp_path, {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2, 3)})
    assert gate.gate_pr("main", None) == 0
    saved, _ = cache.load(tmp_path / "shard.json.gz")
    ran.clear()
    monkeypatch.setattr(gate, "covering_tests", lambda names: pytest.fail("the tests are measured by the run of a mutant"))
    assert gate.gate_pr("main", None) == 0
    assert ran == [] and "3 of 3 mutants kept from the previous run, 0 run" in capsys.readouterr().out
    again, _ = cache.load(tmp_path / "shard.json.gz")
    assert again == saved


def test_a_run_whose_tests_were_not_measured_keeps_the_old_kills_and_not_the_new_ones(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    killed = {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2)}
    ran = gate_run(monkeypatch, tmp_path, killed)
    names = [f"pkg.mod.x_f__mutmut_{n}" for n in (1, 2, 3)]
    monkeypatch.setattr(gate, "statuses", lambda: {n: "killed" if n in killed else "not checked" for n in names})
    monkeypatch.setattr(gate, "of_shard", lambda names, shard, of=10: names[:2])
    assert gate.gate_pr("main", None) == 0
    first, _ = cache.load(tmp_path / "shard.json.gz")
    assert sorted(first["killed"]) == names[:2]
    monkeypatch.setattr(gate, "of_shard", lambda names, shard, of=10: names)
    monkeypatch.setattr(gate, "statuses", lambda: dict.fromkeys(names, "killed"))
    monkeypatch.setattr(gate, "covering_tests", lambda names: None)
    ran.clear()
    assert gate.gate_pr("main", None) == 0
    assert ran == [[names[2]]]
    second, _ = cache.load(tmp_path / "shard.json.gz")
    assert sorted(second["killed"]) == names[:2]


def test_the_plan_and_the_shard_must_count_the_same_mutants(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture
) -> None:
    ran = gate_run(monkeypatch, tmp_path, {f"pkg.mod.x_f__mutmut_{n}": "killed" for n in (1, 2, 3)})
    monkeypatch.setenv("PLAN_MUTANTS", "4")
    assert gate.gate_pr("main", None) == 1
    assert ran == [] and "ran different code" in capsys.readouterr().out
    monkeypatch.setenv("PLAN_MUTANTS", "3")
    assert gate.gate_pr("main", None) == 0


def test_a_carried_kill_keeps_its_record() -> None:
    stored, now = entry({"pkg.mod.x_f": "f1"}, {"tests/t.py::test_a": "t1"}, {"tests/t.py::test_a": []})
    kept = cache.remember([], now, {}, {"k": "v"}, stored, [NAME])
    assert kept["killed"] == stored["killed"] and kept["tests"] == stored["tests"]
    assert cache.remember([], now, {}, {}, stored, [])["killed"] == {}


def test_the_docs_and_the_changelog_only_change_the_tests_that_name_them(tmp_path: Path) -> None:
    root = repo(tmp_path)
    (root / "CHANGELOG.md").write_text("one")
    (root / "docs").mkdir()
    (root / "docs" / "a.md").write_text("a")
    plain = print_of(root, "test_a")
    (root / "CHANGELOG.md").write_text("two")
    (root / "docs" / "a.md").write_text("b")
    assert print_of(root, "test_a") == plain
    reading = root / "tests" / "test_x.py"
    reading.write_text(TEST_FILE + "\n\ndef test_d():\n    assert (ROOT / 'CHANGELOG.md').read_text()\n")
    named = print_of(root, "test_d")
    (root / "CHANGELOG.md").write_text("three")
    assert print_of(root, "test_d") != named
    keys = cache.environment(root, PKG, {}).keys()
    assert keys.isdisjoint({"CHANGELOG.md", "docs/", "README.md"})
