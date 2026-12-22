"""dev/arch_guard.py fails on a bad example of each rule it holds, and the repository stands at its baseline."""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_SPEC = importlib.util.spec_from_file_location("arch_guard", ROOT / "dev" / "arch_guard.py")
guard = importlib.util.module_from_spec(_SPEC)
sys.modules["arch_guard"] = guard
_SPEC.loader.exec_module(guard)

PKG = "airflow_provider_rivet"


def pkg(**modules: str) -> dict[str, str]:
    """A fake package: each keyword is a module path under the package, `__init__` always present."""
    files = {f"{PKG}/__init__.py": ""}
    files.update({f"{PKG}/{name.replace('__', '/')}.py": text for name, text in modules.items()})
    return files


def keys(found: list) -> set[str]:
    """The keys of the violations."""
    return {f.key for f in found}


def test_an_import_cycle_is_found_even_when_one_import_is_deferred() -> None:
    files = pkg(a="from . import b\n", b="def f():\n    from . import a\n")
    assert keys(guard.check_cycles(files)) == {f"{PKG}.a {PKG}.b"}


def test_an_acyclic_import_and_a_type_checking_import_are_no_cycle() -> None:
    files = pkg(a="from . import b\n", b="from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from . import a\n")
    assert guard.check_cycles(files) == []


def test_a_lower_layer_importing_a_higher_one_is_found() -> None:
    files = pkg(connections__url="from ..invocation import session\n", invocation__session="X = 1\n", invocation____init__="")
    assert keys(guard.check_layers(files)) == {f"{PKG}.connections.url -> {PKG}.invocation.session"}


def test_a_higher_layer_importing_a_lower_one_is_allowed() -> None:
    files = pkg(operators__run="from ..connections import url\n", connections__url="X = 1\n")
    assert guard.check_layers(files) == []


def test_a_private_name_imported_or_reached_across_modules_is_found() -> None:
    files = pkg(a="def _hidden():\n    return 1\n", b="from .a import _hidden\n", c="from . import a\nx = a._hidden\n")
    assert keys(guard.check_private_imports(files)) == {f"{PKG}/b.py::{PKG}.a._hidden", f"{PKG}/c.py::a._hidden"}


def test_a_private_name_used_inside_its_own_module_is_allowed() -> None:
    files = pkg(a="def _hidden():\n    return 1\n\ny = _hidden()\n", b="from .a import y, __all__\n")
    assert guard.check_private_imports(files) == []


def test_a_module_over_the_line_limit_is_found() -> None:
    files = pkg(big="x = 1\n" * (guard.MODULE_LINES + 1), small="x = 1\n")
    assert keys(guard.check_module_size(files)) == {f"{PKG}/big.py"}


def test_an_engine_name_compared_outside_the_engine_table_is_found_and_inside_it_is_not() -> None:
    body = 'def f(kind):\n    return kind == "mysql" or kind in ("sqlite", "x")\n'
    files = pkg(preflight=body, connections__engines=body)
    assert keys(guard.check_engine_branches(files)) == {f"{PKG}/preflight.py::<module>.f"}


def test_a_copied_run_of_lines_is_found_in_the_package_and_in_tests() -> None:
    chunk = "".join(f"    value_{i} = compute_something_long_enough(argument_{i}, second_argument_{i})\n" for i in range(10))
    files = pkg(a=f"def f():\n{chunk}", b=f"def g():\n{chunk}")
    files["tests/test_a.py"] = f"def test_a():\n{chunk}"
    files["tests/test_b.py"] = f"def test_b():\n{chunk}"
    assert keys(guard.check_package_duplicates(files)) == {f"{PKG}/a.py | {PKG}/b.py"}
    assert keys(guard.check_test_duplicates(files)) == {"tests/test_a.py | tests/test_b.py"}


def test_two_different_modules_are_no_duplicates() -> None:
    files = pkg(a="def f():\n    return 1\n", b="def g():\n    return 2\n")
    assert guard.check_package_duplicates(files) == []


def test_a_test_with_no_assertion_is_found_and_one_with_a_verdict_or_an_asserting_helper_is_not() -> None:
    files = {
        "tests/test_x.py": (
            "import pytest\n"
            "def check(v):\n    assert v\n"
            "def test_empty():\n    x = 1\n"
            "def test_assert():\n    assert 1 < 2\n"
            "def test_raises():\n    with pytest.raises(ValueError):\n        int('x')\n"
            "def test_helper():\n    check(1)\n"
        )
    }
    assert keys(guard.check_empty_tests(files)) == {"tests/test_x.py::test_empty"}


@pytest.mark.parametrize(
    "condition",
    ["True", "1", "(a, 'm')", "x or True", "x == x", "isinstance(x, object)", "not False"],
)
def test_an_assert_that_cannot_fail_is_found(condition: str) -> None:
    files = {"tests/test_x.py": f"def test_v(x, a):\n    assert {condition}\n"}
    assert keys(guard.check_vacuous_asserts(files)) == {"tests/test_x.py::test_v"}


@pytest.mark.parametrize("condition", ["x == 1", "x is not None", "isinstance(x, int)", "x or y"])
def test_an_assert_that_can_fail_is_not_found(condition: str) -> None:
    files = {"tests/test_x.py": f"def test_v(x, y):\n    assert {condition}\n"}
    assert guard.check_vacuous_asserts(files) == []


def test_a_pinned_message_text_is_found_and_a_short_literal_or_a_substring_is_not() -> None:
    files = {
        "tests/test_x.py": (
            "import pytest\n"
            "def test_a(m):\n    assert m == 'the checkpoint file is missing, so the stream restarts'\n"
            "def test_b(m):\n    with pytest.raises(ValueError, match='the checkpoint file is missing, so the stream restarts'):\n        pass\n"
            "def test_c(m):\n    assert m == 'missing'\n    assert 'the checkpoint file is missing, so the stream restarts' in m\n"
        )
    }
    assert {f.key: f.amount for f in guard.check_exact_text(files)} == {"tests/test_x.py": 2}


def test_a_violation_over_its_baseline_and_a_stale_baseline_entry_both_fail() -> None:
    found = [guard.Found("module-size", "a.py", 500, "a.py is long")]
    assert guard.compare(found, {}) and guard.compare(found, {"module-size": {"a.py": 400}})
    assert guard.compare(found, {"module-size": {"a.py": 500}}) == []
    assert any("STALE" in p for p in guard.compare([], {"module-size": {"a.py": 500}}))


def test_a_baseline_that_grew_against_its_base_fails() -> None:
    assert guard.growth({"layer": {"a": 1}}, {"layer": {"a": 1, "b": 1}}) == ["GROWN [layer] b: 0 -> 1"]
    assert guard.growth({"layer": {"a": 2}}, {"layer": {"a": 1}}) == []


def test_the_repository_stands_at_its_baseline() -> None:
    files = guard.read_files(ROOT)
    if any("__mutmut_orig" in text for path, text in files.items() if path.startswith(f"{PKG}/")):
        pytest.skip("a mutmut copy holds trampolines, not the source the baseline counts")
    assert guard.main([]) == 0


def test_every_engine_of_the_table_is_an_engine_name_of_the_guard() -> None:
    names = set(re.findall(r'Engine\(\s*"(\w+)"', (ROOT / PKG / "checks" / "engines.py").read_text()))
    assert names and names <= guard.ENGINE_NAMES


def test_a_function_that_switches_a_ruff_limit_off_is_measured_and_a_plain_one_is_not() -> None:
    body = "def f(a, b, *c, d=1, **e):  # noqa: PLR0913\n    if a:\n        return 1\n    for x in b:\n        if x and d:\n            return 2\n    return 3\n"
    files = pkg(mod=body + "\n\ndef g(a, b, c, d, e, f, g):\n    return 1\n")
    found = {f.key.rpartition("::")[2]: f.amount for f in guard.check_limit_exceptions(files)}
    assert found == {"args": 5, "returns": 3, "branches": 3, "statements": 6, "complexity": 5}
    assert all("<module>.f::" in f.key for f in guard.check_limit_exceptions(files))


def test_a_noqa_function_that_grows_fails_and_one_that_shrinks_asks_for_the_baseline_to_follow() -> None:
    files = pkg(mod="def f(a, b):  # noqa: PLR0913\n    return a\n")
    found = guard.check_limit_exceptions(files)
    base = guard.as_baseline(found)
    assert guard.compare(found, base) == []
    grown = guard.check_limit_exceptions(pkg(mod="def f(a, b, c):  # noqa: PLR0913\n    return a\n"))
    assert any(p.startswith("NEW  [function-limit]") and "args" in p for p in guard.compare(grown, base))
    shrunk = guard.check_limit_exceptions(pkg(mod="def f(a):  # noqa: PLR0913\n    return a\n"))
    assert any(p.startswith("STALE [function-limit]") for p in guard.compare(shrunk, base))


def test_a_check_the_base_baseline_has_no_section_for_is_not_growth() -> None:
    assert guard.growth({"layer": {}}, {"layer": {}, "function-limit": {"a::f::args": 3}}) == []
    assert guard.growth({"function-limit": {"a::f::args": 3}}, {"function-limit": {"a::f::args": 4}}) == [
        "GROWN [function-limit] a::f::args: 3 -> 4"
    ]
