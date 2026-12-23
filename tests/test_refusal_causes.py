"""Every refusal code is reached by a test from the site that raises it (#150): `docs/refusal-causes.yaml` names one test
per code, the test exists and names the code, and it raises the code through the package rather than injecting it."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import yaml
from test_refusal_codes import PACKAGE_CODES

from airflow_provider_rivet.codes import Code

ROOT = Path(__file__).resolve().parents[1]
CAUSES = ROOT / "docs" / "refusal-causes.yaml"
PACKAGE = ROOT / "airflow_provider_rivet"
CELL = re.compile(r"^test: (tests/[\w/]+\.py)::(\w+)$")
INJECTED = frozenset({"raising"})
GENERIC = frozenset({"tests/test_failure_surfaces.py", "tests/test_refusal_codes.py", "tests/test_failure_surface_matrix.py"})


def _causes() -> dict[str, str]:
    """code -> cell, as the file holds them."""
    loaded = yaml.safe_load(CAUSES.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict), f"{CAUSES} is not a mapping"
    return loaded


def connect_to(path: Path, name: str) -> tuple[str, set[str]] | None:
    """The source a test reads (its decorators, its body and the module-level values it names) and the names it reads,
    or None when the file defines no such test."""
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path))
    test = next((n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name), None)
    if test is None:
        return None
    names = {n.id for n in ast.walk(test) if isinstance(n, ast.Name)}
    parts = [ast.get_source_segment(source, d) or "" for d in test.decorator_list]
    parts.append(ast.get_source_segment(source, test) or "")
    for node in tree.body:
        targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign) else []
        if any(isinstance(t, ast.Name) and t.id in names for t in targets):
            parts.append(ast.get_source_segment(source, node) or "")
    return "\n".join(parts), names


def _problem(code: str, cell: object) -> str | None:
    """Why a cause cell does not name a test that reaches `code` from its site, or None when it does."""
    found = CELL.match(cell) if isinstance(cell, str) else None
    if not found:
        return f"{cell!r} is not `test: tests/file.py::name`"
    rel, name = found.groups()
    if rel in GENERIC:
        return f"{rel} injects every code; name a test that reaches {code} from its site"
    path = ROOT / rel
    if not path.is_file():
        return f"{rel} does not exist"
    reach = connect_to(path, name)
    if reach is None:
        return f"{name} is not a top-level test of {rel}"
    text, names = reach
    if code not in text and f"Code.{Code(code).name}" not in text:
        return f"{name} does not name {code}"
    if names & INJECTED:
        return f"{name} injects the refusal ({', '.join(sorted(names & INJECTED))})"
    return None


def test_every_refusal_code_has_one_cause() -> None:
    """The file has a row for each code of `Code` and none for a code the package does not have."""
    rows, codes = set(_causes()), set(PACKAGE_CODES)
    assert codes <= rows, f"no cause for {sorted(codes - rows)}"
    assert rows <= codes, f"causes for codes the package does not have: {sorted(rows - codes)}"


def test_every_cause_is_a_test_that_reaches_its_code_from_its_site() -> None:
    """Each row names a test that exists, names its code and does not inject the refusal."""
    problems = [f"{code}: {why}" for code, cell in sorted(_causes().items()) if (why := _problem(code, cell))]
    assert not problems, "\n".join(problems)


def test_every_code_is_raised_by_the_package() -> None:
    """Each member of `Code` is read outside `codes.py`: a code no site raises has no cause to name."""
    read = {
        n.attr
        for path in PACKAGE.rglob("*.py")
        if path.name != "codes.py"
        for n in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == "Code"
    }
    unread = sorted(c.name for c in Code if c.name not in read)
    assert not unread, f"codes no package site raises: {unread}"


def test_the_guard_refuses_a_generic_an_injected_and_a_silent_cause() -> None:
    """The checks bite: the generic surface test, a test that does not name the code and a missing test are refused."""
    assert "injects every code" in str(
        _problem(Code.PLAN_FILE, "test: tests/test_failure_surfaces.py::test_a_refusal_before_rivet_is_on_every_surface")
    )
    assert "does not name" in str(
        _problem(
            Code.PLAN_FILE,
            "test: tests/test_unsearchable_paths.py::test_a_query_file_that_is_a_directory_is_not_a_file_beside_the_config",
        )
    )
    assert "is not a top-level test" in str(_problem(Code.PLAN_FILE, "test: tests/test_unsearchable_paths.py::test_nothing"))
    assert "is not `test:" in str(_problem(Code.PLAN_FILE, "tests/test_unsearchable_paths.py"))
