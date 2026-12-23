"""The killed mutants of one pull request, kept from one run of the mutation gate to the next (docs/development.md, "Mutation testing").

A mutant is not run again when the function, the mutation, every test that ran it (as that test and what it needs in its
file) and every package function those tests call are as they were when it was killed, and so is everything that
affects them all (`environment`). A test added since cannot bring a killed mutant back; a test changed or removed, or a
changed function on the path of one, does. Only killed mutants are kept: a survivor, a timeout or anything unfinished
runs every time, and a missing, unreadable or foreign cache is a full run."""

from __future__ import annotations

import ast
import functools
import gzip
import hashlib
import json
import sys
from pathlib import Path

VERSION = 1
DYNAMIC = {"getfixturevalue", "usefixtures", "globals", "eval", "exec", "importlib", "__import__"}
ALWAYS_READ = (".github", "dev")
ALWAYS_READ_FILES = ("uv.lock", ".python-version", "RIVET_CONTRACT_REF", "pyproject.toml")
READ_BY_TESTS = ("docs", "gate", "examples", "quickstart", "README.md", "CHANGELOG.md")


def digest(*parts: str) -> str:
    """A short hash of the parts."""
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()[:16]


def file_digest(path: Path) -> str:
    """A hash of a file's bytes, `missing` for a file that is not there."""
    return hashlib.sha256(path.read_bytes()).hexdigest()[:16] if path.is_file() else "missing"


def tree_digest(root: Path, folder: str) -> str:
    """A hash of every file under a folder of the repository, by path and content."""
    base = root / folder
    return digest(
        *(
            f"{p.relative_to(base)}:{file_digest(p)}"
            for p in sorted(base.rglob("*"))
            if p.is_file() and "__pycache__" not in p.parts
        )
    )


def without_bodies(tree: ast.Module) -> str:
    """A module as the interpreter reads it with the body of every function left out: the constants, classes, decorators and
    defaults a function runs against."""

    class Strip(ast.NodeTransformer):
        def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.FunctionDef:
            node.body = [ast.Pass()]
            return node

        visit_AsyncFunctionDef = visit_FunctionDef  # type: ignore[assignment]

    return ast.dump(Strip().visit(tree), include_attributes=False)


def environment(root: Path, package: str, versions: dict[str, str]) -> dict[str, str]:
    """Everything that affects every mutant: the package outside its functions' bodies and its data files, the lock file,
    the interpreter and mutmut versions, the rivet pin, the mutmut settings and the gate itself. The docs, examples,
    README and CHANGELOG are not here: `print_of_test` holds them for the tests that name them."""
    found = {f"version:{k}": v for k, v in sorted(versions.items())}
    pkg = root / package
    found["package outside functions"] = digest(
        *(f"{p.relative_to(pkg)}:{without_bodies(ast.parse(p.read_text()))}" for p in sorted(pkg.rglob("*.py")))
    )
    found["package data files"] = digest(
        *(
            f"{p.relative_to(pkg)}:{file_digest(p)}"
            for p in sorted(pkg.rglob("*"))
            if p.is_file() and p.suffix != ".py" and "__pycache__" not in p.parts
        )
    )
    for name in ALWAYS_READ_FILES:
        found[name] = file_digest(root / name)
    for folder in ALWAYS_READ:
        found[f"{folder}/"] = tree_digest(root, folder) if (root / folder).is_dir() else "missing"
    return found


def function_prints(root: Path, package: str, mangled_functions) -> dict[str, str]:
    """{`<module>.<mutmut's function name>`: fingerprint} of every function mutmut mutates in the package. `mangled_functions`
    gives (name, class, node) of a parsed module (`dev/mutants_gate.py`'s `package_functions`)."""
    found = {}
    for path in sorted((root / package).rglob("*.py")):
        module = ".".join(path.relative_to(root).with_suffix("").parts).removesuffix(".__init__")
        for name, _, node in mangled_functions(ast.parse(path.read_text())):
            found[f"{module}.{name}"] = ast.dump(node, include_attributes=False)
    return {k: digest(v) for k, v in found.items()}


@functools.lru_cache(maxsize=512)
def parsed(path: Path, stamp: int) -> ast.Module:
    """A test file's tree, read once per version of the file (`stamp`)."""
    return ast.parse(path.read_text())


def names_in(*nodes: ast.AST) -> set[str]:
    """Every name a piece of code reads, as a variable, an attribute or a function argument (a fixture)."""
    found: set[str] = set()
    for node in nodes:
        for sub in ast.walk(node):
            if isinstance(sub, ast.Name):
                found.add(sub.id)
            elif isinstance(sub, ast.Attribute):
                found.add(sub.attr)
            elif isinstance(sub, ast.arg):
                found.add(sub.arg)
    return found


def defined_names(node: ast.stmt) -> list[str]:
    """The names a top-level statement defines."""
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return [node.name]
    if isinstance(node, ast.Assign):
        return [n.id for t in node.targets for n in ast.walk(t) if isinstance(n, ast.Name)]
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
        return [node.target.id]
    return []


def runs_on_its_own(node: ast.stmt) -> bool:
    """Whether a top-level statement does something at import or collection time that no test names: an autouse fixture, a
    `pytestmark`, a call, a `with`, a loop, an import of a module next to the tests."""
    if isinstance(node, ast.FunctionDef):
        return any("autouse" in ast.dump(d) for d in node.decorator_list)
    if isinstance(node, ast.Assign):
        return any(isinstance(t, ast.Name) and t.id == "pytestmark" for t in node.targets)
    if isinstance(node, ast.Expr):
        return not (isinstance(node.value, ast.Constant) and isinstance(node.value.value, str))
    return not isinstance(node, ast.ClassDef | ast.AnnAssign | ast.Import | ast.ImportFrom | ast.AsyncFunctionDef)


def read_by(root: Path, source: str, trees: dict[str, str]) -> list[str]:
    """The prints of the docs, examples, README and CHANGELOG a source text names; `trees` keeps each print once per run."""
    found = []
    for name in READ_BY_TESTS:
        if name.partition(".")[0].lower() in source.lower():
            if name not in trees:
                path = root / name
                trees[name] = tree_digest(root, name) if path.is_dir() else file_digest(path)
            found.append(f"{name}:{trees[name]}")
    return found


def print_of_test(root: Path, nodeid: str, trees: dict[str, str] | None = None) -> str:
    """What a test is made of: its own code (decorators and parameters included), the top-level code of its file it names,
    the file's statements that run on their own, the files next to the tests it imports, every `conftest.py` and the docs,
    examples, README or CHANGELOG its file or a helper next to it names. A test inside a class, one that asks for something by a
    string (`getfixturevalue`) or one not found is its whole file."""
    trees = {} if trees is None else trees
    path_text, _, rest = nodeid.partition("::")
    path = root / path_text
    tests_dir = path.parent
    conftests = sorted(tests_dir.glob("conftest.py"))
    helpers = [p for p in sorted(tests_dir.glob("*.py")) if not p.name.startswith("test_")]
    extra = [file_digest(p) for p in conftests]
    if not path.is_file():
        return "missing"
    extra += read_by(root, "\n".join(p.read_text() for p in [path, *helpers]), trees)
    tree = parsed(path, path.stat().st_mtime_ns)
    whole = digest("file", ast.dump(tree, include_attributes=False), *extra)
    name = rest.partition("[")[0]
    top = {n: node for node in tree.body for n in defined_names(node)}
    if "::" in rest or name not in top:
        return whole
    needed, queue = {name}, [top[name]]
    while queue:
        for used in names_in(queue.pop()):
            if used in top and used not in needed:
                needed.add(used)
                queue.append(top[used])
    parts = [ast.dump(top[n], include_attributes=False) for n in sorted(needed)]
    if names_in(*(top[n] for n in needed)) & DYNAMIC:
        return whole
    for node in tree.body:
        if runs_on_its_own(node):
            parts.append(ast.dump(node, include_attributes=False))
        elif isinstance(node, ast.Import | ast.ImportFrom):
            module = getattr(node, "module", None) or ""
            for alias in node.names:
                sibling = tests_dir / f"{(module or alias.name).partition('.')[0]}.py"
                if sibling.is_file() and sibling != path:
                    parts.append(f"{sibling.name}:{file_digest(sibling)}")
    return digest("test", *parts, *extra)


def empty() -> dict:
    """A cache with nothing in it."""
    return {"version": VERSION, "environment": {}, "functions": {}, "tests": {}, "killed": {}}


def load(path: Path | None) -> tuple[dict, str]:
    """(the cache at `path`, why it is empty): a missing, unreadable or foreign file gives an empty cache and says why."""
    if path is None or not path.is_file():
        return empty(), "no cache file"
    try:
        data = json.loads(gzip.decompress(path.read_bytes()))
    except (OSError, ValueError, EOFError):
        return empty(), "cache file unreadable"
    if not isinstance(data, dict) or data.get("version") != VERSION or not all(k in data for k in empty()):
        return empty(), "cache file of another format"
    return data, ""


def save(path: Path, cache: dict) -> None:
    """Write the cache, compressed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(json.dumps(cache, sort_keys=True).encode()))


def why_not(name: str, entry: dict | None, now: dict, cache: dict) -> str | None:
    """Why a mutant has to run again, `None` when its kill can stand. `now` holds `functions` (name: print), `tests`
    (nodeid: print), `source` (mutant: hash of its mutated function)."""
    if entry is None:
        return "not killed before"
    if not entry["tests"]:
        return "no test was recorded for it"
    mangled = name.rpartition("__mutmut_")[0]
    if now["source"].get(name) != entry["source"]:
        return "the mutation differs"
    if mangled not in now["functions"] or now["functions"][mangled] != cache["functions"].get(mangled):
        return "the function changed"
    for test in entry["tests"]:
        recorded = cache["tests"].get(test)
        if recorded is None or test not in now["tests"] or now["tests"][test] != recorded["print"]:
            return "a test that ran it changed or is gone"
        for called in recorded["calls"]:
            if called not in now["functions"] or now["functions"][called] != cache["functions"].get(called):
                return "a function on the path of a test that ran it changed"
    return None


def split(names: list[str], cache: dict, now: dict, same_environment: bool) -> tuple[list[str], list[str], dict[str, int]]:
    """(the mutants whose kill stands, those to run, how many ran again for each reason)."""
    reused, rerun, reasons = [], [], {}
    for name in names:
        reason = None if same_environment else "the environment changed"
        reason = reason or why_not(name, cache["killed"].get(name), now, cache)
        if reason is None:
            reused.append(name)
        else:
            rerun.append(name)
            reasons[reason] = reasons.get(reason, 0) + 1
    return reused, rerun, reasons


def remember(
    killed: list[str],
    now: dict,
    covering: dict[str, set[str]],
    env: dict[str, str],
    before: dict | None = None,
    carried: list[str] = (),
) -> dict:
    """The cache after a run: every mutant killed in it with the tests that ran it, those tests with the functions they call,
    and the functions with their prints, as they are now; and the `carried` kills of `before`, as recorded there (they were
    judged to stand, so what they rest on is as it is now)."""
    kept = {"version": VERSION, "environment": env, "functions": {}, "tests": {}, "killed": {}}
    calls: dict[str, set[str]] = {}
    for function, tests in covering.items():
        for test in tests:
            calls.setdefault(test, set()).add(function)
    for name in killed:
        mangled = name.rpartition("__mutmut_")[0]
        tests = sorted(covering.get(mangled, set()))
        if not tests:
            continue
        kept["killed"][name] = {"source": now["source"][name], "tests": tests}
        kept["functions"][mangled] = now["functions"].get(mangled, "?")
        for test in tests:
            kept["tests"][test] = {"print": now["tests"].get(test, "?"), "calls": sorted(calls[test])}
            for called in calls[test]:
                kept["functions"][called] = now["functions"].get(called, "?")
    for name in carried if before is not None else ():
        entry = before["killed"][name]
        mangled = name.rpartition("__mutmut_")[0]
        kept["killed"][name] = entry
        kept["functions"][mangled] = now["functions"].get(mangled, before["functions"].get(mangled, "?"))
        for test in entry["tests"]:
            kept["tests"][test] = before["tests"][test]
            for called in before["tests"][test]["calls"]:
                kept["functions"][called] = now["functions"].get(called, before["functions"].get(called, "?"))
    return kept


if __name__ == "__main__":
    sys.exit("dev/mutants_cache.py is read by dev/mutants_gate.py")
