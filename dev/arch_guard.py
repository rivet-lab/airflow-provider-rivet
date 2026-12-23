"""The architecture guard: import cycles and layers, private imports, module size, engine branches, duplicates, weak tests.

Every violation has a key and an amount; `dev/arch_baseline.json` holds the amount each old violation may keep, and
the baseline can only shrink: a new key or a larger amount fails, and so does a baseline entry the code no longer needs.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = "airflow_provider_rivet"
BASELINE = ROOT / "dev" / "arch_baseline.json"

LAYERS = (
    (
        "_compat",
        "engine_names",
        "_yaml",
        "capabilities",
        "chunks",
        "codes",
        "events",
        "exports",
        "fsutil",
        "jsonio",
        "names",
        "refusal",
        "result",
        "source_key",
        "stderr",
    ),
    ("checks", "connections", "locks", "preflight", "reading", "sources", "sources_origin", "sources_schema", "tasklog"),
    ("invocation",),
    ("operators",),
    ("callbacks", "dags"),
)
MODULE_LINES = 400
ENGINE_NAMES = frozenset(
    {
        "mysql",
        "postgres",
        "postgresql",
        "sqlite",
        "mssql",
        "sqlserver",
        "oracle",
        "mongo",
        "mongodb",
        "clickhouse",
        "bigquery",
        "snowflake",
    }
)
ENGINE_TABLES = ("engines.py",)
WINDOW = {"package": 6, "tests": 8}
WINDOW_CHARS = 150
EXACT_TEXT_WORDS = 4
EXACT_TEXT_CHARS = 30
PYTEST_VERDICTS = {"raises", "warns", "fail", "skip", "xfail", "importorskip", "approx"}

Files = dict[str, str]


@dataclass(frozen=True)
class Found:
    """One violation: the check, a stable key, how much of it there is and a line that says what it is."""

    check: str
    key: str
    amount: int
    message: str


def parse(files: Files) -> dict[str, ast.Module]:
    """The syntax tree of every file."""
    return {path: ast.parse(text) for path, text in files.items()}


def module_name(path: str) -> str:
    """The dotted module a package path stands for; a package's `__init__` is the package."""
    parts = path[: -len(".py")].split("/")
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def package_paths(files: Files) -> list[str]:
    """The paths of the package's own modules."""
    return sorted(p for p in files if p.startswith(f"{PACKAGE}/"))


def resolve(name: str, modules: set[str]) -> str:
    """The longest module a dotted name begins with, or an empty string."""
    while name and name not in modules:
        name = name.rpartition(".")[0]
    return name


def absolute(node: ast.ImportFrom, module: str, is_package: bool) -> str:
    """The absolute module a `from` import names."""
    if not node.level:
        return node.module or ""
    base = module.split(".") if is_package else module.split(".")[:-1]
    base = base[: len(base) - node.level + 1]
    return ".".join([*base, *([node.module] if node.module else [])])


def imported(trees: dict[str, ast.Module], paths: list[str]) -> dict[str, list[tuple[str, str]]]:
    """For each module, its (target module, imported name) pairs, deferred imports included, TYPE_CHECKING ones left out."""
    modules = {module_name(p) for p in paths}
    out: dict[str, list[tuple[str, str]]] = {}
    for path in paths:
        module, is_package = module_name(path), path.endswith("__init__.py")
        pairs: list[tuple[str, str]] = []
        for node in walk_runtime(trees[path]):
            if isinstance(node, ast.ImportFrom):
                base = absolute(node, module, is_package)
                pairs += [(resolve(f"{base}.{a.name}", modules) or resolve(base, modules), a.name) for a in node.names]
            elif isinstance(node, ast.Import):
                pairs += [(resolve(a.name, modules), a.name) for a in node.names]
        out[module] = [(t, n) for t, n in pairs if t and t != module and t.startswith(PACKAGE)]
    return out


def walk_runtime(tree: ast.AST):
    """Every node outside an `if TYPE_CHECKING:` block."""
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.dump(node.test):
            for other in node.orelse:
                yield from walk_runtime(other)
            continue
        yield node
        yield from walk_runtime(node)


def graph(trees: dict[str, ast.Module], paths: list[str]) -> dict[str, set[str]]:
    """The import graph between modules; a child importing its own package's `__init__` is no edge."""
    edges = {m: {t for t, _ in pairs} for m, pairs in imported(trees, paths).items()}
    return {m: {t for t in targets if not m.startswith(f"{t}.")} for m, targets in edges.items()}


def components(edges: dict[str, set[str]]) -> list[list[str]]:
    """The strongly connected components with more than one module (Tarjan)."""
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    on: set[str] = set()
    found: list[list[str]] = []

    def visit(node: str) -> None:
        """Tarjan's step for one node."""
        index[node] = low[node] = len(index)
        stack.append(node)
        on.add(node)
        for nxt in sorted(edges.get(node, ())):
            if nxt not in index:
                visit(nxt)
                low[node] = min(low[node], low[nxt])
            elif nxt in on:
                low[node] = min(low[node], index[nxt])
        if low[node] == index[node]:
            group = []
            while True:
                top = stack.pop()
                on.discard(top)
                group.append(top)
                if top == node:
                    break
            if len(group) > 1:
                found.append(sorted(group))

    sys.setrecursionlimit(10000)
    for node in sorted(edges):
        if node not in index:
            visit(node)
    return found


def check_cycles(files: Files) -> list[Found]:
    """Import cycles between modules, deferred imports included."""
    paths = package_paths(files)
    groups = components(graph(parse(files), paths))
    return [Found("import-cycle", " ".join(g), 1, f"modules import each other: {', '.join(g)}") for g in groups]


def layer_of(module: str) -> int:
    """The layer rank of a module, by its top-level name; -1 when unlisted."""
    top = module.split(".")[1] if "." in module else ""
    return next((i for i, names in enumerate(LAYERS) if top in names), -1)


def check_layers(files: Files) -> list[Found]:
    """A module importing a module of a higher layer."""
    paths = package_paths(files)
    out = []
    for module, targets in graph(parse(files), paths).items():
        if module.count(".") == 0:
            continue
        for target in sorted(targets):
            low, high = layer_of(module), layer_of(target)
            if target.count(".") and 0 <= low < high:
                out.append(Found("layer", f"{module} -> {target}", 1, f"{module} (layer {low}) imports {target} (layer {high})"))
    return out


def is_private(name: str) -> bool:
    """Whether a name is `_private` (a dunder is not)."""
    return name.startswith("_") and not name.startswith("__")


def check_private_imports(files: Files) -> list[Found]:
    """A module importing a `_private` name from another module, or reaching `module._name` through an imported module."""
    paths = package_paths(files)
    trees = parse(files)
    modules = {module_name(p) for p in paths}
    out: dict[tuple[str, str], int] = defaultdict(int)
    for path in paths:
        module, is_package = module_name(path), path.endswith("__init__.py")
        bound: set[str] = set()
        for node in ast.walk(trees[path]):
            if isinstance(node, ast.ImportFrom):
                base = absolute(node, module, is_package)
                for alias in node.names:
                    if f"{base}.{alias.name}" in modules:
                        bound.add(alias.asname or alias.name)
                    elif is_private(alias.name) and base in modules and base != module:
                        out[(path, f"{base}.{alias.name}")] += 1
            elif isinstance(node, ast.Import):
                bound |= {a.asname for a in node.names if a.asname and a.name in modules}
        for node in ast.walk(trees[path]):
            if (
                isinstance(node, ast.Attribute)
                and is_private(node.attr)
                and isinstance(node.value, ast.Name)
                and node.value.id in bound
            ):
                out[(path, f"{node.value.id}.{node.attr}")] += 1
    return [
        Found("private-import", f"{p}::{n}", c, f"{p} uses the private name {n} of another module")
        for (p, n), c in sorted(out.items())
    ]


def check_module_size(files: Files) -> list[Found]:
    """A package module longer than the limit."""
    return [
        Found("module-size", p, n, f"{p} has {n} lines (limit {MODULE_LINES})")
        for p in package_paths(files)
        if (n := files[p].count("\n") + 1) > MODULE_LINES
    ]


def check_engine_branches(files: Files) -> list[Found]:
    """A comparison with an engine name outside the engine tables."""
    out: dict[tuple[str, str], int] = defaultdict(int)
    for path in package_paths(files):
        if path.endswith(ENGINE_TABLES):
            continue
        tree = ast.parse(files[path])
        for scope, node in scoped(tree):
            if isinstance(node, ast.Compare) and any(is_engine(side) for side in [node.left, *node.comparators]):
                out[(path, scope)] += 1
    return [
        Found("engine-branch", f"{p}::{s}", c, f"{p}::{s} branches on an engine name outside the engine table")
        for (p, s), c in sorted(out.items())
    ]


def is_engine(node: ast.AST) -> bool:
    """Whether a node is an engine name or a collection holding one."""
    if isinstance(node, ast.Constant):
        return isinstance(node.value, str) and node.value in ENGINE_NAMES
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        return any(is_engine(e) for e in node.elts)
    return False


def scoped(tree: ast.AST):
    """(enclosing function or `<module>`, node) for every node."""

    def go(node: ast.AST, scope: str):
        """Walk one level down, carrying the scope name."""
        for child in ast.iter_child_nodes(node):
            inner = f"{scope}.{child.name}" if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else scope
            yield inner, child
            yield from go(child, inner)

    yield from go(tree, "<module>")


def significant(text: str) -> list[tuple[int, str]]:
    """(line number, stripped line) for the lines that can be copied meaningfully: no imports, decorators, closers or blanks."""
    out = []
    for number, raw in enumerate(text.split("\n"), 1):
        line = raw.strip()
        if len(line) <= 4 or line.startswith(("#", "@", "import ", "from ", '"""', "'''", "assert False")):
            continue
        out.append((number, line))
    return out


def duplicates(files: Files, paths: list[str], window: int, check: str) -> list[Found]:
    """Runs of `window` identical significant lines found in two places, counted per pair of files."""
    seen: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for path in paths:
        lines = significant(files[path])
        for start in range(len(lines) - window + 1):
            chunk = [line for _, line in lines[start : start + window]]
            if sum(map(len, chunk)) >= WINDOW_CHARS:
                seen[chr(10).join(chunk)].append((path, lines[start][0]))
    pairs: dict[str, set[tuple[str, int]]] = defaultdict(set)
    for places in seen.values():
        for i, (a, na) in enumerate(places):
            for b, nb in places[i + 1 :]:
                if a != b or abs(na - nb) >= window:
                    pairs[" | ".join(sorted((a, b)))].add((a, na))
    return [
        Found(check, key, len(starts), f"{key}: {len(starts)} duplicated windows of {window} lines")
        for key, starts in sorted(pairs.items())
    ]


def check_package_duplicates(files: Files) -> list[Found]:
    """Code copied between package modules."""
    return duplicates(files, package_paths(files), WINDOW["package"], "package-duplicate")


def check_test_duplicates(files: Files) -> list[Found]:
    """Code copied between test modules."""
    return duplicates(files, test_paths(files), WINDOW["tests"], "test-duplicate")


def test_paths(files: Files) -> list[str]:
    """The paths of the test modules."""
    return sorted(p for p in files if p.startswith("tests/") and p.endswith(".py") and Path(p).name.startswith("test_"))


def asserting_helpers(trees: dict[str, ast.Module]) -> set[str]:
    """The names of the functions under tests/ that hold a verdict, so a test calling one verifies something."""
    helpers: set[str] = set()
    functions = [
        n
        for p, t in trees.items()
        if p.startswith("tests/")
        for n in ast.walk(t)
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    ]
    changed = True
    while changed:
        changed = False
        for fn in functions:
            if fn.name not in helpers and gives_verdict(fn, helpers):
                helpers.add(fn.name)
                changed = True
    return helpers


def called_name(call: ast.Call) -> str:
    """The last name of what a call calls."""
    f = call.func
    return f.attr if isinstance(f, ast.Attribute) else f.id if isinstance(f, ast.Name) else ""


def gives_verdict(fn: ast.AST, helpers: set[str]) -> bool:
    """Whether a function asserts, expects an exception, raises AssertionError or calls something that does."""
    for node in ast.walk(fn):
        if isinstance(node, ast.Assert):
            return True
        if isinstance(node, ast.Raise) and "AssertionError" in ast.dump(node):
            return True
        if isinstance(node, ast.Call):
            name = called_name(node)
            if name in PYTEST_VERDICTS or name in helpers or name.startswith(("assert", "_assert")):
                return True
    return False


def tests_of(tree: ast.Module) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    """The test functions of a module: top-level `test_*` and methods of `Test*` classes."""
    out = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_"):
            out.append(node)
    return out


def check_empty_tests(files: Files) -> list[Found]:
    """A test function with no assertion, no expected exception and no call to a helper that holds one."""
    trees = parse({p: files[p] for p in files if p.startswith("tests/")})
    helpers = asserting_helpers(trees)
    return [
        Found("empty-test", f"{p}::{fn.name}", 1, f"{p}::{fn.name} checks nothing")
        for p in test_paths(files)
        for fn in tests_of(trees[p])
        if not gives_verdict(fn, helpers - {fn.name})
    ]


def always_true(test: ast.expr) -> bool:
    """Whether an assert's condition holds whatever the code does."""
    if isinstance(test, ast.Constant):
        return bool(test.value)
    if isinstance(test, ast.Tuple):
        return bool(test.elts)
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        return isinstance(test.operand, ast.Constant) and not test.operand.value
    if isinstance(test, ast.BoolOp) and isinstance(test.op, ast.Or):
        return any(always_true(v) for v in test.values)
    if isinstance(test, ast.BoolOp):
        return all(always_true(v) for v in test.values)
    if isinstance(test, ast.Compare) and len(test.ops) == 1 and isinstance(test.ops[0], (ast.Eq, ast.Is, ast.LtE, ast.GtE)):
        return ast.dump(test.left) == ast.dump(test.comparators[0])
    if isinstance(test, ast.Call) and called_name(test) == "isinstance" and len(test.args) == 2:
        return isinstance(test.args[1], ast.Name) and test.args[1].id == "object"
    return False


def check_vacuous_asserts(files: Files) -> list[Found]:
    """An assert that cannot fail."""
    out: dict[tuple[str, str], int] = defaultdict(int)
    for path in test_paths(files):
        for fn in tests_of(ast.parse(files[path])):
            for node in ast.walk(fn):
                if isinstance(node, ast.Assert) and always_true(node.test):
                    out[(path, fn.name)] += 1
    return [
        Found("vacuous-assert", f"{p}::{n}", c, f"{p}::{n} asserts something that cannot fail")
        for (p, n), c in sorted(out.items())
    ]


def is_message(node: ast.AST) -> bool:
    """Whether a node is a sentence-sized string literal: the exact text of a message."""
    if isinstance(node, ast.JoinedStr):
        text = "".join(v.value for v in node.values if isinstance(v, ast.Constant) and isinstance(v.value, str))
    elif isinstance(node, ast.Constant) and isinstance(node.value, str):
        text = node.value
    else:
        return False
    return len(text) >= EXACT_TEXT_CHARS and len(text.split()) >= EXACT_TEXT_WORDS


def exact_text_hits(fn: ast.AST) -> int:
    """How many assertions in a function pin a whole message: `==` / `!=` against a sentence, or `match=` with one."""
    hits = 0
    for node in ast.walk(fn):
        if isinstance(node, ast.Assert):
            for cmp in (n for n in ast.walk(node.test) if isinstance(n, ast.Compare)):
                if any(isinstance(op, (ast.Eq, ast.NotEq)) for op in cmp.ops) and any(
                    is_message(s) for s in [cmp.left, *cmp.comparators]
                ):
                    hits += 1
        elif isinstance(node, ast.Call) and called_name(node) in {"raises", "warns"}:
            hits += sum(1 for kw in node.keywords if kw.arg == "match" and is_message(kw.value))
    return hits


def check_exact_text(files: Files) -> list[Found]:
    """A test that pins the exact text of a message."""
    out = []
    for path in test_paths(files):
        count = sum(exact_text_hits(fn) for fn in tests_of(ast.parse(files[path])))
        if count:
            out.append(Found("exact-text", path, count, f"{path} pins the exact text of {count} messages"))
    return out


LIMIT_NOQA = re.compile(r"noqa:[^\n]*\b(?:PLR091[0-5]|C901)\b")


def measures(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> dict[str, int]:
    """What ruff's size limits bound in one function: arguments, returns, branches, statements and complexity."""
    a = fn.args
    nodes = [n for stmt in fn.body for n in ast.walk(stmt)]
    branching = (ast.If, ast.For, ast.AsyncFor, ast.While, ast.ExceptHandler, ast.IfExp, ast.comprehension, ast.match_case)
    return {
        "args": len(a.posonlyargs) + len(a.args) + len(a.kwonlyargs) + bool(a.vararg) + bool(a.kwarg),
        "returns": sum(isinstance(n, ast.Return) for n in nodes),
        "branches": sum(isinstance(n, (ast.If, ast.For, ast.AsyncFor, ast.While, ast.Try, ast.ExceptHandler)) for n in nodes),
        "statements": sum(isinstance(n, ast.stmt) for n in nodes),
        "complexity": 1
        + sum(isinstance(n, branching) for n in nodes)
        + sum(len(n.values) - 1 for n in nodes if isinstance(n, ast.BoolOp)),
    }


def check_limit_exceptions(files: Files) -> list[Found]:
    """The size of each function that switches a ruff size limit off with `noqa`: it may only shrink."""
    out = []
    for path in package_paths(files):
        lines = files[path].split("\n")
        for scope, node in scoped(ast.parse(files[path])):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            header = "\n".join(lines[node.lineno - 1 : node.body[0].lineno - 1])
            if not LIMIT_NOQA.search(header):
                continue
            for name, value in measures(node).items():
                out.append(Found("function-limit", f"{path}::{scope}::{name}", value, f"{path}::{scope} has {name} {value}"))
    return out


CHECKS = (
    check_cycles,
    check_layers,
    check_private_imports,
    check_module_size,
    check_engine_branches,
    check_package_duplicates,
    check_test_duplicates,
    check_empty_tests,
    check_vacuous_asserts,
    check_exact_text,
    check_limit_exceptions,
)


def run_checks(files: Files) -> list[Found]:
    """Every violation of every check."""
    return [found for check in CHECKS for found in check(files)]


def as_baseline(found: list[Found]) -> dict[str, dict[str, int]]:
    """The violations as {check: {key: amount}}."""
    out: dict[str, dict[str, int]] = defaultdict(dict)
    for f in found:
        out[f.check][f.key] = f.amount
    return {c: dict(sorted(v.items())) for c, v in sorted(out.items())}


def compare(found: list[Found], baseline: dict[str, dict[str, int]]) -> list[str]:
    """Failures: a violation over its baseline amount, and a baseline amount the code no longer needs."""
    problems = []
    for f in found:
        allowed = baseline.get(f.check, {}).get(f.key, 0)
        if f.amount > allowed:
            problems.append(f"NEW  [{f.check}] {f.message} (allowed {allowed}, found {f.amount})")
    now = {(f.check, f.key): f.amount for f in found}
    for check, keys in baseline.items():
        for key, allowed in keys.items():
            if now.get((check, key), 0) < allowed:
                problems.append(
                    f"STALE [{check}] {key}: baseline {allowed}, found {now.get((check, key), 0)}; run `python3 dev/arch_guard.py --shrink`"
                )
    return problems


def growth(base: dict[str, dict[str, int]], head: dict[str, dict[str, int]]) -> list[str]:
    """Baseline entries that are new or larger than on the base: the baseline may only shrink; a check the base has no section for starts here."""
    return [
        f"GROWN [{check}] {key}: {base[check].get(key, 0)} -> {amount}"
        for check, keys in head.items()
        if check in base
        for key, amount in keys.items()
        if amount > base[check].get(key, 0)
    ]


def read_files(root: Path) -> Files:
    """Every tracked-looking Python file of the package and of tests/, by repo-relative path."""
    paths = [*(root / PACKAGE).rglob("*.py"), *(root / "tests").rglob("*.py")]
    return {p.relative_to(root).as_posix(): p.read_text() for p in sorted(paths) if "__pycache__" not in p.parts}


def baseline_at(ref: str) -> dict[str, dict[str, int]] | None:
    """The baseline as it is on a git ref, or None when the ref or the file is missing."""
    done = subprocess.run(["git", "show", f"{ref}:dev/arch_baseline.json"], cwd=ROOT, capture_output=True, text=True)
    return json.loads(done.stdout) if done.returncode == 0 else None


def main(argv: list[str]) -> int:
    """Run the guard; `--shrink` rewrites the baseline down, `--base REF` fails a baseline that grew against REF."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shrink", action="store_true", help="lower the baseline to what the code needs; never raises it")
    parser.add_argument("--init", action="store_true", help="write the first baseline from the current violations")
    parser.add_argument("--base", help="a git ref whose baseline the current one may not exceed")
    args = parser.parse_args(argv)
    found = run_checks(read_files(ROOT))
    current = as_baseline(found)
    if args.init:
        BASELINE.write_text(json.dumps(current, indent=1) + "\n")
        return 0
    baseline = json.loads(BASELINE.read_text())
    if args.shrink:
        grown = growth(baseline, current)
        if grown:
            print(
                "\n".join(["the code has violations the baseline does not allow; fix them, the baseline does not grow:", *grown])
            )
            return 1
        BASELINE.write_text(json.dumps(current, indent=1) + "\n")
        return 0
    problems = compare(found, baseline)
    if args.base and (base := baseline_at(args.base)) is not None:
        problems += growth(base, baseline)
    print("\n".join(problems) if problems else "arch_guard: ok")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
