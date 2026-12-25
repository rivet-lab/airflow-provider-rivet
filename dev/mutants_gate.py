"""The mutation gate of CI (docs/development.md, "Mutation testing"); run inside the project environment.

    python dev/mutants_gate.py mode [BASE]           # targeted / none: what a pull request runs (docs/development.md policy)
    python dev/mutants_gate.py changed [BASE]        # the mutmut name globs of the functions `git diff BASE...HEAD` touches
    python dev/mutants_gate.py pr [BASE]             # run those mutants; fail on any that is not killed
    python dev/mutants_gate.py full                  # run every mutant; fail when more survive than `.mutmut-ratchet`
    python dev/mutants_gate.py full OUT --shard D    # one of ten shards (mutant numbers ending in D); survivors to OUT
    python dev/mutants_gate.py ratchet DIR           # the ten shard files under DIR, judged against the ratchet
    python dev/mutants_gate.py pr [BASE] --shard I --of K  # the PR gate, one of K shards (mutant numbers N with N % K == I)
    python dev/mutants_gate.py plan [BASE]           # what a PR runs: `mode=`, `mutants=`, `shards=` lines for GITHUB_OUTPUT

CI runs the shards in parallel: a mutant of a function every test passes through (`Session.step`) runs the whole
suite when it survives, so one runner would need most of a day for the package.

A mutant "survives" here when mutmut reports anything but `killed`: `survived`, `no tests`, `timeout`,
`suspicious`, a crash. A timeout is not a detection: it is a loop or a wait no test bounds.
"""

from __future__ import annotations

import ast
import fnmatch
import functools
import io
import json
import os
import re
import subprocess
import sys
import textwrap
import tokenize
from importlib import metadata
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mutants_cache as kept

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "airflow_provider_rivet"
RATCHET = ROOT / ".mutmut-ratchet"
MUTMUT = [sys.executable, "-m", "mutmut"]
HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout


def changed_files(base: str) -> list[str]:
    """Every path the diff from the merge base adds, changes or deletes."""
    return [p for p in git("diff", "--name-only", "--no-renames", f"{base}...HEAD").splitlines() if p]


def changed_lines(base: str, spec: str = f"{PACKAGE}/*.py") -> dict[str, set[int]]:
    """Lines of HEAD's files under `spec` that the diff from the merge base adds or changes; a pure deletion marks the
    line after it, so a function whose line was only removed is still touched."""
    diff = git("diff", "--unified=0", "--no-color", "--no-renames", f"{base}...HEAD", "--", spec)
    lines: dict[str, set[int]] = {}
    path = None
    for line in diff.splitlines():
        if line.startswith("+++ "):
            path = None if line == "+++ /dev/null" else line[len("+++ b/") :]
        elif path and (hunk := HUNK.match(line)):
            start, count = int(hunk[1]), int(hunk[2] if hunk[2] is not None else 1)
            lines.setdefault(path, set()).update(range(start, start + max(count, 1)))
    return lines


def package_functions(tree: ast.Module) -> list[tuple[str, str | None, ast.FunctionDef | ast.AsyncFunctionDef]]:
    """(mutmut's name, the class it is a method of, the node) of every function mutmut mutates in one module: top-level
    functions (`x_name`) and methods (`xǁClassǁname`); a nested function belongs to its enclosing one."""
    found = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            found.append((f"x_{node.name}", None, node))
        elif isinstance(node, ast.ClassDef):
            found += [
                (f"xǁ{node.name}ǁ{item.name}", node.name, item)
                for item in node.body
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef)
            ]
    return found


def span(node: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[int, int]:
    """First line (decorators included) and last line of a function."""
    first = min([node.lineno, *(d.lineno for d in node.decorator_list)])
    return first, node.end_lineno or node.lineno


def mangled_functions(path: str) -> list[tuple[str, int, int]]:
    """(mutmut's name, first line, last line) of every function mutmut mutates in one file, decorators included."""
    tree = ast.parse((ROOT / path).read_text(), filename=path)
    return [(name, *span(node)) for name, _, node in package_functions(tree)]


def fingerprint(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """A function as the interpreter reads it: name, decorators, arguments and body, with no positions, comments or layout."""
    return ast.dump(node, include_attributes=False)


def functions_at(ref: str) -> dict[tuple[str | None, str], set[str]]:
    """{(class, name): fingerprints} of every function of the package's modules as they are at `ref`, whichever file holds them."""
    found: dict[tuple[str | None, str], set[str]] = {}
    for path in git("ls-tree", "-r", "--name-only", ref, "--", f"{PACKAGE}/").splitlines():
        if not path.endswith(".py"):
            continue
        for _, cls, node in package_functions(ast.parse(git("show", f"{ref}:{path}"))):
            found.setdefault((cls, node.name), set()).add(fingerprint(node))
    return found


def mode(base: str) -> tuple[str, list[str]]:
    """`targeted` or `none` for a pull request, and why (docs/development.md, "Mutation testing"). A pull request never gets the
    full run: that one is a run on demand."""
    touched = [f for f in changed_files(base) if f.startswith(f"{PACKAGE}/") and f.endswith(".py")]
    return ("targeted", [f"{f} changed" for f in touched]) if touched else ("none", [f"no {PACKAGE}/ code changed"])


def touched_functions(base: str) -> list[tuple[str, bool]]:
    """(`<module>.<mangled function>__mutmut_*`, moved) for every function the diff touches; `moved` when the same function
    (name, class, decorators, arguments, body) is in the package at the merge base, in whatever file: it was only carried to
    another place, and its mutants were graded where it was."""
    before = functions_at(git("merge-base", base, "HEAD").strip())
    touched = []
    for path, lines in sorted(changed_lines(base).items()):
        if not (ROOT / path).is_file():
            continue
        module = path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")
        for name, cls, node in package_functions(ast.parse((ROOT / path).read_text(), filename=path)):
            first, last = span(node)
            if lines & set(range(first, last + 1)):
                moved = fingerprint(node) in before.get((cls, node.name), set())
                touched.append((f"{module}.{name}__mutmut_*", moved))
    return touched


def changed_globs(base: str) -> list[str]:
    """`<module>.<mangled function>__mutmut_*` for every function the diff touches and did not only move."""
    return [glob for glob, moved in touched_functions(base) if not moved]


PROGRESS = re.compile(r"(\d+)/(\d+)(?=\s)")


def statuses() -> dict[str, str]:
    """Every mutant mutmut generated, with its status (`not checked` until a run grades it), from mutants/*.meta."""
    from mutmut.stats import status_by_exit_code

    found = {}
    for meta in sorted((ROOT / "mutants" / PACKAGE).rglob("*.meta")):
        for name, code in json.loads(meta.read_text())["exit_code_by_key"].items():
            found[name] = status_by_exit_code[code]
    return found


def matching(names, globs: list[str]) -> list[str]:
    return [n for n in names if any(fnmatch.fnmatchcase(n, g) for g in globs)]


def mutmut_env() -> dict[str, str]:
    """The environment mutmut runs in: `dev/` on the path for the isolation plugin, the rivet checkout as an absolute path."""
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [str(ROOT / "dev"), os.environ.get("PYTHONPATH")]))}
    if env.get("RIVET_SRC"):
        env["RIVET_SRC"] = str((ROOT / env["RIVET_SRC"]).resolve())
    return env


def run_mutmut(args: list[str], label: str = "", globs: list[str] | None = None) -> subprocess.CompletedProcess:
    """`mutmut run ...` with the project's own settings (`[tool.mutmut]`, `dev/` for the isolation plugin).

    With `globs`, once mutmut has generated its mutants this prints how many of all of them the run covers, and
    mutmut's progress `done/total` (total = every mutant of the package) is shown against that number instead."""
    env = mutmut_env()
    children = os.environ.get("MUTANTS_MAX_CHILDREN")
    argv = [*MUTMUT, "run", *(["--max-children", children] if children else []), *args]
    print("+", " ".join(argv), flush=True)
    proc = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    seen, pending, count = [], "", None
    for chunk in iter(lambda: proc.stdout.read(4096), ""):  # streamed: a full run is silent for an hour otherwise
        seen.append(chunk)
        pending += chunk
        *lines, pending = re.split(r"(\r|\n)", pending + "\x00")
        pending = pending[:-1]
        out = []
        for piece in lines:
            if globs is not None and count is None and "files mutated" in piece:
                every = statuses()
                count = len(matching(every, globs))
                out.append(f"{piece}\nmutation gate: {label}: {count} of {len(every)} mutants\n")
                continue
            if count is not None and PROGRESS.search(piece) and "\U0001f389" in piece:
                piece = f"{label}: " + PROGRESS.sub(lambda m, n=count: f"{m[1]}/{n}", piece, count=1)
            out.append(piece)
        sys.stdout.write("".join(out))
        sys.stdout.flush()
    sys.stdout.write(pending)
    return subprocess.CompletedProcess(argv, proc.wait(), "".join(seen)[-20000:], "")


def tally(globs: list[str], label: str) -> tuple[dict[str, str], list[str], int]:
    """(not-killed mutants by name, the names graded, how many were killed) of the run's mutants; printed."""
    graded = {n: s for n, s in statuses().items() if any(fnmatch.fnmatchcase(n, g) for g in globs)}
    tested = sorted(n for n, s in graded.items() if s != "not checked")
    killed = sum(1 for s in graded.values() if s == "killed")
    left = {n: s for n, s in graded.items() if s != "killed"}
    print(f"mutation gate: {label}: tested {len(tested)}, killed {killed}, not killed {len(left)}", flush=True)
    return left, tested, killed


def show(names: list[str]) -> None:
    """The diff of each named mutant."""
    for name in names:
        print(subprocess.run([*MUTMUT, "show", name], cwd=ROOT, capture_output=True, text=True).stdout, flush=True)


def sharded(globs: list[str], shard: int | None) -> list[str]:
    """The globs narrowed to one of ten shards: the mutants whose number ends in the shard's digit."""
    return globs if shard is None else [f"{g}{shard}" for g in globs]


@functools.lru_cache(maxsize=256)
def mutated_sources(path: Path, stamp: int) -> dict[str, list[str]]:
    """The lines of every function of one file of mutmut's tree, by name; read once per version of the file (`stamp`)."""
    text = path.read_text()
    return {
        node.name: ast.get_source_segment(text, node).splitlines()
        for node in ast.walk(ast.parse(text))
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and "__mutmut_" in node.name
    }


def mutant_copies(name: str) -> tuple[str, str, list[str] | None, list[str] | None] | None:
    """(source path, mutmut's function name, the function's `__mutmut_orig` lines, the mutant's lines) in mutmut's
    tree; a copy it cannot find is `None`, the whole answer `None` when the file is not there."""
    *modules, mangled = name.rpartition("__mutmut_")[0].partition(".")[2].split(".")
    path = f"{PACKAGE}/{'/'.join(modules) or '__init__'}.py"
    mutated = ROOT / "mutants" / path
    if not mutated.is_file():
        return None
    found = mutated_sources(mutated, mutated.stat().st_mtime_ns)
    return path, mangled, found.get(f"{mangled}__mutmut_orig"), found.get(f"{mangled}__mutmut_{name.rpartition('__mutmut_')[2]}")


def text_only(name: str) -> bool:
    """Whether the mutant only rewrites prose (token 1, the function's own name, differs between the copies and is skipped): a string literal with a space in it, or the text of an f-string (a message,
    a log line, a fix hint). A test that pins the exact words of a message tests the wording, not the behaviour, so the
    gate leaves such a mutant alone; a single-word string (a key, a mode, a status, a flag) is not prose and still counts."""
    copies = mutant_copies(name)
    if copies is None or copies[2] is None or copies[3] is None:
        return False

    def tokens(lines: list[str]) -> list[tokenize.TokenInfo]:
        return list(tokenize.generate_tokens(io.StringIO(textwrap.dedent("\n".join(lines)) + "\n").readline))

    def prose(token: tokenize.TokenInfo) -> bool:
        return token.type == getattr(tokenize, "FSTRING_MIDDLE", -1) or (token.type == tokenize.STRING and " " in token.string)

    try:
        orig, mutant = tokens(copies[2]), tokens(copies[3])
    except (tokenize.TokenError, IndentationError, SyntaxError):
        return False
    if len(orig) != len(mutant):
        return False
    differ = [
        (a, b) for i, (a, b) in enumerate(zip(orig, mutant, strict=True)) if i != 1 and (a.type, a.string) != (b.type, b.string)
    ]
    return bool(differ) and all(a.type == b.type and prose(a) for a, b in differ)


def mutated_line(name: str) -> tuple[str, int] | None:
    """(source path, line) a mutant changes: the first line where its function in mutmut's tree differs from the
    function's `__mutmut_orig` copy, counted from the function's `def` in the source (mutmut copies the body as written).
    `None` when the copies cannot be found."""
    copies = mutant_copies(name)
    if copies is None:
        return None
    path, mangled, orig, mutant = copies
    tree = ast.parse((ROOT / path).read_text())
    defs = {f"x_{n.name}": n.lineno for n in tree.body if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)}
    defs |= {
        f"xǁ{c.name}ǁ{n.name}": n.lineno
        for c in tree.body
        if isinstance(c, ast.ClassDef)
        for n in c.body
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    first = defs.get(mangled)  # the `def` line, below any decorator
    if orig is None or mutant is None or first is None:
        return None
    offset = next((i for i, (a, b) in enumerate(zip(orig[1:], mutant[1:], strict=False), 1) if a != b), len(orig) - 1)
    return path, first + offset


GENERATE = """
import os
from mutmut.__main__ import copy_also_copy_files, copy_src_dir, create_mutants, setup_source_paths, store_lines_covered_by_tests
from mutmut.mutation.trampoline import set_mutant_under_test
set_mutant_under_test("mutant_generation")
os.makedirs("mutants", exist_ok=True)
copy_src_dir()
copy_also_copy_files()
setup_source_paths()
store_lines_covered_by_tests()
create_mutants(os.cpu_count() or 2)
"""


def generate_mutants() -> None:
    """Write mutmut's mutants (`mutants/`) without running a test: the step `mutmut run` starts with, so a mutant's line is
    known before any is run."""
    subprocess.run([sys.executable, "-c", GENERATE], cwd=ROOT, env=mutmut_env(), check=True, capture_output=True)


def on_changed_lines(globs: list[str], changed: dict[str, set[int]]) -> list[str]:
    """The mutants of the globs that can fail the gate: those on a line the diff changed, and those whose line is not known,
    less those that only rewrite the words of a message (the gate never holds one to a test)."""
    names = matching(statuses(), globs)
    return sorted(
        n for n in names if ((at := mutated_line(n)) is None or at[1] in changed.get(at[0], set())) and not text_only(n)
    )


PER_SHARD = 15
SHARDS = 10


def shard_count(mutants: int) -> int:
    """How many shards a pull request's mutants get: about `PER_SHARD` each, at least one, at most `SHARDS`."""
    return min(SHARDS, max(1, -(-mutants // PER_SHARD)))


def of_shard(names: list[str], shard: int | None, of: int = SHARDS) -> list[str]:
    """The mutants whose number leaves the remainder `shard` when divided by `of` (the number's last digit for ten)."""
    return names if shard is None else [n for n in names if int(n.rpartition("__mutmut_")[2]) % of == shard]


def covering_tests(names: list[str]) -> dict[str, set[str]] | None:
    """{mutmut's function name: the tests that run it} for the functions of the mutants, as `mutmut run` measured them and
    wrote them to `mutants/mutmut-stats.json` before it ran its first mutant. `None` when there is no such file."""
    stats = ROOT / "mutants" / "mutmut-stats.json"
    if not stats.is_file():
        print("mutation gate: cache: mutmut left no test measure, the kills of this run are not kept", flush=True)
        return None
    by_function = json.loads(stats.read_text())["tests_by_mangled_function_name"]
    wanted = {n.rpartition("__mutmut_")[0] for n in names}
    return {f: {t.removeprefix("mutants/") for t in tests} for f, tests in by_function.items() if f in wanted}


def now_of(names: list[str], covering: dict[str, set[str]], cache: dict) -> dict:
    """What the cache is judged against: the print of every function, of every test that runs one of the mutants or is
    in the cache, and the mutated function of each mutant."""
    tests = {t for ts in covering.values() for t in ts} | set(cache["tests"])
    source, trees = {}, {}
    for name in names:
        copies = mutant_copies(name)
        source[name] = kept.digest(*(copies[3] or [])) if copies else "?"
    return {
        "functions": kept.function_prints(ROOT, PACKAGE, package_functions),
        "tests": {t: kept.print_of_test(ROOT, t, trees) for t in sorted(tests)},
        "source": source,
    }


def versions() -> dict[str, str]:
    """The interpreter and mutmut the run is made with."""
    return {"python": sys.version, "mutmut": metadata.version("mutmut")}


def reuse(names: list[str], file: Path | None) -> tuple[list[str], list[str], dict | None]:
    """(the mutants a previous run of this pull request killed and nothing since has put back in doubt, those to run, what
    the cache is judged against and saved from); prints how many of each and why the others run again. Without a cache
    file every mutant runs. No test is run for this: the judgment rests on what the cache recorded."""
    if file is None:
        return [], names, None
    cache, why = kept.load(file)
    env = kept.environment(ROOT, PACKAGE, versions())
    differ = sorted(k for k in env.keys() | cache["environment"].keys() if env.get(k) != cache["environment"].get(k))
    now = now_of(names, {}, cache)
    reused, rerun, reasons = kept.split(names, cache, now, not differ)
    note = why or (f"the environment changed ({', '.join(differ)})" if differ else "")
    print(
        f"mutation gate: cache: {len(reused)} of {len(names)} mutants kept from the previous run, {len(rerun)} run"
        + (f" ({note})" if note else ""),
        flush=True,
    )
    for reason, count in sorted(reasons.items(), key=lambda item: -item[1]):
        print(f"mutation gate: cache:   {count} run again: {reason}", flush=True)
    return reused, rerun, {"names": names, "cache": cache, "env": env}


def keep(file: Path, snapshot: dict, reused: list[str], killed: list[str]) -> None:
    """Save the cache of this run: the kills that stood, and those of this run with the tests `mutmut run` measured."""
    measured = covering_tests(killed) if killed else {}
    now = now_of(snapshot["names"], measured or {}, snapshot["cache"])
    kept.save(
        file,
        kept.remember(killed if measured is not None else [], now, measured or {}, snapshot["env"], snapshot["cache"], reused),
    )


def gate_pr(base: str, shard: int | None, of: int = SHARDS) -> int:
    """Run the mutants on the lines the diff changes (not those of a function it only moved); fail on any not killed:
    new or changed code ships with the tests that kill it. A mutant elsewhere in a touched function was there before the
    pull request, and is not run."""
    globs = changed_globs(base)
    if not globs:
        print(f"mutation gate: the diff from {base} touches no function of {PACKAGE}/ that it did not only move")
        return 0
    generate_mutants()
    changed = changed_lines(base)
    every = on_changed_lines(globs, changed)
    planned = os.environ.get("PLAN_MUTANTS")
    if planned is not None and int(planned) != len(every):
        print(f"mutation gate: the plan counted {planned} mutants and this shard {len(every)}: they ran different code")
        return 1
    names = of_shard(every, shard, of)
    print(
        f"mutation gate: {len(matching(statuses(), globs))} mutants in {len(globs)} touched functions, {len(every)} on changed lines"
        f"{'' if shard is None else f', {len(names)} in shard {shard} of {of}'}",
        flush=True,
    )
    if not names:
        print("mutation gate: no mutant on a changed line in this shard")
        return 0
    print("mutation gate: functions to mutate:\n  " + "\n  ".join(globs), flush=True)
    label = "PR" if shard is None else f"shard {shard} of {of}"
    cache_file = Path(path) if (path := os.environ.get("MUTANTS_CACHE")) else None
    reused, to_run, snapshot = reuse(names, cache_file)
    left: dict[str, str] = {}
    if to_run:
        done = run_mutmut(to_run, label, to_run)
        if done.returncode != 0:
            if "nothing matches" in done.stdout:
                print("mutation gate: the selected functions have no mutants in this shard")
                return 0
            print(f"mutation gate: mutmut run exited {done.returncode}")
            return 1
        left, _, _ = tally(to_run, label)
    if snapshot is not None and cache_file is not None:
        keep(cache_file, snapshot, reused, sorted(n for n in to_run if n not in left))
    where = {name: mutated_line(name) for name in left}
    red = sorted(n for n, at in where.items() if at is None or at[1] in changed.get(at[0], set()))
    if red:
        print(f"mutation gate: {len(red)} mutant(s) on changed lines not killed:")
        for name in red:
            print(f"  {left[name]:10} {name}")
        show(red)
        print("Kill each with a test (or show it is equivalent and restructure the code so no such mutant exists).")
        return 1
    print("mutation gate: every mutant on a changed line is killed")
    return 0


def read_ratchet() -> int:
    """The committed number: the first line of `.mutmut-ratchet` that is not a comment."""
    return int(next(line for line in RATCHET.read_text().splitlines() if line.strip() and not line.startswith("#")))


def judge(left: dict[str, str]) -> int:
    """Hold the not-killed mutants of the whole package to the ratchet."""
    ratchet = read_ratchet()
    by_status: dict[str, int] = {}
    for status in left.values():
        by_status[status] = by_status.get(status, 0) + 1
    print("mutation gate: not killed by status: " + ", ".join(f"{k} {v}" for k, v in sorted(by_status.items())))
    verdict = "<=" if len(left) <= ratchet else ">"
    print(f"mutation gate: survivors {len(left)} {verdict} ratchet {ratchet}")
    if len(left) > ratchet:
        print("More mutants survive than `.mutmut-ratchet` allows; kill the new ones with tests:")
        for name, status in sorted(left.items()):
            print(f"  {status:10} {name}")
        return 1
    if len(left) < ratchet:
        print(f"mutation gate: {ratchet - len(left)} fewer than the ratchet; lower `.mutmut-ratchet` to {len(left)}")
    return 0


def gate_full(shard: int | None, out: Path | None) -> int:
    """Run every mutant (of one shard); judge against the ratchet, or write the shard's account to `out`."""
    globs = sharded([f"{PACKAGE}.*__mutmut_*"], shard)
    label = "all mutants" if shard is None else f"shard {shard}"
    done = run_mutmut(globs if shard is not None else [], label, globs)
    if done.returncode != 0:
        print(f"mutation gate: mutmut run exited {done.returncode}")
        return 1
    left, tested, killed = tally(globs, label)
    if shard is None:
        return judge(left)
    assert out is not None
    every = statuses()
    doc = {
        "shard": shard,
        "total_mutants": len(every),
        "mutants": len(matching(every, globs)),
        "tested": tested,
        "killed": killed,
        "not_killed": left,
    }
    out.write_text(json.dumps(doc, indent=1, sort_keys=True))
    print(f"mutation gate: shard {shard}: account written to {out}")
    return 0


def gate_ratchet(folder: Path) -> int:
    """Check that the ten shards together graded every mutant exactly once, then judge their total."""
    docs = {}
    for path in sorted(folder.rglob("*.json")):
        doc = json.loads(path.read_text())
        docs[doc["shard"]] = doc
    if set(docs) != set(range(10)):
        print(f"mutation gate: shards {sorted(set(range(10)) - set(docs))} reported nothing; the run is incomplete")
        return 1
    print("| shard | mutants | tested | killed | not killed |\n|---|---|---|---|---|")
    for i, doc in sorted(docs.items()):
        print(f"| {i} | {doc['mutants']} | {len(doc['tested'])} | {doc['killed']} | {len(doc['not_killed'])} |")
    totals = {doc["total_mutants"] for doc in docs.values()}
    tested = [name for doc in docs.values() for name in doc["tested"]]
    total = next(iter(totals))
    print(
        f"| all | {sum(d['mutants'] for d in docs.values())} | {len(tested)} | "
        f"{sum(d['killed'] for d in docs.values())} | {sum(len(d['not_killed']) for d in docs.values())} |"
    )
    problems = []
    if len(totals) != 1:
        problems.append(f"the shards saw different totals {sorted(totals)}: they ran different code")
    if len(set(tested)) != len(tested):
        problems.append(f"{len(tested) - len(set(tested))} mutants were graded by more than one shard")
    if len(set(tested)) != total:
        problems.append(f"sum(tested) {len(set(tested))} != total mutants {total}: some mutants were graded by no shard")
    for problem in problems:
        print(f"mutation gate: {problem}")
    if problems:
        return 1
    print(f"mutation gate: sum(tested) == total mutants == {total}")
    left: dict[str, str] = {}
    for doc in docs.values():
        left.update(doc["not_killed"])
    (folder / "mutmut-survivors.txt").write_text("".join(f"{name}\n" for name in sorted(left)))
    print(f"mutation gate: the {len(left)} survivors are in {folder / 'mutmut-survivors.txt'} (for .mutmut-survivors)")
    return judge(left)


def plan(base: str) -> tuple[str, int]:
    """(`targeted` or `none`, the mutants of the touched functions on changed lines): what a pull request runs. A pull request
    with no function to mutate, or none with a mutant on a changed line, runs no shard."""
    if mode(base)[0] == "none" or not (globs := changed_globs(base)):
        return "none", 0
    generate_mutants()
    count = len(on_changed_lines(globs, changed_lines(base)))
    return ("targeted", count) if count else ("none", 0)


def main(argv: list[str]) -> int:
    shard, of = None, SHARDS
    if "--of" in argv:
        i = argv.index("--of")
        of = int(argv[i + 1])
        assert 1 <= of <= SHARDS, f"a pull request has 1-{SHARDS} shards"
        argv = argv[:i] + argv[i + 2 :]
    if "--shard" in argv:
        i = argv.index("--shard")
        shard = int(argv[i + 1])
        assert 0 <= shard < of, f"a shard is the remainder of the mutant number by {of}"
        argv = argv[:i] + argv[i + 2 :]
    mode = argv[0] if argv else ""
    if mode == "mode":
        verdict, why = globals()["mode"](argv[1] if len(argv) > 1 else "origin/main")
        print("\n".join(f"mutation gate: {w}" for w in why), file=sys.stderr)
        print(verdict)
        return 0
    if mode == "plan":
        verdict, mutants = plan(argv[1] if len(argv) > 1 else "origin/main")
        shards = list(range(shard_count(mutants))) if mutants else []
        print(f"mode={verdict}\nmutants={mutants}\nshards={json.dumps(shards)}\ncount={len(shards)}")
        return 0
    if mode == "changed":
        print("\n".join(changed_globs(argv[1] if len(argv) > 1 else "origin/main")))
        return 0
    if mode == "pr":
        return gate_pr(argv[1] if len(argv) > 1 else "origin/main", shard, of)
    if mode == "full":
        return gate_full(shard, Path(argv[1]) if len(argv) > 1 else None)
    if mode == "ratchet":
        return gate_ratchet(Path(argv[1]))
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
