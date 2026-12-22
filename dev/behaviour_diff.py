"""python dev/behaviour_diff.py BEFORE AFTER [--tests REF] [--out DIR]: snapshot the behaviour of two commits on the same inputs and print what differs; exit 0 and no output when nothing does."""

from __future__ import annotations

import argparse
import difflib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECRET_NAME = re.compile(r"(PASSWORD|SECRET|TOKEN|KEY|CREDENTIAL|AUTH)", re.IGNORECASE)
VOLATILE = ((re.compile(r"\b[0-9a-f]{32}\b"), "<hex32>"), (re.compile(r"\d{4}-\d\d-\d\dT[\d:.]+(?:\+00:00|Z)?"), "<time>"))
KEPT_ENV = ("PATH", "LANG", "LC_ALL", "VIRTUAL_ENV", "SYSTEMROOT")


def snapshot_scripts() -> list[Path]:
    """The snapshot scripts of this checkout: every dev/behaviour_snapshot*.py, in name order."""
    return sorted((ROOT / "dev").glob("behaviour_snapshot*.py"))


def clean_env(home: Path) -> dict[str, str]:
    """The environment a snapshot runs in: a short list of names and a throwaway home, never the caller's secrets."""
    env = {name: os.environ[name] for name in KEPT_ENV if name in os.environ}
    return {**env, "HOME": str(home), "TMPDIR": str(home), "AIRFLOW_HOME": str(home / "airflow"), "PYTHONDONTWRITEBYTECODE": "1"}


def redact(text: str, environ: dict[str, str]) -> str:
    """`text` with every value of a secret-named variable of `environ` replaced."""
    for name, value in environ.items():
        if SECRET_NAME.search(name) and len(value) >= 4:
            text = text.replace(value, "<secret>")
    return text


def steady(text: str) -> str:
    """`text` with the values that change on every run (random markers, clock times) replaced."""
    for pattern, mark in VOLATILE:
        text = pattern.sub(mark, text)
    return text


def checkout(ref: str, target: Path) -> Path:
    """A detached worktree of `ref` under `target`."""
    subprocess.run(
        ["git", "-C", str(ROOT), "worktree", "add", "--detach", "--force", str(target), ref], check=True, capture_output=True
    )
    return target


def take(script: Path, root: Path, tests: Path, out: Path, env: dict[str, str]) -> str:
    """Run one snapshot script against a checkout; the text of the JSON it wrote, secrets redacted."""
    done = subprocess.run(
        [sys.executable, "-I", str(script), str(root), str(out), str(tests)], env=env, capture_output=True, text=True, cwd=root
    )
    if done.returncode:
        raise SystemExit(f"behaviour_diff: {script.name} failed on {root.name}:\n{redact(done.stderr[-2000:], dict(os.environ))}")
    return steady(redact(json.dumps(json.loads(out.read_text()), indent=1, sort_keys=True), dict(os.environ)))


def unified(name: str, before: str, after: str) -> list[str]:
    """The unified diff lines of two snapshot texts, none when they are equal."""
    return list(
        difflib.unified_diff(before.splitlines(), after.splitlines(), f"before/{name}", f"after/{name}", lineterm="", n=2)
    )


def main(argv: list[str] | None = None) -> int:
    """Snapshot BEFORE and AFTER with every dev/behaviour_snapshot*.py and print the differences."""
    ap = argparse.ArgumentParser(prog="dev/behaviour_diff.py", description=__doc__.splitlines()[0])
    ap.add_argument("before")
    ap.add_argument("after")
    ap.add_argument("--tests", default=None, help="the commit whose tests/ both snapshots use as their inputs (default: BEFORE)")
    ap.add_argument("--out", type=Path, default=None, help="keep the snapshots of both commits in this folder")
    args = ap.parse_args(argv)
    scripts = snapshot_scripts()
    if not scripts:
        raise SystemExit("behaviour_diff: no dev/behaviour_snapshot*.py in this checkout")
    lines: list[str] = []
    with tempfile.TemporaryDirectory(prefix="behaviour-diff-") as scratch:
        base = Path(scratch)
        trees = {
            label: checkout(ref, base / label)
            for label, ref in (("before", args.before), ("after", args.after), ("tests", args.tests or args.before))
        }
        try:
            env = clean_env(base / "home")
            (base / "home").mkdir()
            for script in scripts:
                texts = {}
                try:
                    for label in ("before", "after"):
                        out = base / f"{script.stem}.{label}.json"
                        texts[label] = take(script, trees[label], trees["tests"] / "tests", out, env)
                        if args.out:
                            args.out.mkdir(parents=True, exist_ok=True)
                            (args.out / f"{script.stem}.{label}.json").write_text(texts[label])
                except SystemExit as error:
                    lines.append(f"NOT COMPARED {script.stem}: {str(error).splitlines()[-1]}")
                    continue
                lines += unified(script.stem, texts["before"], texts["after"])
        finally:
            for tree in trees.values():
                subprocess.run(["git", "-C", str(ROOT), "worktree", "remove", "--force", str(tree)], capture_output=True)
    print("\n".join(lines))
    return 1 if lines else 0


if __name__ == "__main__":
    sys.exit(main())
