"""The invocation module's file helpers at their edges: private directories and files, the atomic copy, the stderr
tail, the temp base, a plan's expiry, the names of copies and hashes, the plan inputs digest and the pruning of old
artifacts, ledgers and logs. Mutant ids (`x_<fn>` N) are the mutmut names of airflow_provider_rivet/invocation/."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from airflow_provider_rivet import fsutil, names, stderr
from airflow_provider_rivet.invocation import flow, plans, queryfiles, workspace
from airflow_provider_rivet.preflight import PreflightRefusal
from airflow_provider_rivet.reading import Reading


def mode(path: Path) -> int:
    return stat.S_IMODE(os.lstat(path).st_mode)


# --- private directories and files ----------------------------------------------------------------------------------


def test_a_private_directory_that_exists_with_another_mode_is_tightened_to_0700(tmp_path: Path) -> None:
    """_private_dir 19: an existing 0701 directory (one bit off) is made 0700."""
    (tmp_path / "a").mkdir(mode=0o701)
    os.chmod(tmp_path / "a", 0o701)
    assert fsutil._private_dir(tmp_path, "a", "b") == tmp_path / "a" / "b"
    assert (mode(tmp_path / "a"), mode(tmp_path / "a" / "b")) == (0o700, 0o700)


def test_a_private_directory_that_cannot_be_created_is_refused_with_its_code_and_cause(tmp_path: Path) -> None:
    """_private_dir 9/10/13/14/15: a file where the directory goes."""
    (tmp_path / "f").write_text("")
    with pytest.raises(PreflightRefusal) as refused:
        fsutil._private_dir(tmp_path, "f", "x")
    assert refused.value.code == "RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE"
    assert (
        str(refused.value) == f"[RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE] cannot create {tmp_path / 'f' / 'x'}: NotADirectoryError"
    )


def test_a_private_directory_that_cannot_be_tightened_is_refused_with_its_code_and_cause(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_private_dir 25-31: another user's 0755 directory cannot be chmod-ed."""
    (tmp_path / "theirs").mkdir(mode=0o755)
    os.chmod(tmp_path / "theirs", 0o755)

    def chmod(path: object, mode: int) -> None:
        raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(flow.os, "chmod", chmod)
    with pytest.raises(PreflightRefusal) as refused:
        fsutil._private_dir(tmp_path, "theirs")
    assert (
        str(refused.value) == f"[RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE] cannot make {tmp_path / 'theirs'} private: PermissionError"
    )
    assert refused.value.code == "RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE"


def test_a_private_file_is_opened_for_binary_writing_with_mode_0600(tmp_path: Path) -> None:
    """_open_private 19: the handle writes bytes; an earlier 0644 file of the name becomes 0600."""
    path = tmp_path / "err.log"
    path.write_text("old")
    os.chmod(path, 0o644)
    with fsutil._open_private(path) as handle:
        handle.write(b"new")
    assert (path.read_bytes(), mode(path)) == (b"new", 0o600)


def test_an_atomic_write_renames_a_hidden_temp_file_from_the_target_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_write_atomic 4-7: the temp file lies beside the target, named `.<name>.*`, so a reader of the directory never
    takes a partial copy for the file and the rename never crosses a file system."""
    renamed = []
    replace = os.replace
    monkeypatch.setattr(flow.os, "replace", lambda src, dst: (renamed.append(Path(src)), replace(src, dst)))
    target = tmp_path / "cfg.yaml"
    assert fsutil._write_atomic(target, b"x") == str(target)
    [src] = renamed
    assert src.parent == tmp_path and src.name.startswith(".cfg.yaml.") and target.read_bytes() == b"x"


# --- the stderr tail ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("extra", [1, 7])
def test_a_long_stderr_is_read_from_the_first_whole_line_of_its_last_tail_bytes(tmp_path: Path, extra: int) -> None:
    """The cut starts `extra` bytes into the first line, so that line is dropped; every whole line after it is read."""
    path = tmp_path / "e.log"
    first = b"x" * (extra + 3) + b"\n"
    body = first + b"second line\n" + b"y" * (stderr.STDERR_TAIL - 22) + b"\nlast\n"
    path.write_bytes(body)
    assert len(body) - stderr.STDERR_TAIL == extra
    assert stderr.tail_lines(path) == (["second line", "y" * (stderr.STDERR_TAIL - 22), "last"], False)


def test_a_cut_that_lands_on_a_newline_keeps_the_line_after_it(tmp_path: Path) -> None:
    """The window starts exactly at the first line's newline, so the line after it is whole and read."""
    path = tmp_path / "e.log"
    extra = 4
    body = b"x" * extra + b"\n" + b"second line\n" + b"y" * (stderr.STDERR_TAIL - 19) + b"\nlast\n"
    assert len(body) == stderr.STDERR_TAIL + extra
    path.write_bytes(body)
    assert stderr.tail_lines(path)[0] == ["second line", "y" * (stderr.STDERR_TAIL - 19), "last"]


def test_a_window_that_starts_a_line_keeps_that_line(tmp_path: Path) -> None:
    """The byte before the window is a newline: the window's first line is whole."""
    path = tmp_path / "e.log"
    head = b"Error: before\n"
    body = b"Error: first\n" + b"y" * (stderr.STDERR_TAIL - 13)
    path.write_bytes(head + body)
    assert stderr.tail_lines(path)[0][0] == "Error: first"


def test_a_last_line_longer_than_the_window_is_reported_as_truncated(tmp_path: Path) -> None:
    """The window holds only the middle of the last line: no whole line is left, and the reader says so."""
    path = tmp_path / "e.log"
    path.write_bytes(b"{" + b"x" * (stderr.STDERR_TAIL + 10) + b"}\n")
    assert stderr.tail_lines(path) == ([], True)


def test_a_cut_last_line_with_no_newline_in_the_window_is_dropped_not_kept(tmp_path: Path) -> None:
    """A window cut from a line with no newline after the cut holds no whole line: none is read, and it is truncated."""
    path = tmp_path / "e.log"
    path.write_bytes(b"z" * (stderr.STDERR_TAIL + 10))
    assert stderr.tail_lines(path) == ([], True)


def test_a_window_that_starts_after_a_newline_is_not_cut_even_when_the_byte_before_is_not_one(tmp_path: Path) -> None:
    """A window that begins right after a newline is whole, so it is not reported as truncated."""
    path = tmp_path / "e.log"
    path.write_bytes(b"a\n" + b" " * stderr.STDERR_TAIL)
    assert stderr.tail_lines(path) == ([" " * stderr.STDERR_TAIL], False)


def test_an_undecodable_byte_in_the_tail_is_replaced_not_raised(tmp_path: Path) -> None:
    """Invalid UTF-8 is replaced, not raised."""
    path = tmp_path / "e.log"
    path.write_bytes(b"bad \xff byte\n")
    assert stderr.tail_lines(path) == (["bad � byte"], False)


# --- the temp base --------------------------------------------------------------------------------------------------


@pytest.fixture
def temp_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(workspace.tempfile, "gettempdir", lambda: str(tmp_path))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    return tmp_path / f"rivet-airflow-{os.getuid()}"


def test_the_temp_base_is_this_users_0700_directory_when_it_exists(temp_root: Path) -> None:
    """_temp_base 13/15/18: our own 0700 directory is used as it is."""
    temp_root.mkdir(mode=0o700)
    os.chmod(temp_root, 0o700)
    assert fsutil._temp_base() == temp_root


@pytest.mark.parametrize("shape", ["file", "loose_dir", "other_owner"])
def test_a_temp_base_name_that_is_not_safely_ours_gives_a_fresh_random_directory(
    temp_root: Path, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    """_temp_base 12/20-22: a file of that name (mode 0700, ours), a 0755 directory, or another user's directory."""
    if shape == "file":
        temp_root.write_text("")
        os.chmod(temp_root, 0o700)
    else:
        temp_root.mkdir(mode=0o755)
        os.chmod(temp_root, 0o700 if shape == "other_owner" else 0o755)
    if shape == "other_owner":
        real = os.lstat
        monkeypatch.setattr(
            flow.os,
            "lstat",
            lambda p: SimpleNamespace(st_mode=real(p).st_mode, st_uid=os.getuid() + 1) if Path(p) == temp_root else real(p),
        )
    fresh = fsutil._temp_base()
    assert fresh != temp_root and fresh.parent == temp_root.parent and fresh.name.startswith("rivet-airflow-")
    assert fresh.is_dir() and mode(fresh) == 0o700


# --- a sealed plan's expiry -----------------------------------------------------------------------------------------


def write_plan(path: Path, expires: str) -> Path:
    path.write_text(json.dumps({"expires_at": expires}))
    return path


def test_a_naive_expiry_is_read_as_utc(tmp_path: Path) -> None:
    """_unexpired 16/17/18: a time without a zone is UTC, an hour ahead is unexpired, an hour ago expired."""
    ahead = (datetime.now(UTC) + timedelta(hours=1)).replace(tzinfo=None).isoformat()
    ago = (datetime.now(UTC) - timedelta(hours=1)).replace(tzinfo=None).isoformat()
    assert plans._unexpired(write_plan(tmp_path / "a.json", ahead)) is True
    assert plans._unexpired(write_plan(tmp_path / "b.json", ago)) is False


def test_a_plan_expiring_this_instant_is_expired(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_unexpired 19: `expires_at` equal to now is no longer ahead."""
    instant = datetime(2026, 10, 17, 12, 0, tzinfo=UTC)

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            return instant

    monkeypatch.setattr(plans, "datetime", Frozen)
    assert plans._unexpired(write_plan(tmp_path / "p.json", "2026-10-17T12:00:00Z")) is False
    assert plans._unexpired(write_plan(tmp_path / "q.json", "2026-10-17T12:00:00.000001Z")) is True


# --- names ----------------------------------------------------------------------------------------------------------


def test_a_copy_of_a_config_without_a_suffix_is_named_yaml(tmp_path: Path) -> None:
    """copy_name 11/12/13."""
    source = tmp_path / "rivet"
    digest = hashlib.sha256(str(source).encode()).hexdigest()[:8]
    assert queryfiles.copy_name(source) == f"rivet.{digest}.yaml"
    assert queryfiles.copy_name(tmp_path / "r.yml") == f"r.{hashlib.sha256(str(tmp_path / 'r.yml').encode()).hexdigest()[:8]}.yml"


def test_a_long_config_name_is_cut_by_bytes_so_the_copy_and_its_temp_file_fit_the_file_system(tmp_path: Path) -> None:
    """A name over 255 bytes is refused by the file system (ENAMETOOLONG); the hash keeps two long names apart."""
    for stem in ("a" * 300, "é" * 130, "日本" * 60, "a" + "é" * 130, "a" + "日本" * 60):
        source = tmp_path / f"{stem}.yaml"
        name = queryfiles.copy_name(source)
        assert len(name.encode()) <= queryfiles.COPY_NAME_BYTES, stem[:3]
        assert name.endswith(f".{hashlib.sha256(str(source).encode()).hexdigest()[:8]}.yaml")
        name.encode().decode()  # whole characters only
    first, second = tmp_path / ("a" * 300 + "1.yaml"), tmp_path / ("a" * 300 + "2.yaml")
    assert queryfiles.copy_name(first) != queryfiles.copy_name(second)
    assert queryfiles.copy_name(tmp_path / ("c" + "." + "x" * 40)).endswith(".yaml"), "an extension this long is none"
    for length, kept in ((15, True), (16, False)):  # the extension with its dot is 16 bytes, then 17
        extension = "." + "x" * length
        assert queryfiles.copy_name(tmp_path / f"c{extension}").endswith(extension if kept else ".yaml"), length
    short = tmp_path / "rivet.yaml"
    assert queryfiles.copy_name(short) == f"rivet.{hashlib.sha256(str(short).encode()).hexdigest()[:8]}.yaml", "unchanged"


def test_a_hashed_name_joins_its_parts_with_two_underscores_and_keeps_80_readable_characters() -> None:
    """hashed_name 5/11."""
    digest = hashlib.sha256(json.dumps(["a b", "c"]).encode()).hexdigest()[:12]
    assert names.hashed_name("a b", "c") == f"a_b__c-{digest}"
    long = names.hashed_name("x" * 100)
    assert long.rsplit("-", 1)[0] == "x" * 80


# --- the plan inputs digest -----------------------------------------------------------------------------------------


def plan_session(config: Path, exports: list) -> SimpleNamespace:
    return SimpleNamespace(req=SimpleNamespace(config=str(config)), pf=SimpleNamespace(config={"exports": exports}))


def test_the_plan_inputs_digest_is_16_hex_of_length_prefixed_parts(tmp_path: Path) -> None:
    """_plan_inputs 33/36: SHA-256 over each part with its length in 8 big-endian bytes, 16 hex digits."""
    config = tmp_path / "rivet.yaml"
    config.write_bytes(b"exports: []\n")
    (tmp_path / "q.sql").write_bytes(b"select 1")
    exports = [{"name": "orders", "query_file": "q.sql"}]
    digest = hashlib.sha256()
    for part in (str(config.resolve()).encode(), b"exports: []\n", b"select 1"):
        digest.update(len(part).to_bytes(8, "big") + part)
    assert plans._plan_inputs(plan_session(config, exports), "orders") == digest.hexdigest()[:16]


def test_an_unreadable_query_file_counts_as_an_empty_one(tmp_path: Path) -> None:
    """_plan_inputs 24/25: a query file that cannot be read is an empty part, the digest of an empty file."""
    config = tmp_path / "rivet.yaml"
    config.write_bytes(b"x")
    exports = [{"name": "orders", "query_file": "q.sql"}]
    missing = plans._plan_inputs(plan_session(config, exports), "orders")
    (tmp_path / "q.sql").write_bytes(b"")
    assert plans._plan_inputs(plan_session(config, exports), "orders") == missing


# --- pruning --------------------------------------------------------------------------------------------------------

NOW = 2_000_000_000.0


def aged(path: Path, body: str, mtime: float) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    os.utime(path, (mtime, mtime))
    return path


def test_pruning_uses_the_given_now_and_keeps_a_file_exactly_at_the_cutoff(tmp_path: Path) -> None:
    """_prune_stale 4/15: `now` is the given one, not the clock; a file touched exactly STALE_AFTER ago stays."""
    cutoff = NOW - fsutil.STALE_AFTER
    at_cutoff = aged(tmp_path / "crashed" / "a", "[[1, 2]]", cutoff)
    older = aged(tmp_path / "crashed" / "b", "[[1, 2]]", cutoff - 1)
    plans._prune_stale(tmp_path, now=NOW)
    assert at_cutoff.exists() and not older.exists()


def test_pruning_reads_each_kind_by_its_own_rule_and_goes_on_past_a_kept_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_prune_stale 18/24: a crashed file that is not a ledger stays (not read as a plan); after an unexpired plan
    the next expired plan is still removed."""
    real = Path.rglob
    monkeypatch.setattr(Path, "rglob", lambda self, pattern: iter(sorted(real(self, pattern))))
    old = NOW - fsutil.STALE_AFTER - 10
    not_ledger = aged(tmp_path / "crashed" / "x", '{"not": "a ledger"}', old)
    live = aged(tmp_path / "plans" / "r1" / "a.json", json.dumps({"expires_at": "2999-01-01T00:00:00Z"}), old)
    dead = aged(tmp_path / "plans" / "r1" / "b.json", json.dumps({"expires_at": "2001-01-01T00:00:00Z"}), old)
    dead2 = aged(tmp_path / "plans" / "r1" / "c.json", json.dumps({"expires_at": "2001-01-01T00:00:00Z"}), old)
    ledger = aged(tmp_path / "crashed" / "y", "[[1, 2]]", old)
    plans._prune_stale(tmp_path, now=NOW)
    assert not_ledger.exists() and live.exists() and not dead.exists() and not dead2.exists() and not ledger.exists()


def test_a_run_folder_is_removed_only_when_it_was_idle_before_the_pass(tmp_path: Path) -> None:
    """_prune_stale / _idle_folders: an empty folder touched within STALE_AFTER is a live run's (a task made it and plans
    into it next); an idle one, and one whose last expired artifact this pass removes, go; a file among them stays."""
    old = NOW - fsutil.STALE_AFTER - 10
    plan_dir = tmp_path / "plans"
    fresh, idle, emptied = plan_dir / "fresh", plan_dir / "idle", plan_dir / "emptied"
    for folder in (fresh, idle):
        folder.mkdir(parents=True)
    aged(emptied / "a.json", json.dumps({"expires_at": "2001-01-01T00:00:00Z"}), old)
    aged(plan_dir / "stray", "x", NOW)
    crashed_dir = tmp_path / "crashed" / "idle"  # only plan run folders are removed, never a folder of the crashed ledgers
    crashed_dir.mkdir(parents=True)
    for folder in (idle, emptied, crashed_dir):
        os.utime(folder, (old, old))
    os.utime(fresh, (NOW, NOW))
    plans._prune_stale(tmp_path, now=NOW)
    assert fresh.is_dir() and not idle.exists() and not emptied.exists() and (plan_dir / "stray").exists()
    assert crashed_dir.is_dir()


def test_a_folder_exactly_at_the_cutoff_is_still_live(tmp_path: Path) -> None:
    """_idle_folders: the same boundary as a file's."""
    folder = tmp_path / "plans" / "r"
    folder.mkdir(parents=True)
    cutoff = NOW - fsutil.STALE_AFTER
    os.utime(folder, (cutoff, cutoff))
    plans._prune_stale(tmp_path, now=NOW)
    assert folder.is_dir()
    os.utime(folder, (cutoff - 1, cutoff - 1))
    plans._prune_stale(tmp_path, now=NOW)
    assert not folder.exists()


def test_a_plans_folder_that_cannot_be_listed_leaves_every_run_folder_alone(tmp_path: Path) -> None:
    """_idle_folders: no folder list, no removal, no error."""
    assert fsutil._idle_folders(tmp_path / "missing", NOW) == []


def test_a_kind_that_cannot_be_listed_does_not_stop_the_other_kind_from_being_pruned(tmp_path: Path) -> None:
    """_prune_stale 16: listing `plans` fails; the old crashed ledger is still removed."""

    class Unlistable(type(tmp_path)):  # type: ignore[misc]
        def rglob(self, pattern: str, **kwargs: object):  # type: ignore[override]
            if self.name == "plans":
                raise PermissionError(13, "Permission denied")
            return super().rglob(pattern, **kwargs)

    ledger = aged(tmp_path / "crashed" / "l", "[[1, 2]]", NOW - fsutil.STALE_AFTER - 10)
    plans._prune_stale(Unlistable(tmp_path), now=NOW)
    assert not ledger.exists()


# --- result entries -------------------------------------------------------------------------------------------------


def test_entries_that_are_not_a_list_are_dropped_and_recorded() -> None:
    """Reading.entries 14: a number where the list goes."""
    read = Reading(set(), {}, "run")
    assert read.entries({"per_export": 5}, "per_export") == []
    assert read.degraded == {"result_malformed"}


def test_tightening_a_file_rivet_did_not_write_is_left_to_the_step_that_reads_it(tmp_path: Path) -> None:
    """A missing artifact is not an error here: the step that reads it reports it."""
    from airflow_provider_rivet.fsutil import _tighten

    _tighten(tmp_path / "absent.json")
    (tmp_path / "plan.json").write_text("{}")
    _tighten(tmp_path / "plan.json")
    assert (tmp_path / "plan.json").stat().st_mode & 0o777 == 0o600
