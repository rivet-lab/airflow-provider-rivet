"""The preflight at its edges, called directly: the exact text of every refusal and warning (a user reads it and acts on
it), and the behaviour the mutation run found unpinned (the PATH it searches, the marker's mode, the state directory a
CDC task on PostgreSQL state still needs, the default mode, a checkpoint in both places or in neither)."""

from __future__ import annotations

import errno
import os
import sys
from pathlib import Path

import pytest
from conftest import Rig, says

from airflow_provider_rivet.fsutil import path_exists
from airflow_provider_rivet.preflight import (
    SETUP_GUIDE,
    Preflight,
    PreflightRefusal,
    _packaged_rivet,
    check_nothing_left_beside_config,
    check_state_dir,
    ensure_marker,
    read_config_source,
    resolve_binary,
    run_preflight,
)

PG_URL = "postgresql://state:pw@state-db/rivet_state"


def pre(rig: Rig, **kw: object) -> Preflight:
    """`run_preflight` on the rig's fake binary and config, a local worker with SQLite state by default."""
    args: dict = {
        "rivet_bin": "rivet",
        "config_path": str(rig.config),
        "env": {"PATH": str(rig.bin)},
        "state_dir": str(rig.state_dir),
        "deployment": "local",
        "export": None,
        "cdc": False,
    }
    return run_preflight(**{**args, **kw})


def refusal(call: object, *args: object, **kw: object) -> str:
    """The refusal text a call raises."""
    with pytest.raises(PreflightRefusal) as info:
        call(*args, **kw)  # type: ignore[operator]
    return str(info.value)


def with_exports(rig: Rig, exports: str) -> str:
    """Replace the rig's config with one whose `exports:` block is `exports`; its path."""
    rig.config.write_text(f"source:\n  type: postgres\n  url_env: RIVET_PG_URL\n{exports}")
    return str(rig.config)


def no_rivet_cli_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("airflow_provider_rivet.preflight._packaged_rivet", lambda: None)


def test_a_missing_binary_is_refused_naming_it_and_the_path_searched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    no_rivet_cli_binary(monkeypatch)
    assert says(refusal(resolve_binary, "rivet", {"PATH": str(tmp_path)}), "rivet", "RIVET_AIRFLOW_BINARY_MISSING")
    assert says(refusal(resolve_binary, "rivet-dev", {"PATH": str(tmp_path)}), "rivet-dev", "RIVET_AIRFLOW_BINARY_MISSING")


def test_without_rivet_on_path_the_binary_the_rivet_cli_dependency_installed_is_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker started as `/venv/bin/airflow` without activating the venv has no `/venv/bin` on PATH."""
    monkeypatch.setattr("airflow_provider_rivet.preflight._packaged_rivet", lambda: "/venv/bin/rivet")
    assert resolve_binary("rivet", {"PATH": str(tmp_path)}) == "/venv/bin/rivet"
    with pytest.raises(PreflightRefusal):
        resolve_binary("/opt/rivet-dev", {"PATH": str(tmp_path)})


def test_the_packaged_binary_is_none_without_the_rivet_cli_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """The gate's stand installs the provider with --no-deps beside its own binary: no rivet_cli module."""
    monkeypatch.setitem(sys.modules, "rivet_cli", None)
    assert _packaged_rivet() is None


def test_each_state_directory_refusal_says_what_is_wrong_and_where_to_read_more(tmp_path: Path) -> None:
    assert says(refusal(check_state_dir, None), "state_dir", "RIVET_AIRFLOW_STATE_DIR_REQUIRED", str(SETUP_GUIDE))
    assert refusal(check_state_dir, "relative/dir") == (
        "[RIVET_AIRFLOW_STATE_DIR_MISSING] state directory relative/dir is not an existing absolute directory on this "
        "worker; it is never created by a task, because an empty one reads as a first run; see " + SETUP_GUIDE
    )
    locked = tmp_path / "locked"
    locked.mkdir(mode=0o500)
    assert says(refusal(check_state_dir, str(locked)), "RIVET_AIRFLOW_STATE_DIR_NOT_WRITABLE", str(locked))


def test_each_unreadable_config_is_refused_naming_the_file_and_what_is_wrong(tmp_path: Path) -> None:
    cfg = tmp_path / "c.yaml"
    cases = [
        (b"\xff\xfe", "cannot read config {}: UnicodeDecodeError"),
        (b"- a\n", "config {} is not a YAML mapping"),
        (b"exports: 5\n", "config {}: `exports` is not a list"),
        (b"exports: [1]\n", "config {}: `exports[0]` is not a mapping"),
        (b"exports:\n  - name: [1]\n", "config {}: `exports[0].name` is not a scalar"),
    ]
    for body, text in cases:
        cfg.write_bytes(body)
        assert refusal(read_config_source, str(cfg)) == "[RIVET_AIRFLOW_CONFIG_UNREADABLE] " + text.format(cfg), body


def test_an_unknown_export_and_an_unresolved_export_name_are_refused_in_words(rig: Rig) -> None:
    assert says(refusal(pre, rig, export="nope"), "nope", "RIVET_AIRFLOW_EXPORT_UNKNOWN", str(rig.config))
    cfg = with_exports(rig, "exports:\n  - name: ${WHICH}\n    mode: full\n")
    assert says(
        refusal(pre, rig, export="orders"),
        "${WHICH}",
        "${...}",
        "-p",
        "env_passthrough",
        "RIVET_AIRFLOW_CONFIG_UNRESOLVED",
        str(cfg),
    )


def test_an_unresolved_checkpoint_is_refused_naming_the_key_and_its_value(rig: Rig) -> None:
    cfg = with_exports(rig, "exports:\n  - name: s\n    mode: cdc\n    cdc:\n      checkpoint: ${CK}/s.ckpt\n")
    assert says(
        refusal(pre, rig, export="s", cdc=True),
        "${CK}/s.ckpt",
        "${...}",
        "-p",
        "env_passthrough",
        "RIVET_AIRFLOW_CONFIG_UNRESOLVED",
        "cdc.checkpoint",
        str(cfg),
    )


def test_the_pod_refusal_says_why_the_pod_cannot_hold_sqlite_state(rig: Rig) -> None:
    assert says(refusal(pre, rig, deployment="pod"), "RIVET_AIRFLOW_STATE_SQLITE_ON_POD", "RIVET_STATE_URL")


def test_a_task_beside_another_state_directory_is_refused_with_both_markers_cut_to_eight(rig: Rig) -> None:
    mine = ensure_marker(rig.state_dir)
    assert says(
        refusal(pre, rig, upstream_markers=("f" * 32,)),
        "RIVET_AIRFLOW_STATE_DIR_DIFFERS",
        str(rig.state_dir),
        str(mine[:8]),
        str(SETUP_GUIDE),
    )


def test_a_checkpoint_left_beside_the_config_is_refused_naming_the_stream_and_both_paths(rig: Rig) -> None:
    origin = rig.config.resolve().parent
    (origin / "s.ckpt").write_text("lsn")
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "s.ckpt"}}]}
    assert says(
        refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None),
        "cdc.checkpoint",
        "RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG",
        str(origin / "s.ckpt"),
        str(rig.state_dir / "s.ckpt"),
        str(SETUP_GUIDE),
    )


def unsearchable(path: Path) -> Path:
    """A directory the worker's user may not search, so any path under it cannot be statted."""
    path.mkdir()
    path.chmod(0)
    assert not os.access(path, os.X_OK), "the test runs as a user that is denied nothing"
    return path


@pytest.mark.parametrize("side", ["config", "state_dir"])
def test_a_checkpoint_path_the_worker_cannot_search_is_a_coded_refusal_naming_the_path(rig: Rig, side: str) -> None:
    """#150: `cdc.checkpoint` under an unreadable directory is `STATE_UNREADABLE`, not a raw PermissionError."""
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "ck/s.ckpt"}}]}
    locked = origin / "ck" if side == "config" else rig.state_dir / "ck"
    if side == "state_dir":
        (origin / "ck").mkdir()
        (origin / "ck" / "s.ckpt").write_text("lsn")
    try:
        unsearchable(locked)
        text = refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None)
    finally:
        locked.chmod(0o700)
    assert says(text, "RIVET_AIRFLOW_STATE_UNREADABLE", str(locked / "s.ckpt"), "13", str(locked / "s.ckpt"), str(SETUP_GUIDE))


def test_a_checkpoint_that_is_absent_or_present_in_a_readable_directory_is_unchanged(rig: Rig) -> None:
    """Unchanged neighbour of #150: readable paths, present or absent, behave as on main."""
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "ck/s.ckpt"}}]}
    check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    (origin / "ck").mkdir()
    (origin / "ck" / "s.ckpt").write_text("lsn")
    assert refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None).startswith(
        "[RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG]"
    )


def test_a_checkpoint_path_that_is_a_symlink_loop_or_under_a_file_reads_as_absent_as_before(rig: Rig) -> None:
    """Unchanged neighbour of #150: the errors that mean no file are still `absent`, not a refusal."""
    origin = rig.config.resolve().parent
    (origin / "loop").symlink_to(origin / "loop")
    (origin / "plain").write_text("x")
    for ref in ("loop", "plain/s.ckpt"):
        config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": ref}}]}
        check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
        assert path_exists(origin / ref) is False


def test_a_checkpoint_path_with_a_nul_reads_as_absent_as_on_main(rig: Rig) -> None:
    """Unchanged neighbour of #150: `stat` raises ValueError for an embedded NUL; `Path.exists` answered absent."""
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "a\0b.ckpt"}}]}
    check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    assert path_exists(rig.config.parent / "a\0b.ckpt") is False


def test_an_error_that_is_not_a_permission_one_is_refused_with_its_errno_and_without_the_permission_remedy(rig: Rig) -> None:
    """#150: the remedy "give the worker's user search permission" is printed for EACCES and EPERM only."""
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "x" * 300}}]}
    text = refusal(check_nothing_left_beside_config, str(rig.config), config, rig.state_dir, False, None)
    path = rig.config.resolve().parent / ("x" * 300)
    assert says(
        text,
        "RIVET_AIRFLOW_STATE_UNREADABLE",
        str(path),
        str(errno.ENAMETOOLONG),
        str(os.strerror(errno.ENAMETOOLONG)),
        str(SETUP_GUIDE),
    )


NOTIFYING = "notifications:\n  slack: {webhook_env: HOOK}\n"


def test_the_binary_is_looked_up_on_the_tasks_path_not_the_workers_own(rig: Rig) -> None:
    assert str(rig.bin) not in os.environ.get("PATH", "").split(os.pathsep)
    assert resolve_binary("rivet", {"PATH": str(rig.bin)}) == str(rig.bin / "rivet")


def test_the_state_directory_marker_is_written_0644_whatever_the_umask(tmp_path: Path) -> None:
    old = os.umask(0)
    try:
        marker = ensure_marker(tmp_path)
    finally:
        os.umask(old)
    path = tmp_path / ".rivet_airflow_marker"
    assert (path.stat().st_mode & 0o777, path.read_text()) == (0o644, marker)


def test_a_cdc_task_on_postgres_state_still_needs_its_state_directory_for_the_checkpoint(rig: Rig) -> None:
    pg = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    assert refusal(pre, rig, env=pg, state_dir=None, export="orders_cdc").startswith("[RIVET_AIRFLOW_STATE_DIR_REQUIRED]")
    assert refusal(pre, rig, env=pg, state_dir=None, cdc=True).startswith("[RIVET_AIRFLOW_STATE_DIR_REQUIRED]")
    assert pre(rig, env=pg, state_dir=None, export="orders").state_dir is None, "a batch export on PostgreSQL needs none"


def test_a_task_without_an_export_is_held_to_every_exports_mode(rig: Rig) -> None:
    pg = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    rig.config.write_text(rig.config.read_text().replace("type: postgres", "type: mysql", 1))
    assert [key for key, _ in pre(rig, deployment="pod", env=pg).warnings] == ["cdc_checkpoint_on_pod"]
    with_exports(rig, "exports: []\n")
    assert pre(rig, deployment="pod", env=pg, export="orders").warnings == [], "an empty config has nothing to warn about"


def test_an_export_without_a_mode_is_full_and_one_without_a_name_is_not_an_export() -> None:
    config = {"exports": [{"name": "a"}, {"mode": "cdc"}, {"name": "b", "mode": "cdc"}]}
    pf = Preflight("rivet", None, "sqlite", None, config)  # type: ignore[arg-type]
    assert pf.export_modes() == {"a": "full", "b": "cdc"}


def test_a_checkpoint_in_neither_place_or_in_both_is_not_left_behind(rig: Rig) -> None:
    origin = rig.config.resolve().parent
    config = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": "s.ckpt"}}]}
    assert check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None) is None
    (origin / "s.ckpt").write_text("old")
    with pytest.raises(PreflightRefusal, match=r"^\[RIVET_AIRFLOW_CHECKPOINT_BESIDE_CONFIG\]"):
        check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None)
    (rig.state_dir / "s.ckpt").write_text("moved")
    assert check_nothing_left_beside_config(str(rig.config), config, rig.state_dir, False, None) is None
    absolute = {"exports": [{"name": "s", "mode": "cdc", "cdc": {"checkpoint": str(origin / "s.ckpt")}}]}
    (rig.state_dir / "s.ckpt").unlink()
    assert check_nothing_left_beside_config(str(rig.config), absolute, rig.state_dir, False, None) is None


def test_a_task_that_loses_the_marker_race_returns_the_winners_whole_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ensure_marker: a sibling creates and fills the marker inside this task's create-to-write window."""
    from airflow_provider_rivet import preflight

    real = preflight.uuid.uuid4
    sibling: list[str] = []
    nested = [True]

    def interleaved() -> object:
        if nested:
            nested.clear()
            sibling.append(ensure_marker(tmp_path))
        return real()

    monkeypatch.setattr(preflight.uuid, "uuid4", interleaved)
    mine = ensure_marker(tmp_path)
    assert mine == sibling[0] == (tmp_path / ".rivet_airflow_marker").read_text() != ""
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".rivet_airflow_marker")] == [".rivet_airflow_marker"]


@pytest.mark.parametrize("content", ["", "\n"])
def test_an_empty_marker_is_refused_coded_and_never_read_as_an_identity(tmp_path: Path, content: str) -> None:
    """ensure_marker: a marker left empty (an older build, a crash) is a refusal, not the directory's identity."""
    (tmp_path / ".rivet_airflow_marker").write_text(content)
    with pytest.raises(PreflightRefusal) as refused:
        ensure_marker(tmp_path)
    assert says(
        str(refused.value), "RIVET_AIRFLOW_STATE_DIR_MARKER_EMPTY", str(tmp_path / ".rivet_airflow_marker"), str(SETUP_GUIDE)
    )


CKPT_EXPORTS = (
    "exports:\n"
    "  - name: s\n    mode: cdc\n    cdc:\n      checkpoint: ./cdc/s.ckpt\n      slot: s_slot\n"
    "  - name: plain\n    mode: cdc\n    cdc:\n      slot: p_slot\n"
    "  - name: b\n    mode: full\n    cdc:\n      checkpoint: ./cdc/b.ckpt\n"
)


def host_warnings(rig: Rig, **kw: object) -> list[str]:
    """The texts of the `cdc_checkpoint_per_worker` warnings of a PostgreSQL-state preflight over `CKPT_EXPORTS`."""
    with_exports(rig, CKPT_EXPORTS)
    env = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    return [text for key, text in pre(rig, env=env, **kw).warnings if key == "cdc_checkpoint_per_worker"]


def test_a_postgres_cdc_checkpoint_is_warned_about_when_the_executor_may_spread_the_tasks(rig: Rig) -> None:
    (text,) = host_warnings(rig, spreads_hosts="CeleryExecutor", cdc=True)
    assert "`s`" in text and "checkpoint:" in text and "RIVET_SOURCE_CDC_LOG_GAP" in text


def test_the_checkpoint_warning_is_for_the_export_of_the_task_and_for_a_cdc_export_only(rig: Rig) -> None:
    assert len(host_warnings(rig, spreads_hosts="CeleryExecutor")) == 1
    assert host_warnings(rig, spreads_hosts="CeleryExecutor", export="plain") == []
    assert host_warnings(rig, spreads_hosts="CeleryExecutor", export="b") == []
    assert len(host_warnings(rig, spreads_hosts="CeleryExecutor", export="s")) == 1


def test_a_single_host_deployment_gets_no_checkpoint_warning(rig: Rig) -> None:
    assert host_warnings(rig, spreads_hosts=None) == []


def test_a_pod_warns_about_a_postgres_cdc_checkpoint_and_another_source_keeps_its_file_unwarned(rig: Rig) -> None:
    assert len(host_warnings(rig, deployment="pod", state_dir=None, export="s")) == 1
    rig.config.write_text(rig.config.read_text().replace("type: postgres", "type: mysql", 1))
    env = {"PATH": str(rig.bin), "RIVET_STATE_URL": PG_URL}
    warnings = pre(rig, env=env, spreads_hosts="CeleryExecutor", export="s").warnings
    assert [key for key, _ in warnings if key == "cdc_checkpoint_per_worker"] == []
