"""dev/dev_stack.py: what `make dev` does with the stand services that are running, taken or missing."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("dev_stack", ROOT / "dev" / "dev_stack.py")
stack = importlib.util.module_from_spec(SPEC)
sys.modules["dev_stack"] = stack
SPEC.loader.exec_module(stack)


def box(service: str, project: str = "rivet", name: str = "c1") -> object:
    return stack.Container("id1", name, project, service)


def test_a_running_container_of_the_same_service_is_reused_whoever_started_it() -> None:
    step = stack.classify("postgres", [box("postgres", "rivet", "rivet-postgres-1")], False, False)
    assert (step.action, "rivet-postgres-1" in step.detail) == ("reuse", True)


def test_a_container_of_another_service_on_the_port_is_a_conflict_and_is_named() -> None:
    step = stack.classify("postgres", [box("db", "shop", "shop-db-1")], False, False)
    assert step.action == "conflict"
    assert "shop-db-1" in step.detail and "5432" in step.detail


def test_a_port_held_by_a_process_that_is_no_container_is_a_conflict() -> None:
    assert stack.classify("mysql", [], True, False).action == "conflict"


def test_a_stopped_container_with_the_fixed_name_is_a_conflict_not_a_recreate() -> None:
    step = stack.classify("clickhouse", [], False, True)
    assert step.action == "conflict" and "rivet-clickhouse" in step.detail


def test_a_free_port_means_start() -> None:
    assert stack.classify("oracle", [], False, False).action == "start"


def test_minio_and_clickhouse_are_not_split_between_a_running_stand_and_a_new_one() -> None:
    mixed = [stack.Step("minio", "reuse", ""), stack.Step("clickhouse", "start", "")]
    assert "both" in stack.pair_problem(mixed)
    assert stack.pair_problem([stack.Step("minio", "start", ""), stack.Step("clickhouse", "start", "")]) == ""
    assert stack.pair_problem([stack.Step("postgres", "reuse", ""), stack.Step("clickhouse", "start", "")]) == ""


def test_services_follow_the_engines_and_clickhouse_adds_minio_and_clickhouse() -> None:
    assert stack.services_for(["postgres"], False) == ["postgres", "postgres-cdc"]
    assert stack.services_for(["mysql", "oracle"], True) == ["mysql", "mysql-cdc", "oracle", "minio", "clickhouse"]


def test_every_service_has_a_port() -> None:
    every = {s for names in stack.ENGINE_SERVICES.values() for s in names} | set(stack.CLICKHOUSE_SERVICES)
    assert every == set(stack.PORTS)


def test_the_smoke_gets_the_stand_urls_but_keeps_the_ones_the_caller_set(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("RIVET_SRC", str(tmp_path))
    monkeypatch.setenv("RIVET_PG_URL", "postgresql://mine")
    monkeypatch.delenv("RIVET_PG_CDC_URL", raising=False)
    monkeypatch.delenv("RIVET_CLICKHOUSE_URL", raising=False)
    plain = stack.smoke_env(False)
    assert (plain["RIVET_PG_URL"], plain["RIVET_PG_CDC_URL"], plain["RIVET_SRC"]) == (
        "postgresql://mine",
        stack.SMOKE_ENV["RIVET_PG_CDC_URL"],
        str(tmp_path),
    )
    assert "RIVET_CLICKHOUSE_URL" not in plain
    assert stack.smoke_env(True)["RIVET_CLICKHOUSE_URL"] == "http://127.0.0.1:8123"


def test_problems_name_a_missing_rivet_clone_and_how_to_get_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("RIVET_SRC", str(tmp_path / "nowhere"))
    found = [p for p in stack.problems() if "rivet checkout" in p]
    assert len(found) == 1 and "git clone" in found[0] and "RIVET_SRC" in found[0]


def test_problems_name_a_missing_docker_and_uv(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack.shutil, "which", lambda name: None)
    found = stack.problems()
    assert any(p.startswith("uv is not installed") for p in found)
    assert any(p.startswith("docker is not installed") for p in found)


def test_a_docker_that_does_not_answer_is_told_to_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack.shutil, "which", lambda name: "/bin/" + name)
    monkeypatch.setattr(stack.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 1))
    assert any("daemon does not answer" in p for p in stack.problems())


def test_down_removes_only_what_carries_this_commands_project_label(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []

    def fake(*args: str) -> str:
        calls.append(args)
        if args[0] == "ps":
            assert f"label={stack.PROJECT_LABEL}={stack.PROJECT}" in args
            return "id1\tn1\t" + stack.PROJECT + "\tpostgres\n"
        return "vol1\n" if args[:2] == ("volume", "ls") else ("net1\n" if args[:2] == ("network", "ls") else "")

    monkeypatch.setattr(stack, "docker", fake)
    assert stack.down() == 0
    assert ("rm", "-f", "-v", "id1") in calls and ("volume", "rm", "vol1") in calls and ("network", "rm", "net1") in calls
    assert all(
        f"label={stack.PROJECT_LABEL}={stack.PROJECT}" in c for c in calls if c[:2] in (("volume", "ls"), ("network", "ls"))
    )
