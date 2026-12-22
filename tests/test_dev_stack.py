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
    assert every == set(stack.DEFAULT_PORTS)


def test_a_url_keeps_everything_but_the_port_of_its_host() -> None:
    assert (
        stack.with_port("sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet", 21433)
        == "sqlserver://sa:Rivet_Passw0rd!@127.0.0.1:21433/rivet"
    )
    assert (
        stack.with_port("mongodb://127.0.0.1:27018/rivet?directConnection=true", 47018)
        == "mongodb://127.0.0.1:47018/rivet?directConnection=true"
    )


def test_every_engine_source_url_of_the_smoke_names_the_port_of_its_service() -> None:
    ports = {s: 40000 + i for i, s in enumerate(stack.DEFAULT_PORTS)}
    urls = stack.smoke_urls(list(stack.ENGINE_SERVICES), ports)
    assert urls["RIVET_PG_URL"].endswith(f"@127.0.0.1:{ports['postgres']}/rivet")
    assert urls["RIVET_PG_CDC_URL"].endswith(f"@127.0.0.1:{ports['postgres-cdc']}/rivet")
    assert f":{ports['mysql-cdc']}/" in urls["RIVET_SMOKE_MYSQL_CDC_URL"]
    assert f":{ports['mongo-rs']}/" in urls["RIVET_SMOKE_MONGO_CDC_URL"]
    assert f":{ports['oracle']}/" in urls["RIVET_SMOKE_ORACLE_BATCH_URL"]
    assert "RIVET_SMOKE_ORACLE_CDC_URL" not in urls
    assert len(urls) == 2 + 2 * 3 + 1


def test_the_isolated_smoke_overrides_the_callers_urls_and_the_shared_one_keeps_them(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("RIVET_SRC", str(tmp_path))
    monkeypatch.setenv("RIVET_PG_URL", "postgresql://tunnel")
    ports = {"postgres": 25433, "postgres-cdc": 25434, "minio": 29000, "clickhouse": 28123}
    own = stack.smoke_env(["postgres"], True, ports, shared=False)
    assert own["RIVET_PG_URL"].endswith(":25433/rivet")
    assert (own["RIVET_CLICKHOUSE_URL"], own["RIVET_SMOKE_MINIO_ENDPOINT"]) == (
        "http://127.0.0.1:28123",
        "http://127.0.0.1:29000",
    )
    assert stack.smoke_env(["postgres"], False, ports, shared=True)["RIVET_PG_URL"] == "postgresql://tunnel"


def test_a_taken_port_moves_the_choice_up_to_the_first_free_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack, "port_busy", lambda port: port in (25432, 25433))
    monkeypatch.setattr(stack, "containers", lambda *a, **k: [])
    assert stack.free_port(25432, set()) == 25434
    assert stack.free_port(25432, {25434}) == 25435


def test_a_service_of_this_project_keeps_the_port_it_has(monkeypatch: pytest.MonkeyPatch) -> None:
    mine = stack.Container("id1", "rivet-provider-dev-mysql-1", stack.PROJECT, "mysql")
    monkeypatch.setattr(stack, "ours", lambda service: [mine] if service == "mysql" else [])
    monkeypatch.setattr(stack, "bound_port", lambda container, service: 23999)
    monkeypatch.setattr(stack, "free_port", lambda wanted, taken: wanted)
    ports, extra = stack.own_ports(["mysql", "clickhouse"])
    assert ports == {"mysql": 23999, "clickhouse": 8123 + stack.PORT_SHIFT}
    assert set(extra) == set(stack.EXTRA_PORT_VARS["clickhouse"])


def test_every_service_has_a_compose_port_variable_and_an_internal_port() -> None:
    assert set(stack.PORT_VARS) == set(stack.INTERNAL_PORTS) == set(stack.DEFAULT_PORTS)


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


def test_docker_stats_sizes_are_read_in_mib() -> None:
    assert stack.unit_mb("512MiB") == 512
    assert stack.unit_mb("1.5GiB") == 1536
    assert stack.unit_mb("2GB") == 2000
    assert stack.unit_mb("nonsense") == 0


def test_a_shortage_names_the_need_and_what_docker_has() -> None:
    text = stack.shortage(["mssql", "mssql-cdc"], 6144, 3000.0, 100.0)
    assert "at least 5120 MB" in text and "2376 MB" in text and "6144" in text and "3000" in text
    assert stack.shortage(["postgres"], 6144, 1000.0, 100.0) == ""


def test_a_nearly_full_disk_is_a_shortage_with_its_numbers() -> None:
    text = stack.shortage(["postgres", "postgres-cdc"], 16384, 0.0, 3.0)
    assert "7 GB" in text and "3 GB is free" in text


def test_engines_that_do_not_fit_together_run_one_by_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack, "docker_memory_mb", lambda: 6144)
    monkeypatch.setattr(stack, "claimed_mb", lambda: 1500.0)
    monkeypatch.setattr(stack, "disk_free_gb", lambda: 100.0)
    assert stack.groups(["postgres", "mongo"], False, False, False, set()) == [["postgres", "mongo"]]
    assert stack.groups(["mssql", "oracle"], False, False, False, set()) == [["mssql"], ["oracle"]]
    assert stack.groups(["mssql", "oracle"], False, False, False, {"mssql", "mssql-cdc", "oracle"}) == [["mssql", "oracle"]]
    assert stack.groups(["postgres", "mongo"], False, False, True, set()) == [["postgres"], ["mongo"]]
    assert stack.groups(["mssql", "oracle"], False, True, False, set()) == [["mssql", "oracle"]]


def test_the_override_names_the_clickhouse_container_and_limits_every_container() -> None:
    text = stack.own_override({"postgres": 512, "clickhouse": 2048, "mssql": 3072})
    assert "container_name: rivet-provider-dev-clickhouse" in text
    assert "  postgres:\n    mem_limit: 512m\n" in text
    assert "  mssql:\n    mem_limit: 3072m\n" in text
    assert text.count("container_name") == 1


def inspected(monkeypatch: pytest.MonkeyPatch, line: str) -> None:
    monkeypatch.setattr(stack, "docker", lambda *a: line if a[0] == "inspect" else "log line")
    monkeypatch.setattr(stack, "docker_memory_mb", lambda: 6144)
    monkeypatch.setattr(stack, "claimed_mb", lambda: 100.0)


def test_a_container_killed_for_memory_is_named_with_the_numbers(monkeypatch: pytest.MonkeyPatch) -> None:
    inspected(monkeypatch, "restarting\ttrue\t137\t1\t3221225472")
    text = stack.trouble(box("mssql", stack.PROJECT), "mssql")
    assert "killed for lack of memory" in text and "limit 3072 MB" in text and "6144" in text and "one by one" in text


def test_a_container_that_restarts_in_a_loop_stops_the_wait_with_its_exit_code(monkeypatch: pytest.MonkeyPatch) -> None:
    inspected(monkeypatch, "restarting\tfalse\t1\t5\t0")
    text = stack.trouble(box("mysql", stack.PROJECT, "m1"), "mysql")
    assert "restarts in a loop" in text and "5 restarts" in text and "exit code 1" in text and "docker logs m1" in text


def test_a_healthy_container_is_no_trouble(monkeypatch: pytest.MonkeyPatch) -> None:
    inspected(monkeypatch, "running\tfalse\t0\t0\t0")
    assert stack.trouble(box("mysql", stack.PROJECT), "mysql") == ""


def test_the_wait_ends_at_once_on_trouble_and_never_asks_about_a_stand_it_does_not_own(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stack, "trouble", lambda c, s: "boom")
    with pytest.raises(SystemExit, match="boom"):
        stack.wait_healthy(lambda s: [box(s, stack.PROJECT)], ["mssql"])
    monkeypatch.setattr(stack, "health", lambda c: "healthy")
    stack.wait_healthy(lambda s: [box(s, "rivet")], ["mssql"])


def test_the_limits_of_the_containers_never_add_up_to_more_than_the_room() -> None:
    services = ["mssql", "mssql-cdc", "oracle", "mysql", "mysql-cdc", "postgres", "postgres-cdc", "mongo", "mongo-rs"]
    for room in (6000, 8000, 10000, 12000, 20000):
        limits = stack.allocate(services, room) or {}
        assert sum(limits.values()) <= room
        assert [s for s, v in limits.items() if not stack.floor_mb(s) <= v <= stack.cap_mb(s)] == []
        assert bool(limits) == (sum(stack.floor_mb(s) for s in services) <= room)


def test_the_caps_are_given_when_they_fit_and_the_floors_when_they_just_fit() -> None:
    caps = {s: stack.cap_mb(s) for s in ("mssql", "postgres")}
    assert stack.allocate(["mssql", "postgres"], sum(caps.values())) == caps
    floors = sum(stack.floor_mb(s) for s in ("mssql", "postgres"))
    assert stack.allocate(["mssql", "postgres"], floors) == {s: stack.floor_mb(s) for s in ("mssql", "postgres")}
    assert stack.allocate(["mssql", "postgres"], floors - 1) is None


def test_a_squeeze_lowers_the_limits_of_the_big_ones_first_and_keeps_every_floor() -> None:
    limits = stack.allocate(["mssql", "postgres"], 3200)
    assert limits is not None
    assert limits["postgres"] >= stack.floor_mb("postgres") and limits["mssql"] >= stack.floor_mb("mssql")
    assert limits["mssql"] < stack.cap_mb("mssql") and sum(limits.values()) <= 3200


def test_engines_whose_usual_memory_does_not_fit_run_one_by_one_even_when_the_floors_fit() -> None:
    assert not stack.comfortable(["mssql", "mssql-cdc", "oracle"], 8000, 0.0)
    assert stack.comfortable(["postgres", "postgres-cdc"], 4000, 0.0)


def test_memory_claimed_counts_the_whole_limit_of_this_commands_containers_and_the_use_of_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    running = [box("mssql", stack.PROJECT, "m"), box("db", "shop", "shop-db-1")]
    monkeypatch.setattr(stack, "containers", lambda *a, **k: running)
    monkeypatch.setattr(stack, "docker", lambda *a: "3221225472" if a[0] == "inspect" else "400MiB / 6GiB")
    assert stack.claimed_mb() == 3072 + 400


def test_a_failing_docker_command_ends_the_command_with_its_error_not_a_traceback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stack.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 1, "", "Cannot connect to the Docker daemon")
    )
    with pytest.raises(SystemExit, match="Cannot connect"):
        stack.docker("ps", "-a")


def run_main(
    monkeypatch: pytest.MonkeyPatch, engines: str, lacking: set[str], smoke_code: int = 0, extra: tuple[str, ...] = ()
) -> tuple[int, list[str], list[str]]:
    started: list[str] = []
    removed: list[str] = []

    def fake_up(part: list[str], clickhouse: bool, shared: bool) -> tuple[int, dict[str, int]]:
        if set(part) & lacking:
            raise stack.Shortage(f"{part[0]} need at least 9999 MB")
        started.extend(part)
        return 0, {}

    monkeypatch.setattr(stack, "problems", lambda: [])
    monkeypatch.setattr(stack, "running_ours", lambda: set())
    monkeypatch.setattr(stack, "bring_up", fake_up)
    monkeypatch.setattr(stack, "smoke_env", lambda *a: {})
    monkeypatch.setattr(stack, "run_smoke", lambda part, clickhouse, env: smoke_code)
    monkeypatch.setattr(stack, "remove", lambda services: removed.extend(services))
    code = stack.main(["run", "--engines", engines, "--one-by-one", *extra])
    return code, started, removed


def test_an_engine_that_lacks_memory_is_skipped_and_the_next_one_still_runs(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    code, started, removed = run_main(monkeypatch, "postgres,mysql,mongo", {"mysql"})
    out = capsys.readouterr()
    assert started == ["postgres", "mongo"]
    assert removed == ["postgres", "postgres-cdc", "mongo", "mongo-rs"]
    assert code == 2
    assert "mysql: SKIPPED" in out.out and "9999 MB" in out.out
    assert "postgres: PASS" in out.out and "mongo: PASS" in out.out


def test_the_advice_does_not_name_the_mode_that_is_already_on(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    run_main(monkeypatch, "postgres,mysql", {"mysql"})
    assert "ONE_BY_ONE" not in capsys.readouterr().err
    assert "ONE_BY_ONE" in stack.advice(False)


def test_a_failed_smoke_is_a_failure_and_outranks_a_skip(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture) -> None:
    code, _, _ = run_main(monkeypatch, "postgres,mysql", {"mysql"}, smoke_code=1)
    assert code == 1
    assert "postgres: FAIL" in capsys.readouterr().out


def test_every_engine_passing_exits_zero_and_one_alone_prints_no_summary(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    assert run_main(monkeypatch, "postgres,mongo", set())[0] == 0
    assert "summary" in capsys.readouterr().out
    assert run_main(monkeypatch, "postgres", set())[0] == 0
    assert "summary" not in capsys.readouterr().out


def test_a_single_engine_that_lacks_memory_exits_nonzero_with_its_reason(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    assert run_main(monkeypatch, "mssql", {"mssql"})[0] == 2
    assert "need at least" in capsys.readouterr().err
