"""python dev/dev_stack.py {run,up,status,down} [--engines postgres,mysql,mssql,oracle,mongo] [--clickhouse]: start the rivet stand services the smoke needs, run dev/smoke.py on them, and remove only what this command started."""

from __future__ import annotations

import argparse
import os
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "rivet-provider-dev"
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"
RIVET_URL = "https://github.com/rivet-lab/rivet"
ENGINE_SERVICES = {
    "postgres": ("postgres", "postgres-cdc"),
    "mysql": ("mysql", "mysql-cdc"),
    "mssql": ("mssql", "mssql-cdc"),
    "oracle": ("oracle",),
    "mongo": ("mongo", "mongo-rs"),
}
CLICKHOUSE_SERVICES = ("minio", "clickhouse")
PORTS = {
    "postgres": 5432,
    "postgres-cdc": 5434,
    "mysql": 3306,
    "mysql-cdc": 3307,
    "mssql": 1433,
    "mssql-cdc": 1434,
    "oracle": 1521,
    "mongo": 27017,
    "mongo-rs": 27018,
    "minio": 9000,
    "clickhouse": 8123,
}
FIXED_NAMES = {"clickhouse": "rivet-clickhouse"}
SMOKE_ENV = {
    "RIVET_PG_URL": "postgresql://rivet:rivet@127.0.0.1:5432/rivet",
    "RIVET_PG_CDC_URL": "postgresql://rivet:rivet@127.0.0.1:5434/rivet",
}
CLICKHOUSE_ENV = {
    "RIVET_CLICKHOUSE_URL": "http://127.0.0.1:8123",
    "RIVET_CLICKHOUSE_PASSWORD": "rivet",
    "RIVET_SMOKE_MINIO_ENDPOINT": "http://127.0.0.1:9000",
}
WAIT_SECONDS = 900


@dataclass(frozen=True)
class Container:
    """A running container with the compose project and service it belongs to."""

    id: str
    name: str
    project: str
    service: str


@dataclass(frozen=True)
class Step:
    """What to do about one stand service: `reuse` a running one, `start` it, or stop with a `conflict`."""

    service: str
    action: str
    detail: str


def docker(*args: str) -> str:
    """Stdout of one docker command."""
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout


def containers(*filters: str, everything: bool = False) -> list[Container]:
    """The containers (running, or all with `everything`) that match every `--filter`."""
    template = '{{.ID}}\t{{.Names}}\t{{.Label "' + PROJECT_LABEL + '"}}\t{{.Label "' + SERVICE_LABEL + '"}}'
    args = ["ps", *(["-a"] if everything else []), "--format", template]
    for item in filters:
        args += ["--filter", item]
    return [Container(*line.split("\t")) for line in docker(*args).splitlines() if line]


def port_busy(port: int) -> bool:
    """Whether something on this machine accepts connections on the port."""
    with socket.socket() as probe:
        probe.settimeout(1)
        return probe.connect_ex(("127.0.0.1", port)) == 0


def classify(service: str, owners: list[Container], busy: bool, name_taken: bool) -> Step:
    """The step for a service, from the containers that publish its port and whether the port or its fixed container name is taken."""
    port = PORTS[service]
    if len(owners) == 1 and owners[0].service == service:
        return Step(service, "reuse", f"already running as {owners[0].name} (project {owners[0].project or 'none'})")
    if owners:
        who = ", ".join(f"{o.name} (service {o.service or 'none'})" for o in owners)
        return Step(service, "conflict", f"port {port} is published by {who}, not by the stand's {service}")
    if busy:
        return Step(
            service, "conflict", f"port {port} is in use by something that is not a container (a local database or a tunnel?)"
        )
    if name_taken:
        return Step(
            service,
            "conflict",
            f"a stopped container named {FIXED_NAMES[service]} exists; remove it with `docker rm {FIXED_NAMES[service]}`",
        )
    return Step(service, "start", "not running")


def pair_problem(steps: list[Step]) -> str:
    """Why MinIO and ClickHouse cannot be one running here and one started by us (ClickHouse reads MinIO over the stand's network by name), or an empty string."""
    actions = {s.service: s.action for s in steps if s.service in CLICKHOUSE_SERVICES}
    if len(actions) == 2 and set(actions.values()) == {"reuse", "start"}:
        return "minio and clickhouse must both be running already or both be started here: ClickHouse reads MinIO by its name on one network"
    return ""


def services_for(engines: list[str], clickhouse: bool) -> list[str]:
    """The stand services for the engines, with MinIO and ClickHouse when asked."""
    names = [s for e in engines for s in ENGINE_SERVICES[e]]
    return [*names, *(CLICKHOUSE_SERVICES if clickhouse else ())]


def plan(services: list[str]) -> list[Step]:
    """The step for each service, from what runs on this machine now."""
    steps = []
    for service in services:
        owners = containers(f"publish={PORTS[service]}")
        fixed = FIXED_NAMES.get(service, "")
        taken = bool(fixed) and any(c.name == fixed for c in containers(f"name={fixed}", everything=True))
        steps.append(classify(service, owners, not owners and port_busy(PORTS[service]), taken and not owners))
    return steps


def rivet_src() -> Path:
    """The rivet checkout: RIVET_SRC, else ../rivet."""
    return Path(os.environ.get("RIVET_SRC") or ROOT.parent / "rivet").resolve()


def problems() -> list[str]:
    """What is missing on this machine, each with the way to fix it."""
    found = []
    if not shutil.which("uv"):
        found.append("uv is not installed: curl -LsSf https://astral.sh/uv/install.sh | sh (https://docs.astral.sh/uv/)")
    if not shutil.which("docker"):
        found.append("docker is not installed: install Docker Desktop (https://docs.docker.com/get-docker/)")
    elif subprocess.run(["docker", "info"], capture_output=True).returncode:
        found.append("the docker daemon does not answer: start Docker Desktop (Linux: sudo systemctl start docker)")
    elif subprocess.run(["docker", "compose", "version"], capture_output=True).returncode:
        found.append(
            "`docker compose` is missing: update Docker Desktop, or install the compose plugin (https://docs.docker.com/compose/install/)"
        )
    src = rivet_src()
    if not (src / "docker-compose.yaml").is_file() or not (src / "dev" / "correctness" / "verify_export.py").is_file():
        found.append(f"no rivet checkout at {src}: git clone {RIVET_URL} {src} (or set RIVET_SRC to your clone)")
    return found


def contract_warning() -> str:
    """A warning when the rivet checkout is not at RIVET_CONTRACT_REF, or an empty string."""
    done = subprocess.run(["git", "-C", str(rivet_src()), "rev-parse", "HEAD"], capture_output=True, text=True)
    want = (ROOT / "RIVET_CONTRACT_REF").read_text().strip()
    if done.returncode or done.stdout.strip() == want:
        return ""
    return f"warning: {rivet_src()} is at {done.stdout.strip()[:10]}, the tests are pinned to {want[:10]} (git -C {rivet_src()} checkout {want[:10]})"


def start(services: list[str]) -> None:
    """Start the services under this command's own compose project, never recreating one that exists."""
    src = rivet_src()
    command = ["docker", "compose", "-p", PROJECT, "--project-directory", str(src), "-f", str(src / "docker-compose.yaml")]
    print(f"dev: starting {', '.join(services)} (the first run pulls images: minutes)", flush=True)
    subprocess.run([*command, "--profile", "cdc", "up", "-d", "--no-deps", "--no-recreate", *services], check=True)


def health(container: Container) -> str:
    """`healthy`, `starting`, `unhealthy`, or the container's state when it has no health check."""
    template = "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}"
    return docker("inspect", "-f", template, container.id).strip()


def wait_healthy(services: list[str], seconds: int = WAIT_SECONDS) -> None:
    """Wait until every service's container is healthy; stop at once on one that exited."""
    deadline = time.monotonic() + seconds
    pending = list(services)
    while pending:
        for service in list(pending):
            found = containers(f"publish={PORTS[service]}")
            state = health(found[0]) if found else "missing"
            if state in ("healthy", "running"):
                pending.remove(service)
            elif state in ("exited", "dead", "missing"):
                raise SystemExit(f"dev: {service} is {state}: docker logs {found[0].name if found else service}")
        if pending and time.monotonic() > deadline:
            raise SystemExit(f"dev: not healthy after {seconds} s: {', '.join(pending)} (docker ps; docker logs <name>)")
        if pending:
            print(f"dev: waiting for {', '.join(pending)}", flush=True)
            time.sleep(10)


def bring_up(engines: list[str], clickhouse: bool) -> int:
    """Check the machine, start the services that are not running and wait for them; 0 when the stand is ready."""
    missing = problems()
    if missing:
        print("dev: cannot start:\n  - " + "\n  - ".join(missing), file=sys.stderr)
        return 2
    steps = plan(services_for(engines, clickhouse))
    for step in steps:
        print(f"dev: {step.service}: {step.action} ({step.detail})", flush=True)
    stuck = [f"{s.service}: {s.detail}" for s in steps if s.action == "conflict"] + [p for p in [pair_problem(steps)] if p]
    if stuck:
        print("dev: not touching other containers or ports:\n  - " + "\n  - ".join(stuck), file=sys.stderr)
        return 2
    warning = contract_warning()
    if warning:
        print("dev: " + warning, flush=True)
    todo = [s.service for s in steps if s.action == "start"]
    if todo:
        start(todo)
    wait_healthy([s.service for s in steps])
    return 0


def down() -> int:
    """Remove the containers, volumes and networks of this command's compose project and nothing else."""
    ours = f"label={PROJECT_LABEL}={PROJECT}"
    found = containers(ours, everything=True)
    if found:
        docker("rm", "-f", "-v", *(c.id for c in found))
    volumes = docker("volume", "ls", "-q", "--filter", ours).split()
    if volumes:
        docker("volume", "rm", *volumes)
    networks = docker("network", "ls", "-q", "--filter", ours).split()
    if networks:
        docker("network", "rm", *networks)
    removed = ", ".join(c.service for c in found) or "nothing"
    print(
        f"dev: removed {removed}; containers, volumes and replication slots of the stand that were already running are untouched",
        flush=True,
    )
    return 0


def smoke_env(clickhouse: bool) -> dict[str, str]:
    """The environment of the smoke: the stand's URLs, each unless the caller set it, and RIVET_SRC."""
    env = dict(os.environ)
    for name, value in {**SMOKE_ENV, **(CLICKHOUSE_ENV if clickhouse else {})}.items():
        env.setdefault(name, value)
    env["RIVET_SRC"] = str(rivet_src())
    return env


def run_smoke(engines: list[str], clickhouse: bool) -> int:
    """Run dev/smoke.py in the gate group's environment; its exit code."""
    command = ["uv", "run", "--group", "gate", "python", "dev/smoke.py", "--engines", ",".join(engines)]
    return subprocess.run([*command, *(["--clickhouse"] if clickhouse else [])], cwd=ROOT, env=smoke_env(clickhouse)).returncode


def parse(argv: list[str] | None) -> argparse.Namespace:
    """The command line."""
    ap = argparse.ArgumentParser(prog="dev/dev_stack.py", description=__doc__.splitlines()[0])
    ap.add_argument("command", choices=("run", "up", "status", "down"))
    ap.add_argument("--engines", default="postgres", help=f"comma list of {', '.join(ENGINE_SERVICES)} (default postgres)")
    ap.add_argument("--clickhouse", action="store_true", help="also MinIO and ClickHouse, and the smoke loads into ClickHouse")
    args = ap.parse_args(argv)
    args.engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    unknown = [e for e in args.engines if e not in ENGINE_SERVICES]
    if unknown or not args.engines:
        ap.error(f"--engines takes a comma list of {', '.join(ENGINE_SERVICES)}, got {unknown or 'nothing'}")
    return args


def main(argv: list[str] | None = None) -> int:
    """Run one command; the exit code."""
    args = parse(argv)
    if args.command == "down":
        return down()
    if args.command == "status":
        missing = problems()
        for line in missing:
            print(f"dev: {line}")
        for step in plan(services_for(args.engines, args.clickhouse)) if not missing else []:
            print(f"dev: {step.service}: {step.action} ({step.detail})")
        return 2 if missing else 0
    code = bring_up(args.engines, args.clickhouse)
    if code or args.command == "up":
        return code
    return run_smoke(args.engines, args.clickhouse)


if __name__ == "__main__":
    sys.exit(main())
