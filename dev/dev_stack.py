"""python dev/dev_stack.py {run,up,status,down} [--engines postgres,mysql,mssql,oracle,mongo] [--clickhouse] [--shared-stand]: start an isolated copy of the stand services the smoke needs on free ports, run dev/smoke.py on it, and remove only what this command started."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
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
DEFAULT_PORTS = {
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
INTERNAL_PORTS = {
    "postgres": 5432,
    "postgres-cdc": 5432,
    "mysql": 3306,
    "mysql-cdc": 3306,
    "mssql": 1433,
    "mssql-cdc": 1433,
    "oracle": 1521,
    "mongo": 27017,
    "mongo-rs": 27017,
    "minio": 9000,
    "clickhouse": 8123,
}
PORT_VARS = {
    "postgres": "RIVET_POSTGRES_PORT",
    "postgres-cdc": "RIVET_POSTGRES_CDC_PORT",
    "mysql": "RIVET_MYSQL_PORT",
    "mysql-cdc": "RIVET_MYSQL_CDC_PORT",
    "mssql": "RIVET_MSSQL_PORT",
    "mssql-cdc": "RIVET_MSSQL_CDC_PORT",
    "oracle": "RIVET_ORACLE_PORT",
    "mongo": "RIVET_MONGO_PORT",
    "mongo-rs": "MONGO_RS_HOST_PORT",
    "minio": "RIVET_MINIO_PORT_9000",
    "clickhouse": "RIVET_CLICKHOUSE_PORT_8123",
}
EXTRA_PORT_VARS = {
    "minio": {"RIVET_MINIO_PORT_9001": 9001},
    "clickhouse": {"RIVET_CLICKHOUSE_PORT_9000": 9002, "RIVET_CLICKHOUSE_PORT_8443": 8443},
}
FIXED_NAMES = {"clickhouse": "rivet-clickhouse"}
OWN_NAMES = {"clickhouse": f"{PROJECT}-clickhouse"}
PORT_SHIFT = 20000
PORT_TRIES = 200
CLICKHOUSE_ENV = {"RIVET_CLICKHOUSE_PASSWORD": "rivet"}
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
    port = DEFAULT_PORTS[service]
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


def shared_plan(services: list[str]) -> list[Step]:
    """The step for each service of the stand already on the default ports: reuse it, start it, or refuse."""
    steps = []
    for service in services:
        owners = containers(f"publish={DEFAULT_PORTS[service]}")
        fixed = FIXED_NAMES.get(service, "")
        taken = bool(fixed) and any(c.name == fixed for c in containers(f"name={fixed}", everything=True))
        steps.append(classify(service, owners, not owners and port_busy(DEFAULT_PORTS[service]), taken and not owners))
    return steps


def ours(service: str) -> list[Container]:
    """This command's containers (running or not) of a service."""
    return containers(f"label={PROJECT_LABEL}={PROJECT}", f"label={SERVICE_LABEL}={service}", everything=True)


def bound_port(container: Container, service: str) -> int:
    """The host port a container publishes for its service."""
    template = "{{json .HostConfig.PortBindings}}"
    bindings = json.loads(docker("inspect", "-f", template, container.id))
    return int(bindings[f"{INTERNAL_PORTS[service]}/tcp"][0]["HostPort"])


def free_port(wanted: int, taken: set[int]) -> int:
    """The first port from `wanted` up that nothing listens on, no container publishes and this run has not taken."""
    for port in range(wanted, wanted + PORT_TRIES):
        if port not in taken and not port_busy(port) and not containers(f"publish={port}"):
            return port
    raise SystemExit(f"dev: no free port in {wanted}-{wanted + PORT_TRIES}")


def own_ports(services: list[str]) -> tuple[dict[str, int], dict[str, int]]:
    """The host port of each service (the one its container already has, else the first free from default + 20000), and the extra ports of the services still to start."""
    ports: dict[str, int] = {}
    extra: dict[str, int] = {}
    taken: set[int] = set()
    for service in services:
        found = ours(service)
        if found:
            ports[service] = bound_port(found[0], service)
            continue
        ports[service] = free_port(DEFAULT_PORTS[service] + PORT_SHIFT, taken)
        taken.add(ports[service])
        for name, default in EXTRA_PORT_VARS.get(service, {}).items():
            extra[name] = free_port(default + PORT_SHIFT, taken)
            taken.add(extra[name])
    return ports, extra


def own_plan(services: list[str], ports: dict[str, int]) -> list[Step]:
    """The step for each service of the isolated stack: reuse its running container or start it on its port."""
    steps = []
    for service in services:
        running = containers(f"label={PROJECT_LABEL}={PROJECT}", f"label={SERVICE_LABEL}={service}")
        steps.append(
            Step(service, "reuse", f"already running as {running[0].name} on 127.0.0.1:{ports[service]}")
            if running
            else Step(service, "start", f"on 127.0.0.1:{ports[service]}")
        )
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


def compose_env(ports: dict[str, int], extra: dict[str, int]) -> dict[str, str]:
    """The environment that puts each started service on its chosen host port."""
    return {**os.environ, **{PORT_VARS[s]: str(p) for s, p in ports.items()}, **{k: str(v) for k, v in extra.items()}}


def start(services: list[str], env: dict[str, str] | None = None, own_names: bool = False) -> None:
    """Start the services under this command's own compose project, never recreating one that exists."""
    src = rivet_src()
    command = ["docker", "compose", "-p", PROJECT, "--project-directory", str(src), "-f", str(src / "docker-compose.yaml")]
    print(f"dev: starting {', '.join(services)} (the first run pulls images: minutes)", flush=True)
    with tempfile.TemporaryDirectory() as scratch:
        if own_names:
            override = Path(scratch) / "override.yaml"
            override.write_text("services:\n" + "".join(f"  {s}:\n    container_name: {n}\n" for s, n in OWN_NAMES.items()))
            command += ["-f", str(override)]
        done = subprocess.run([*command, "--profile", "cdc", "up", "-d", "--no-deps", "--no-recreate", *services], env=env)
    if done.returncode:
        raise SystemExit(
            "dev: docker compose could not start the services (its output is above: an image that cannot be pulled, or no disk); `make dev-down` removes what did start"
        )


def health(container: Container) -> str:
    """`healthy`, `starting`, `unhealthy`, or the container's state when it has no health check."""
    template = "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}"
    return docker("inspect", "-f", template, container.id).strip()


def wait_healthy(find: Callable[[str], list[Container]], services: list[str], seconds: int = WAIT_SECONDS) -> None:
    """Wait until every service's container is healthy; stop at once on one that exited."""
    deadline = time.monotonic() + seconds
    pending = list(services)
    while pending:
        for service in list(pending):
            found = find(service)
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


def bring_up(engines: list[str], clickhouse: bool, shared: bool) -> tuple[int, dict[str, int]]:
    """Check the machine, start the services that are not running and wait for them; (0, host port of each service) when the stand is ready."""
    missing = problems()
    if missing:
        print("dev: cannot start:\n  - " + "\n  - ".join(missing), file=sys.stderr)
        return 2, {}
    services = services_for(engines, clickhouse)
    extra: dict[str, int] = {}
    if shared:
        ports = {s: DEFAULT_PORTS[s] for s in services}
        steps = shared_plan(services)
    else:
        ports, extra = own_ports(services)
        steps = own_plan(services, ports)
    for step in steps:
        print(f"dev: {step.service}: {step.action} ({step.detail})", flush=True)
    stuck = [f"{s.service}: {s.detail}" for s in steps if s.action == "conflict"] + [p for p in [pair_problem(steps)] if p]
    if stuck:
        print("dev: not touching other containers or ports:\n  - " + "\n  - ".join(stuck), file=sys.stderr)
        return 2, {}
    warning = contract_warning()
    if warning:
        print("dev: " + warning, flush=True)
    todo = [s.service for s in steps if s.action == "start"]
    if todo:
        start(todo, compose_env(ports, extra) if not shared else None, own_names=not shared)
    find = (lambda s: containers(f"publish={DEFAULT_PORTS[s]}")) if shared else (lambda s: ours(s))
    wait_healthy(find, services)
    return 0, ports


def down() -> int:
    """Remove the containers, volumes and networks of this command's compose project and nothing else."""
    ours_filter = f"label={PROJECT_LABEL}={PROJECT}"
    found = containers(ours_filter, everything=True)
    if found:
        docker("rm", "-f", "-v", *(c.id for c in found))
    volumes = docker("volume", "ls", "-q", "--filter", ours_filter).split()
    if volumes:
        docker("volume", "rm", *volumes)
    networks = docker("network", "ls", "-q", "--filter", ours_filter).split()
    if networks:
        docker("network", "rm", *networks)
    removed = ", ".join(c.service for c in found) or "nothing"
    print(f"dev: removed {removed}; containers, volumes and replication slots of any other stand are untouched", flush=True)
    return 0


def with_port(url: str, port: int) -> str:
    """The URL with the port of its host replaced."""
    head, at, tail = url.rpartition("@")
    return head + at + re.sub(r":\d+", f":{port}", tail, count=1)


def engine_defaults() -> dict:
    """The smoke's engine table (dev/smoke_engines.py), the one place that knows each engine's default URLs."""
    spec = importlib.util.spec_from_file_location("smoke_engines", ROOT / "dev" / "smoke_engines.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["smoke_engines"] = module
    spec.loader.exec_module(module)
    return module.ENGINES


def smoke_urls(engines: list[str], ports: dict[str, int]) -> dict[str, str]:
    """The source URLs of the smoke for the services on their ports."""
    urls = {}
    if "postgres" in engines:
        urls["RIVET_PG_URL"] = f"postgresql://rivet:rivet@127.0.0.1:{ports['postgres']}/rivet"
        urls["RIVET_PG_CDC_URL"] = f"postgresql://rivet:rivet@127.0.0.1:{ports['postgres-cdc']}/rivet"
    table = engine_defaults()
    for name in (e for e in engines if e != "postgres"):
        for kind, service, url in zip(
            ("BATCH", "CDC"), ENGINE_SERVICES[name], (table[name].batch_url, table[name].cdc_url), strict=False
        ):
            urls[f"RIVET_SMOKE_{name.upper()}_{kind}_URL"] = with_port(url, ports[service])
    return urls


def smoke_env(engines: list[str], clickhouse: bool, ports: dict[str, int], shared: bool) -> dict[str, str]:
    """The environment of the smoke: the URLs of the services it runs on (a variable the caller set wins only on the shared stand), and RIVET_SRC."""
    env = dict(os.environ)
    wanted = smoke_urls(engines, ports)
    if clickhouse:
        wanted.update(CLICKHOUSE_ENV)
        wanted["RIVET_CLICKHOUSE_URL"] = f"http://127.0.0.1:{ports['clickhouse']}"
        wanted["RIVET_SMOKE_MINIO_ENDPOINT"] = f"http://127.0.0.1:{ports['minio']}"
    for name, value in wanted.items():
        if shared:
            env.setdefault(name, value)
        else:
            env[name] = value
    env["RIVET_SRC"] = str(rivet_src())
    return env


def run_smoke(engines: list[str], clickhouse: bool, env: dict[str, str]) -> int:
    """Run dev/smoke.py in the gate group's environment; its exit code."""
    command = ["uv", "run", "--group", "gate", "python", "dev/smoke.py", "--engines", ",".join(engines)]
    return subprocess.run([*command, *(["--clickhouse"] if clickhouse else [])], cwd=ROOT, env=env).returncode


def parse(argv: list[str] | None) -> argparse.Namespace:
    """The command line."""
    ap = argparse.ArgumentParser(prog="dev/dev_stack.py", description=__doc__.splitlines()[0])
    ap.add_argument("command", choices=("run", "up", "status", "down"))
    ap.add_argument("--engines", default="postgres", help=f"comma list of {', '.join(ENGINE_SERVICES)} (default postgres)")
    ap.add_argument("--clickhouse", action="store_true", help="also MinIO and ClickHouse, and the smoke loads into ClickHouse")
    ap.add_argument(
        "--shared-stand",
        action="store_true",
        help="use the stand already running on the default ports instead of an isolated copy (the smoke writes into its databases and creates replication slots there)",
    )
    args = ap.parse_args(argv)
    args.engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    unknown = [e for e in args.engines if e not in ENGINE_SERVICES]
    if unknown or not args.engines:
        ap.error(f"--engines takes a comma list of {', '.join(ENGINE_SERVICES)}, got {unknown or 'nothing'}")
    return args


def status(args: argparse.Namespace) -> int:
    """Print what `run` would reuse, start or refuse, and start nothing."""
    missing = problems()
    for line in missing:
        print(f"dev: {line}")
    if missing:
        return 2
    services = services_for(args.engines, args.clickhouse)
    if args.shared_stand:
        steps = shared_plan(services)
    else:
        steps = own_plan(services, own_ports(services)[0])
    for step in steps:
        print(f"dev: {step.service}: {step.action} ({step.detail})")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run one command; the exit code."""
    args = parse(argv)
    if args.command == "down":
        return down()
    if args.command == "status":
        return status(args)
    code, ports = bring_up(args.engines, args.clickhouse, args.shared_stand)
    if code or args.command == "up":
        return code
    return run_smoke(args.engines, args.clickhouse, smoke_env(args.engines, args.clickhouse, ports, args.shared_stand))


if __name__ == "__main__":
    sys.exit(main())
