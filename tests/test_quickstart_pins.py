"""The quickstart's pins agree: the provider its image installs satisfies the DAG files' NEEDS_PROVIDER, the compose files
name the Dockerfile's default, and no image floats."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from airflow_provider_rivet import __version__
from airflow_provider_rivet.versions import version_tuple

ROOT = Path(__file__).resolve().parents[1]
QUICKSTART = ROOT / "quickstart"
DOCKERFILE = (QUICKSTART / "Dockerfile").read_text()
GUARDED = (QUICKSTART / "dags" / "rivet_quickstart.py", ROOT / "examples" / "rivet_cdc_per_source.py")
COMPOSE = {v: yaml.safe_load((QUICKSTART / f"airflow-{v}" / "docker-compose.yaml").read_text()) for v in ("2.10", "3.3")}


def needs(path: Path) -> str:
    """The provider version a DAG file refuses to parse below."""
    found = re.search(r'^NEEDS_PROVIDER = "([\d.]+)"$', path.read_text(), re.M)
    if found is None:
        pytest.fail(f"{path} has no NEEDS_PROVIDER")
    return found.group(1)


def default_provider() -> str:
    """`local` (this checkout) or the version the image installs from PyPI when no build arg says otherwise."""
    found = re.search(r"^ARG PROVIDER=(\S+)$", DOCKERFILE, re.M)
    if found is None:
        pytest.fail("the Dockerfile has no ARG PROVIDER")
    return found.group(1)


def test_the_dag_files_ask_for_the_same_provider_and_this_checkout_has_it() -> None:
    asked = {needs(p) for p in GUARDED}
    assert len(asked) == 1, asked
    assert version_tuple(__version__) >= version_tuple(asked.pop()), f"this checkout is {__version__}"


def test_the_image_installs_a_provider_the_dag_files_accept() -> None:
    provider = default_provider()
    have = __version__ if provider == "local" else provider
    assert version_tuple(have) >= version_tuple(needs(GUARDED[0])), f"the image installs {have}"


@pytest.mark.parametrize("version", sorted(COMPOSE))
def test_compose_builds_the_dockerfile_from_the_repository_root_and_names_its_default_provider(version: str) -> None:
    build = COMPOSE[version]["x-airflow-common"]["build"]
    assert (QUICKSTART / f"airflow-{version}" / build["context"]).resolve() == ROOT, build["context"]
    assert (ROOT / build["dockerfile"]).resolve() == QUICKSTART / "Dockerfile", build["dockerfile"]
    assert build["args"]["PROVIDER"] == "${RIVET_PROVIDER:-" + default_provider() + "}", build["args"]
    assert (QUICKSTART / "Dockerfile.dockerignore").is_file(), "the image context is the whole repository without it"


def test_the_env_example_names_the_dockerfiles_default_provider() -> None:
    assert f"\nRIVET_PROVIDER={default_provider()}\n" in (QUICKSTART / ".env.example").read_text(), ".env.example"


@pytest.mark.parametrize("version", sorted(COMPOSE))
def test_no_image_floats(version: str) -> None:
    images = [s["image"] for s in COMPOSE[version]["services"].values() if "image" in s]
    assert len(images) > 5, images
    for image in images:
        assert "@sha256:" in image or re.search(r":\d[\w.-]*$", image), f"{image} has no version tag or digest"


@pytest.mark.parametrize("version", sorted(COMPOSE))
def test_the_stack_needs_no_host_folder_owned_by_a_user_id(version: str) -> None:
    common = COMPOSE[version]["x-airflow-common"]
    host_binds = [v for v in common["volumes"] if v.startswith(".")]
    assert host_binds == ["../dags:/opt/airflow/dags"], host_binds


@pytest.mark.parametrize("version", sorted(COMPOSE))
def test_the_host_ports_are_the_env_examples_and_the_docs(version: str) -> None:
    env = dict(
        line.split("=", 1) for line in (QUICKSTART / ".env.example").read_text().splitlines() if re.match(r"\w+_PORT=", line)
    )
    quick = (ROOT / "docs" / "quickstart.md").read_text()
    published = {
        m.group(1): m.group(2)
        for s in COMPOSE[version]["services"].values()
        for p in s.get("ports", [])
        if (m := re.search(r"\$\{(\w+_PORT):-(\d+)\}", p))
    }
    assert published == env, (published, env)
    assert all(f"localhost:{port}" in quick for port in published.values()), published
