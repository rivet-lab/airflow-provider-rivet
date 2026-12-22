"""Where each setting of a source comes from: its own entry, the file's `defaults`, or the `template:` source's config."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

SETTING_FLAGS = {
    "schema": "--schema",
    "tls": "--tls",
    "tls_ca": "--tls-ca",
    "gcs_bucket": "--gcs-bucket",
    "bigquery_project": "--bigquery-project",
    "bigquery_dataset": "--bigquery-dataset",
}


def origins_of(
    own: Mapping[str, Any] | None, defaults: Mapping[str, Any] | None, inherited: Mapping[str, Any], template: str | None
) -> dict[str, str]:
    """The layer that gave each setting of a source its value: the source's own entry over `defaults` over the template's."""
    out: dict[str, str] = {}
    for key in SETTING_FLAGS:
        if key in (own or {}):
            out[key] = "the source's own entry"
        elif key in (defaults or {}):
            out[key] = "`defaults` of the sources file"
        elif key in inherited:
            out[key] = f"template `{template}` (its config)"
    return out
