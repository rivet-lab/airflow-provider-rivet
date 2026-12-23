"""The Google Cloud checks: the bucket, the dataset and the credentials a load reaches them with."""

from __future__ import annotations

import uuid
from typing import Any

from . import base
from .base import FAIL, PASS, SKIP, WARN, Check

GCP_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
GOOGLE_TIMEOUT = 15
_DENIED = frozenset({"Forbidden", "Unauthorized", "Unauthenticated", "PermissionDenied", "PermissionError"})


def _same_place(dataset: str, bucket: str) -> bool:
    """Whether a load can read the bucket from the dataset: one location, or a region inside the other's multi-region."""
    a, b = dataset.lower(), bucket.lower()
    regions = {"us": "us-", "eu": "europe-"}
    return a == b or (a in regions and b.startswith(regions[a])) or (b in regions and a.startswith(regions[b]))


def _google_client(module: str, key_file: str | None, project: str | None = None) -> Any:
    """A client of `module` on rivet's key file or the default credentials; None when `module` is not installed."""
    lib = base.optional_modules(module)
    if lib is None:
        return None
    if not key_file:
        return lib.Client(project=project) if project else lib.Client()
    credentials, own_project = base.optional_modules("google.auth").load_credentials_from_file(key_file, scopes=[GCP_SCOPE])
    return lib.Client(credentials=credentials, project=project or own_project)


def _credentials_failed(name: str, key_file: str | None, exc: Exception) -> Check:
    """The check of a client that could not be made from the worker's credentials."""
    source = f"the key file {key_file}" if key_file else "the default credentials"
    return Check(
        name,
        FAIL,
        f"cannot use {source} ({type(exc).__name__}: {exc})",
        "GOOGLE_APPLICATION_CREDENTIALS names a file every worker can read: a service account key or the file of "
        "`gcloud auth application-default login`",
    )


def _denied(exc: Exception) -> bool:
    """Whether Google (or the key) refused the call, as against a network or service failure."""
    return type(exc).__name__ in _DENIED or getattr(exc, "code", None) in (401, 403)


def _reach_advice(exc: Exception, role_fix: str, where: str) -> str:
    """What to do about a failed Google call: the role for a refusal, the network or endpoint for anything else."""
    if _denied(exc):
        return role_fix
    return (
        f"the worker cannot reach {where}: check its network, proxy and DNS to the Google endpoint (or `STORAGE_EMULATOR_HOST` "
        "for an emulator), then run again; no IAM role is involved"
    )


def gcs(bucket: str, prefix: str, client: Any = None, key_file: str | None = None) -> tuple[list[Check], str | None]:
    """Write, list and delete a small object under the stream's prefix, as rivet will; the bucket's location."""
    name = f"gcs gs://{bucket}/{prefix}"
    if client is None:
        try:
            client = _google_client("google.cloud.storage", key_file)
        except Exception as exc:
            return [_credentials_failed(name, key_file, exc)], None
        if client is None:
            return [
                Check(name, SKIP, "google-cloud-storage is not installed", f"run by hand: gcloud storage ls gs://{bucket}/")
            ], None
    try:
        handle = client.lookup_bucket(bucket, timeout=GOOGLE_TIMEOUT, retry=None)
    except Exception as exc:
        return [
            Check(
                name,
                FAIL,
                f"cannot read the bucket ({type(exc).__name__}: {exc})",
                _reach_advice(exc, "grant the worker's identity roles/storage.objectAdmin on it", "storage.googleapis.com"),
            )
        ], None
    if handle is None:
        return [
            Check(
                name, FAIL, "the bucket does not exist", f"gcloud storage buckets create gs://{bucket} --location=<the dataset's>"
            )
        ], None
    blob = handle.blob(f"{prefix}.rivet-airflow-preflight-{uuid.uuid4().hex}")
    try:
        blob.upload_from_string(b"", timeout=GOOGLE_TIMEOUT)
        list(client.list_blobs(bucket, prefix=prefix, max_results=1, timeout=GOOGLE_TIMEOUT))
        blob.delete(timeout=GOOGLE_TIMEOUT)
    except Exception as exc:
        return [
            Check(
                name,
                FAIL,
                f"cannot write, list and delete there ({type(exc).__name__}: {exc})",
                _reach_advice(
                    exc, "grant the worker's identity roles/storage.objectAdmin on the bucket", "storage.googleapis.com"
                ),
            )
        ], handle.location
    return [Check(name, PASS, f"exists in {handle.location}; an object was written, listed and deleted")], handle.location


def bigquery(
    project: str, dataset: str, bucket_location: str | None, client: Any = None, key_file: str | None = None
) -> list[Check]:
    """The dataset exists, sits where the bucket is, and the identity can create and drop a table in it."""
    name = f"bigquery {project}.{dataset}"
    if client is None:
        try:
            client = _google_client("google.cloud.bigquery", key_file, project)
        except Exception as exc:
            return [_credentials_failed(name, key_file, exc)]
        if client is None:
            return [Check(name, SKIP, "google-cloud-bigquery is not installed", f"run by hand: bq show {project}:{dataset}")]
    try:
        ds = client.get_dataset(f"{project}.{dataset}", timeout=GOOGLE_TIMEOUT, retry=None)
    except Exception as exc:
        missing = type(exc).__name__ == "NotFound"
        return [
            Check(
                name,
                FAIL,
                "the dataset does not exist" if missing else f"cannot read it ({type(exc).__name__}: {exc})",
                f"bq mk --dataset --location=<the bucket's> {project}:{dataset}"
                if missing
                else _reach_advice(exc, "grant roles/bigquery.dataEditor and roles/bigquery.jobUser", "bigquery.googleapis.com"),
            )
        ]
    out = []
    if bucket_location and not _same_place(str(ds.location), str(bucket_location)):
        out.append(
            Check(
                f"{name} location",
                WARN,
                f"the dataset is in {ds.location}, the bucket in {bucket_location}",
                "a load reads a bucket in the dataset's location (or a region inside its multi-region); put them together",
            )
        )
    table = f"{project}.{dataset}._rivet_airflow_preflight_{uuid.uuid4().hex[:12]}"
    try:
        client.query(f"CREATE TABLE `{table}` (id INT64); DROP TABLE `{table}`;", timeout=GOOGLE_TIMEOUT, retry=None).result(
            timeout=GOOGLE_TIMEOUT
        )
    except Exception as exc:
        out.append(
            Check(
                name,
                FAIL,
                f"cannot create and drop a table there ({type(exc).__name__}: {exc})",
                _reach_advice(
                    exc,
                    "grant roles/bigquery.dataEditor on the dataset and roles/bigquery.jobUser on the project",
                    "bigquery.googleapis.com",
                ),
            )
        )
        return out
    out.insert(0, Check(name, PASS, f"exists in {ds.location}; a table was created and dropped"))
    return out
