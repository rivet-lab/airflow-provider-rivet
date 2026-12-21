"""dev/smoke.py compares Parquet with its source through rivet's own verify_export, loaded from the rivet checkout."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def test_the_fingerprint_comes_from_rivets_verify_export_in_the_rivet_checkout(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = importlib.util.spec_from_file_location("smoke", ROOT / "dev" / "smoke.py")
    smoke = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke)
    monkeypatch.setenv("RIVET_SRC", str(ROOT.parent / "rivet"))
    verify = smoke.load_verify_export()
    assert [a for a, _ in verify.fingerprint_exprs([("id", "BIGINT"), ("name", "VARCHAR")], "id")] == [
        "rows",
        "distinct_id",
        "nn_id",
        "sum_id",
        "nn_name",
        "len_name",
    ]
