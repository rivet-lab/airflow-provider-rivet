"""The preflight task line by line: what each of its checks says on the worker, and what it logs, publishes and writes."""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any

import pytest
from conftest import FakeTI
from test_first_run import Caps
from test_source_dags import Init, connection, lookup

from airflow_provider_rivet import checks
from airflow_provider_rivet._compat import AirflowFailException
from airflow_provider_rivet.capabilities import MIN_RIVET_VERSION, ProbeFailed
from airflow_provider_rivet.checks import Check
from airflow_provider_rivet.operators import RivetPreflightOperator, _value_of

BINARY_FIX = f"pip install 'rivet-cli>={'.'.join(map(str, MIN_RIVET_VERSION))}' in the image every Airflow service runs"
FLOOR = ".".join(map(str, MIN_RIVET_VERSION))


class L:
    """A line of the preflight as the task log shows it: its status and name exactly, whether it names a fix, and the values
    it carries (numbers, paths, names); the words around them are free."""

    def __init__(self, text: str) -> None:
        self.text = text

    @staticmethod
    def values(text: str) -> list[str]:
        found = re.findall(r"[\w.:/@(-]*[\d_./:@][\w.:/@)-]*|\b[A-Z][A-Z_]{2,}\b", text)
        return [v.strip(".,;:") for v in found if v.strip(".,;:")]

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, str):
            return NotImplemented
        return (
            other.partition(":")[0] == self.text.partition(":")[0]
            and (" -> fix: " in other) == (" -> fix: " in self.text)
            and all(v in other for v in self.values(self.text.partition(":")[2]))
        )

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"L({self.text!r})"


class Said:
    """A logger that keeps what it is told."""

    def __init__(self) -> None:
        self.lines: list[tuple[str, str]] = []

    def __getattr__(self, level: str) -> Any:
        return lambda fmt, *args: self.lines.append((level, fmt % args if args else fmt))


class Run:
    """One preflight task run: what it returned or raised, what it published, what it logged and wrote."""

    def __init__(self, init: Init, monkeypatch: pytest.MonkeyPatch) -> None:
        self.init, self.monkeypatch = init, monkeypatch
        self.said, self.written = Said(), []
        monkeypatch.setattr(RivetPreflightOperator, "log", self.said, raising=False)
        wrote = RivetPreflightOperator._write

        def write(op: Any, level: int, text: str) -> None:
            self.written.append((logging.getLevelName(level), text))
            wrote(op, level, text)

        monkeypatch.setattr(RivetPreflightOperator, "_write", write)
        monkeypatch.setattr(checks, "_optional", lambda *_: None)

    def __call__(self, caps: Caps | None = None, **kwargs: Any) -> Any:
        init = self.init
        self.monkeypatch.setattr("airflow_provider_rivet.operators.probe", lambda _: caps or Caps("0.33.0 (abc)", True))
        kwargs.setdefault(
            "env_from_connections", {"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(init.tmp / "odbc.ini")}}
        )
        kwargs.setdefault("rivet_bin", str(init.tmp / "bin" / "rivet"))
        self.op = RivetPreflightOperator(
            task_id="preflight",
            mode=kwargs.pop("mode", "cdc"),
            source_env="RIVET_SOURCE_URL",
            config=str(init.config),
            **{"state_dir": str(init.tmp / "state" / "shop"), **kwargs},
        )
        self.ti = FakeTI(task_id="preflight")
        try:
            self.out = self.op.execute({"ti": self.ti, "run_id": "r"})
        except Exception as exc:
            self.out = exc
        return self.out

    def payload(self) -> dict[str, Any]:
        """What the task returned, or published when it failed."""
        if isinstance(self.out, dict):
            return self.out
        [payload] = [v for (task, _), v in self.ti.store.items() if task == "preflight"]
        return payload

    def lines(self) -> list[str]:
        """The check lines, the temporary folder written as `T`."""
        return [line.replace(str(self.init.tmp), "T") for line in self.payload()["checks"]]


def op_of(init: Init, **kwargs: Any) -> RivetPreflightOperator:
    kwargs.setdefault("source_env", "RIVET_SOURCE_URL")
    kwargs.setdefault("env_from_connections", {"RIVET_SOURCE_URL": {"conn_id": "shop", "odbc_ini": str(init.tmp / "odbc.ini")}})
    return RivetPreflightOperator(
        task_id="p", mode="cdc", config=str(init.config), state_dir=str(init.tmp / "state" / "shop"), **kwargs
    )


@pytest.fixture
def init(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Init:
    return Init(tmp_path, monkeypatch)


@pytest.fixture
def run(init: Init, monkeypatch: pytest.MonkeyPatch) -> Run:
    return Run(init, monkeypatch)


NO_DRIVER = L(
    "SKIP mysql cdc: no MySQL driver on this worker (MySQLdb or pymysql), so it was not reached -> fix: run by hand: SELECT "
    "@@log_bin, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata; SHOW GRANTS"
)


def test_before_init_every_line_of_the_preflight_is_told_with_where_and_why(init: Init, run: Run) -> None:
    out = run(init_args=["--gcs-bucket", "b", "--tls", "disable"])
    assert out["decision"] == "pass" and out["command"] == "preflight"
    assert run.lines() == [
        L("PASS rivet binary: rivet 0.33.0 (abc) at T/bin/rivet"),
        L("PASS config folder: T is writable; T/cfg is created there"),
        L("PASS state folder: T/state is writable"),
        NO_DRIVER,
        L("PASS baseline: 2 tables in one stream; each baseline is read through its batch recipe"),
        L("SKIP gcs gs://b/: google-cloud-storage is not installed -> fix: run by hand: gcloud storage ls gs://b/"),
    ]


def test_the_task_log_gets_each_line_at_its_level_and_the_count_of_each_outcome(
    init: Init, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(checks, "mysql_source", lambda conn, server_id: [Check("mysql cdc", "WARN", "a warning", "a fix")])
    run(init_args=["--gcs-bucket", "b"], caps=Caps("0.20.0", False))
    shown = [(level, text.split(" ")[0]) for level, text in run.written if text.split(" ")[0] in ("PASS", "WARN", "FAIL", "SKIP")]
    assert shown == [
        ("ERROR", "FAIL"),
        ("INFO", "PASS"),
        ("INFO", "PASS"),
        ("WARNING", "WARN"),
        ("INFO", "PASS"),
        ("INFO", "SKIP"),
    ]
    assert ("info", "preflight: 3 PASS, 1 WARN, 1 FAIL, 1 SKIP") in run.said.lines


def test_a_failed_check_fails_the_task_without_a_retry_and_publishes_the_lines_with_the_error(init: Init, run: Run) -> None:
    out = run(caps=Caps("0.20.0", False))
    assert isinstance(out, AirflowFailException)
    assert str(out) == "preflight: 1 check(s) failed: rivet binary; each line above says what to change"
    payload = run.payload()
    assert payload["decision"] == "fail" and payload["command"] == "preflight" and payload["units"] == []
    assert payload["error"]["class"] == "refusal" and payload["error"]["retryable"] is False
    assert run.lines()[0] == (
        L(f"FAIL rivet binary: rivet 0.20.0 at T/bin/rivet; this provider needs {FLOOR} or later -> fix: {BINARY_FIX}")
    )


def test_two_failed_checks_are_named_in_the_order_they_ran(init: Init, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    def denied(folder: Path) -> None:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(checks, "write_probe", denied)
    out = run(caps=Caps("0.20.0", False))
    assert str(out).startswith("preflight: ")
    assert "failed: rivet binary; config folder; state folder;" in str(out)


def test_a_binary_that_cannot_be_probed_is_a_failure_with_the_reason_and_stops_the_checks_that_need_it(
    init: Init, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(binary: str) -> None:
        raise ProbeFailed("`rivet --version` exited 3")

    run(init_args=["--gcs-bucket", "b"])
    monkeypatch.setattr("airflow_provider_rivet.operators.probe", broken)
    found = run.op._binary({})
    assert found == (None, [Check("rivet binary", "FAIL", "`rivet --version` exited 3", BINARY_FIX)])


def test_a_binary_that_cannot_be_found_is_a_failure_with_the_reason(init: Init, run: Run) -> None:
    run(rivet_bin=str(init.tmp / "no-such-rivet"))
    [first] = [line for line in run.lines() if line.startswith("FAIL rivet binary")]
    assert first.endswith(f" -> fix: {BINARY_FIX}") and "no-such-rivet" in first
    assert not any(line.startswith("PASS baseline") for line in run.lines())
    assert init.calls() == []


def test_a_config_rivet_cannot_read_is_the_one_failed_check(init: Init, run: Run) -> None:
    init.config.parent.mkdir()
    init.config.write_text("exports: [unclosed")
    out = run()
    assert isinstance(out, AirflowFailException)
    [line] = run.lines()
    assert line.startswith("FAIL config: [RIVET_AIRFLOW_CONFIG_UNREADABLE] cannot read config T/cfg/shop.yaml: ")
    assert line.endswith("-> fix: fix T/cfg/shop.yaml, or move it aside so `init` writes it again")


def test_a_written_config_is_read_with_the_variables_the_task_names(init: Init, run: Run) -> None:
    init.run(init_args=["--tls", "disable"])
    init.config.write_text(init.config.read_text().replace("dataset: shop", "dataset: ${DATASET}"))
    run(env={"DATASET": "from_env"})
    assert any(line.startswith("PASS rivet check") for line in run.lines())
    assert ("info", "writes   bigquery p.from_env") in run.said.lines


def test_a_state_folder_that_is_missing_must_have_its_parent_and_is_made_there(init: Init, run: Run) -> None:
    (init.tmp / "state").rmdir()
    run()
    assert (
        L(
            "FAIL state folder: T/state does not exist on this worker -> fix: mount the volume at this path in every Airflow service"
        )
        in run.lines()
    )
    assert L("PASS config folder: T is writable; T/cfg is created there") in run.lines()


def test_a_task_with_no_state_folder_keeps_its_state_beside_the_config(init: Init, run: Run) -> None:
    init.config.parent.mkdir()
    run(state_dir=None)
    assert L("PASS state folder: T/cfg is writable") in run.lines()


def test_a_batch_source_is_not_checked_for_cdc(init: Init, run: Run) -> None:
    run(mode="batch")
    assert [line.split(":")[0] for line in run.lines()] == [
        "PASS rivet binary",
        "PASS config folder",
        "PASS state folder",
        "SKIP bucket",
    ]
    assert init.calls() == []


def test_a_stream_with_a_checkpoint_has_reached_its_bucket_and_dataset_already(init: Init, run: Run) -> None:
    init.run(init_args=["--tls", "disable"])
    (init.tmp / "state" / "shop" / "cdc").mkdir(parents=True, exist_ok=True)
    (init.tmp / "state" / "shop" / "cdc" / "shop_cdc.ckpt").write_text("pos")
    run()
    assert L("SKIP bucket and dataset: the stream has a checkpoint, so its first run reached them") in run.lines()


def test_no_source_env_is_no_baseline_and_no_source_to_reach(init: Init, run: Run) -> None:
    out = op_of(init, source_env=None)
    assert out._baseline("rivet", {}, init.tmp / "state" / "shop") == Check(
        "baseline", "SKIP", "no `source_env`, so `rivet init --discover` did not run"
    )
    assert out._source({}, {}) == [
        Check("source", "SKIP", "env_from_connections names no `source` entry, so the source was not reached")
    ]


def test_a_source_with_no_entry_for_its_env_is_skipped_by_name(init: Init, run: Run) -> None:
    op = op_of(init)
    assert op._source({}, {}) == [
        Check("source", "SKIP", "env_from_connections names no `RIVET_SOURCE_URL` entry, so the source was not reached")
    ]
    plain = op_of(init, source_env=None)
    assert plain._source({"source": {"url_env": "MY_URL"}}, {})[0].detail.startswith(
        "env_from_connections names no `MY_URL` entry"
    )


@pytest.mark.parametrize(("conn_type", "called"), [("mysql", "mysql"), ("postgres", "postgres"), ("postgresql", "postgres")])
def test_a_source_connection_is_checked_by_its_type(
    init: Init, monkeypatch: pytest.MonkeyPatch, conn_type: str, called: str
) -> None:
    seen: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        checks, "mysql_source", lambda conn, server_id: seen.append(("mysql", conn.conn_id, server_id)) or ["mysql"]
    )
    monkeypatch.setattr(checks, "postgres_source", lambda conn: seen.append(("postgres", conn.conn_id)) or ["postgres"])
    lookup(monkeypatch, {"shop": connection("shop", conn_type)})
    op = op_of(init)
    refs = {"RIVET_SOURCE_URL": {"conn_id": "shop"}}
    assert op._source({}, refs) == [called]
    assert seen[0][0] == called and seen[0][1] == "shop"
    assert (seen[0][2] if called == "mysql" else None) in (None,)


def test_a_mysql_source_is_given_the_replica_id_the_config_names_or_rivets_default(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(checks, "mysql_source", lambda conn, server_id: seen.append(server_id) or [])
    lookup(monkeypatch, {"shop": connection("shop", "mysql")})
    op = op_of(init)
    refs = {"RIVET_SOURCE_URL": {"conn_id": "shop"}}
    op._source({"exports": [{"mode": "cdc", "cdc": {"server_id": 55}}]}, refs)
    op._source({"exports": [{"mode": "cdc"}]}, refs)
    op._source({}, refs)
    assert seen == [55, checks.RIVET_DEFAULT_SERVER_ID, None]


def test_a_source_of_another_type_is_skipped_naming_the_connection_and_its_type(
    init: Init, monkeypatch: pytest.MonkeyPatch
) -> None:
    lookup(monkeypatch, {"shop": connection("shop", "mssql")})
    op = op_of(init)
    assert op._source({}, {"RIVET_SOURCE_URL": {"conn_id": "shop"}}) == [
        Check("source", "SKIP", "Connection `shop` is of type `mssql`; only MySQL and PostgreSQL are checked")
    ]


def test_the_command_line_value_of_a_flag_is_the_last_one_given_in_either_form() -> None:
    assert _value_of(["--gcs-bucket", "a", "--gcs-bucket=b"], "--gcs-bucket") == "b"
    assert _value_of(["--gcs-bucket=a", "--gcs-bucket", "b"], "--gcs-bucket") == "b"
    assert _value_of(["--gcs-bucket"], "--gcs-bucket") is None
    assert _value_of(["--gcs-bucket-x=1", "--other", "v"], "--gcs-bucket") is None
    assert _value_of(["--gcs-bucket=a=b"], "--gcs-bucket") == "a=b"
    assert _value_of([], "--x") is None
