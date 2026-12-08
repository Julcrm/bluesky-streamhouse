"""Tests for the Dagster code locations of both branches (needs the dbt manifests:
`make dbt-parse`)."""

import subprocess
import sys
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from dagster import (
    DagsterRunStatus,
    RunRequest,
    SkipReason,
    build_schedule_context,
    instance_for_test,
)

from src.dagster.assets import dbt_project

pytestmark = pytest.mark.skipif(
    not dbt_project.manifest_path.exists(), reason="dbt manifest missing (make dbt-parse)"
)


def test_definitions_load() -> None:
    """One job over Bronze and every dbt model, one schedule, dbt tests as checks."""
    from src.dagster.definitions import defs, silver_gold_job

    job = defs.get_job_def(silver_gold_job.name)
    keys = {key.to_user_string() for key in job.asset_layer.executable_asset_keys}
    assert "bluesky/duckdb/bronze/quix_bronze" in keys
    assert {"bluesky/duckdb/silver/silver_posts", "bluesky/duckdb/gold/gold_hashtags_hour"} <= keys
    assert len(defs.get_repository_def().asset_graph.asset_check_keys) > 0


@pytest.fixture
def b_day_running(monkeypatch) -> None:
    """The calendar gives a running day to the DuckDB branch."""
    monkeypatch.setattr("src.dagster.definitions.transform_due", lambda: "day 2026-10-08 is open")


def test_schedule_runs_when_idle(b_day_running) -> None:
    """A day of the DuckDB branch and no run in progress: the schedule requests a run."""
    from src.dagster.definitions import silver_gold_schedule

    with instance_for_test() as instance:
        result = silver_gold_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, RunRequest)


def test_schedule_skips_outside_branch_b_days(monkeypatch) -> None:
    """A Spark day (or no calendar): no dbt in the DuckDB branch, its CPU would bias the
    Spark branch's measures."""
    from src.dagster.definitions import silver_gold_schedule

    monkeypatch.setattr("src.dagster.definitions.transform_due", lambda: None)
    with instance_for_test() as instance:
        result = silver_gold_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, SkipReason)


def test_schedule_skips_while_a_run_is_active(b_day_running) -> None:
    """A catch-up run still going: the next tick is skipped, never two runs at once."""
    from src.dagster.definitions import defs, silver_gold_job, silver_gold_schedule

    with instance_for_test() as instance:
        instance.create_run_for_job(
            job_def=defs.get_job_def(silver_gold_job.name), status=DagsterRunStatus.STARTED
        )
        result = silver_gold_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, SkipReason)


def test_stop_terminates_a_running_dbt_process() -> None:
    """A dbt subprocess left running by a failed op is stopped before the retry."""
    from src.dagster.dbt_common import stop_process

    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    stop_process(process, timeout=5)
    assert process.poll() is not None


def _run_from(location: str, job_name: str = "__ASSET_JOB") -> SimpleNamespace:
    """A run as launched by the dagster-workspace from a given code location."""
    origin = SimpleNamespace(
        repository_origin=SimpleNamespace(
            code_location_origin=SimpleNamespace(location_name=location)
        )
    )
    return SimpleNamespace(remote_job_origin=origin, job_name=job_name)


def test_manual_materialization_of_this_location_blocks_the_schedule() -> None:
    """A "Materialize all" from the UI runs as __ASSET_JOB: it must block the schedule."""
    from src.dagster.definitions import blocks_schedule

    assert blocks_schedule(_run_from("bluesky_duckdb"))


def test_runs_of_other_locations_do_not_block() -> None:
    """velib runs share the Dagster instance but never block the DuckDB branch."""
    from src.dagster.definitions import blocks_schedule

    assert not blocks_schedule(_run_from("velib_lakehouse", "velib_pipeline_job"))


def test_maintenance_job_loads() -> None:
    """Both catalogs, storage with its two blocking checks, run purge; one alert sensor."""
    from src.dagster.definitions import defs, maintenance_job

    job = defs.get_job_def(maintenance_job.name)
    keys = {key.to_user_string() for key in job.asset_layer.executable_asset_keys}
    assert keys == {
        "bluesky/duckdb/maintenance/bronze_maintenance",
        "bluesky/duckdb/maintenance/transform_maintenance",
        "bluesky/duckdb/maintenance/lake_storage",
        "bluesky/duckdb/maintenance/housekeeping",
    }
    checks = {key.name for key in defs.get_repository_def().asset_graph.asset_check_keys}
    assert {"bucket_under_alert", "catalog_under_alert"} <= checks
    assert defs.get_sensor_def("failure_alert_sensor") is not None
    assert defs.get_sensor_def("calendar_alert_sensor") is not None


def _calendar_owner(monkeypatch, owner: str | None) -> None:
    """Calendar whose latest opened day belongs to `owner`."""
    from src.alternation import calendar as cal

    class _Conn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(cal, "connect_benchmark", _Conn)
    monkeypatch.setattr(cal.CalendarStore, "__init__", lambda self, conn: None)
    monkeypatch.setattr(cal.CalendarStore, "owner", lambda self: owner)


def test_maintenance_schedule_skips_while_previous_maintenance_runs(monkeypatch) -> None:
    """Two maintenance runs would CHECKPOINT the same catalogs at once."""
    from src.dagster.definitions import defs, maintenance_job, maintenance_schedule

    _calendar_owner(monkeypatch, "duckdb")
    with instance_for_test() as instance:
        assert isinstance(
            maintenance_schedule(build_schedule_context(instance=instance)), RunRequest
        )
        instance.create_run_for_job(
            job_def=defs.get_job_def(maintenance_job.name), status=DagsterRunStatus.STARTED
        )
        result = maintenance_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, SkipReason)


@pytest.mark.parametrize(("owner", "expected"), [("duckdb", RunRequest), ("spark", SkipReason)])
def test_maintenance_only_while_duckdb_owns_the_latest_day(monkeypatch, owner, expected):
    """After a Spark day, the previous night's own snapshots are over 24 h old and would
    trip the guard although no reader has anything to read (2026-10-09)."""
    from src.dagster.definitions import maintenance_schedule

    _calendar_owner(monkeypatch, owner)
    with instance_for_test() as instance:
        result = maintenance_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, expected)


def test_maintenance_skips_when_the_calendar_is_unreachable(monkeypatch) -> None:
    from src.alternation import calendar as cal
    from src.dagster.definitions import maintenance_schedule

    def _down():
        raise OSError("connection refused")

    monkeypatch.setattr(cal, "connect_benchmark", _down)
    with instance_for_test() as instance:
        result = maintenance_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, SkipReason)


def test_purge_only_counts_runs_of_this_location() -> None:
    """The instance is shared with velib: its runs are never purged."""
    from src.dagster.runs import in_location

    assert in_location(_run_from("bluesky_duckdb"))
    assert not in_location(_run_from("velib_lakehouse", "velib_pipeline_job"))
    assert not in_location(SimpleNamespace(remote_job_origin=None, job_name="x"))


def test_failure_email_skipped_without_configuration(monkeypatch) -> None:
    """No Resend key nor Pushover token: nothing is sent, the sensor only logs."""
    from src import config
    from src.dagster.sensors import send_failure_email

    monkeypatch.setattr(config, "RESEND_API_KEY", "")
    monkeypatch.setattr(config, "PUSHOVER_TOKEN", "")
    assert send_failure_email("run", "job", "error") is False


def test_failure_alert_pushes_and_emails_even_if_push_fails(monkeypatch) -> None:
    """Push within Pushover's limits; a failing push does not stop the email."""
    import requests

    from src import config
    from src.dagster import alerts

    for name in ("RESEND_API_KEY", "ALERT_EMAIL", "PUSHOVER_TOKEN", "PUSHOVER_USER"):
        monkeypatch.setattr(config, name, "x")
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        status = 500 if "pushover" in url else 200
        return SimpleNamespace(raise_for_status=lambda: status == 500 and requests.HTTPError())

    monkeypatch.setattr(alerts.requests, "post", post)
    assert alerts.send_failure_email("run", "job", "e" * 5000) is True
    push, email = calls
    assert len(push[1]["data"]["message"]) == 1024
    assert "api.resend.com" in email[0]

    def failing_post(url, **kwargs):
        calls.append(url)
        if "pushover" in url:
            raise requests.ConnectionError("down")
        return SimpleNamespace(raise_for_status=lambda: None)

    calls.clear()
    monkeypatch.setattr(alerts.requests, "post", failing_post)
    with pytest.raises(requests.ConnectionError):
        alerts.send_failure_email("run", "job", "error")
    assert any("api.resend.com" in url for url in calls)


@pytest.mark.parametrize(
    ("module", "engine"),
    [("src.dagster.definitions", "duckdb"), ("src.dagster.spark_definitions", "spark")],
)
def test_every_asset_sits_in_the_project_and_engine_folder(module: str, engine: str) -> None:
    """The Dagster catalog is shared with velib: every key starts with
    `bluesky/<engine>/<layer>` (D30), each layer is an asset group. The calendar is
    neutral: `bluesky/alternation/branch_calendar`."""
    import importlib

    graph = importlib.import_module(module).defs.get_repository_def().asset_graph
    layers = {"bronze", "silver", "gold", "maintenance", "alternation", "benchmark"}
    for key in graph.get_all_asset_keys():
        if key.path == ["bluesky", "alternation", "branch_calendar"]:
            continue
        assert key.path[:2] == ["bluesky", engine] and key.path[2] in layers, key
        assert graph.get(key).group_name == key.path[2], key


def test_reaper_closes_unfinished_runs_of_this_location_only() -> None:
    """At code server startup, runs left STARTED or CANCELING by the previous container
    are closed; finished runs and other projects' runs are left alone."""
    from src.dagster.definitions import defs, silver_gold_job
    from src.dagster.reap_runs import reap_orphan_runs

    with instance_for_test() as instance:
        job = defs.get_job_def(silver_gold_job.name)
        started = instance.create_run_for_job(job_def=job, status=DagsterRunStatus.STARTED)
        canceling = instance.create_run_for_job(job_def=job, status=DagsterRunStatus.CANCELING)
        other = instance.create_run_for_job(job_def=job, status=DagsterRunStatus.STARTED)
        done = instance.create_run_for_job(job_def=job, status=DagsterRunStatus.SUCCESS)
        reaped = reap_orphan_runs(instance, is_ours=lambda run: run.run_id != other.run_id)
        status = {r: instance.get_run_by_id(r).status for r in (started.run_id, canceling.run_id)}

        assert set(reaped) == {started.run_id, canceling.run_id}
        assert status[started.run_id] == DagsterRunStatus.FAILURE
        assert status[canceling.run_id] == DagsterRunStatus.CANCELED
        assert instance.get_run_by_id(other.run_id).status == DagsterRunStatus.STARTED
        assert instance.get_run_by_id(done.run_id).status == DagsterRunStatus.SUCCESS


def test_spark_code_location_loads_without_branch_b() -> None:
    """The Spark branch's code location: dbt-spark Silver/Gold under bluesky/spark (D30), Iceberg
    maintenance, its own schedules and alert sensor, and no module of the DuckDB branch's
    (DuckDB, its dbt project): the code server of the Spark branch stays free of them."""
    from src.dagster.spark_definitions import defs, iceberg_maintenance_job, spark_silver_gold_job

    job = defs.get_job_def(iceberg_maintenance_job.name)
    keys = {key.to_user_string() for key in job.asset_layer.executable_asset_keys}
    assert keys == {
        "bluesky/spark/maintenance/iceberg_bronze_maintenance",
        "bluesky/spark/maintenance/iceberg_transform_maintenance",
        "bluesky/spark/maintenance/housekeeping",
    }
    # One maintenance step at a time on the shared Thrift server
    assert iceberg_maintenance_job.config["execution"]["config"]["multiprocess"] == {
        "max_concurrent": 1
    }
    job = defs.get_job_def(spark_silver_gold_job.name)
    keys = {key.to_user_string() for key in job.asset_layer.executable_asset_keys}
    assert "bluesky/spark/bronze/spark_bronze" in keys
    assert {"bluesky/spark/silver/silver_posts", "bluesky/spark/gold/gold_hashtags_hour"} <= keys
    for name in (
        "spark_silver_gold_schedule",
        "spark_nightly_checks_schedule",
        "iceberg_maintenance_schedule",
    ):
        assert defs.get_schedule_def(name) is not None
    assert defs.get_sensor_def("spark_failure_alert_sensor") is not None
    assert defs.get_sensor_def("iceberg_completeness_sensor") is not None
    # In a fresh interpreter: loading the Spark branch must not load the DuckDB branch's
    # modules, nor
    # PySpark: every Spark statement goes through the Thrift server (5d)
    loaded = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, src.dagster.spark_definitions; print([m for m in sys.modules "
            "if m in ('src.dagster.assets', 'src.processing.backlog', 'duckdb', 'pyspark')])",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert loaded == "[]"


@pytest.mark.parametrize(
    ("days", "expected"),
    [([], SkipReason), (["spark"], RunRequest), (["duckdb"], SkipReason)],
)
def test_spark_schedule_runs_on_branch_spark_days_only(monkeypatch, days, expected) -> None:
    """Silver/Gold of the Spark branch every 15 min on Spark days only, like the DuckDB
    branch's on DuckDB days."""
    from datetime import date

    from src.alternation import calendar as cal
    from src.dagster.spark_definitions import spark_silver_gold_schedule

    rows = [
        cal.CalendarDay(date(2026, 10, 8), b, None, {0: 0}, None, "watermark", cal.OPEN)
        for b in days
    ]
    monkeypatch.setattr("src.alternation.monitor.recent_days", lambda: rows)
    with instance_for_test() as instance:
        result = spark_silver_gold_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, expected)


@pytest.mark.parametrize(("owner", "expected"), [("spark", RunRequest), ("duckdb", SkipReason)])
def test_iceberg_maintenance_only_while_a_owns_the_latest_day(monkeypatch, owner, expected):
    """The Thrift server runs only while the Spark branch owns the latest opened day (D6
    revised)."""
    from src.alternation import calendar as cal
    from src.dagster.spark_definitions import iceberg_maintenance_schedule

    class _Conn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(cal, "connect_benchmark", _Conn)
    monkeypatch.setattr(cal.CalendarStore, "__init__", lambda self, conn: None)
    monkeypatch.setattr(cal.CalendarStore, "owner", lambda self: owner)
    with instance_for_test() as instance:
        result = iceberg_maintenance_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, expected)


@pytest.mark.parametrize(
    ("days", "expected"),
    [([], SkipReason), (["spark"], RunRequest), (["duckdb"], SkipReason)],
)
def test_hourly_compaction_on_spark_days_only(monkeypatch, days, expected) -> None:
    """Hourly Bronze compaction (D33) only while the Spark branch's Silver/Gold is due."""
    from datetime import date

    from src.alternation import calendar as cal
    from src.dagster.spark_definitions import iceberg_compaction_schedule

    rows = [
        cal.CalendarDay(date(2026, 10, 8), b, None, {0: 0}, None, "watermark", cal.OPEN)
        for b in days
    ]
    monkeypatch.setattr("src.alternation.monitor.recent_days", lambda: rows)
    with instance_for_test() as instance:
        result = iceberg_compaction_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, expected)


def test_hourly_compaction_skips_behind_a_long_run(monkeypatch) -> None:
    """Behind the morning catch-up (longer than the wait), no failure: next hour compacts."""
    from dagster import Failure, build_asset_context

    from src.dagster import spark_definitions

    def timeout(*args, **kwargs):
        raise Failure("Run x (bluesky_spark_silver_gold) still in progress after 120 min")

    monkeypatch.setattr(spark_definitions, "wait_for_runs", timeout)
    with instance_for_test() as instance:
        result = spark_definitions.iceberg_hourly_compaction(build_asset_context(instance=instance))
    assert "still in progress" in result.metadata["skipped"]


def test_hourly_compaction_skipped_on_its_off_days(monkeypatch) -> None:
    """A Spark day listed in ICEBERG_HOURLY_COMPACTION_OFF_DAYS runs without it (D33)."""
    from datetime import date

    from src import config
    from src.alternation import calendar as cal
    from src.dagster.spark_definitions import iceberg_compaction_schedule

    row = cal.CalendarDay(date(2026, 10, 8), "spark", None, {0: 0}, None, "watermark", cal.OPEN)
    monkeypatch.setattr("src.alternation.monitor.recent_days", lambda: [row])
    today = datetime.now(ZoneInfo(config.DAGSTER_TIMEZONE)).date().isoformat()
    monkeypatch.setattr(config, "ICEBERG_HOURLY_COMPACTION_OFF_DAYS", (today,))
    with instance_for_test() as instance:
        result = iceberg_compaction_schedule(build_schedule_context(instance=instance))
    assert isinstance(result, SkipReason)
    assert "measured without it" in result.skip_message
