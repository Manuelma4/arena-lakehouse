"""Verification and publication bookkeeping work without starting Spark."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import sys

import sys
from types import SimpleNamespace

import json
import sys
from datetime import datetime, timedelta
from unittest.mock import Mock

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from arena_lakehouse import incremental
from arena_lakehouse.incremental import IncrementalPipeline, benchmark
from arena_lakehouse.operations import STAGES
from arena_lakehouse.synthetic import generate


def test_independent_verification_receives_actual_paths_and_propagates_failure(tmp_path):
    calls = []
    spark = object()

    def reject(actual_spark, paths):
        calls.append((actual_spark, paths))
        raise AssertionError("Independent current-state mismatch")

    pipeline = IncrementalPipeline(spark, tmp_path, verification=reject, bronze_timeout_seconds=900)
    with pytest.raises(AssertionError, match="current-state mismatch"):
        pipeline._verify({})
    assert calls == [(spark, pipeline.paths)]
    assert pipeline.bronze_timeout_seconds == 900
    assert all(str(tmp_path) in path for path in pipeline.paths.values())


@pytest.mark.parametrize("timeout", [0, 3601, True, 1.5, "180"])
def test_invalid_deadline_is_rejected_before_creating_workspace(tmp_path, timeout):
    root = tmp_path / "unused"
    with pytest.raises(ValueError, match="bronze_timeout_seconds"):
        IncrementalPipeline(None, root, bronze_timeout_seconds=timeout)
    assert not root.exists()


def test_default_demo_verification_and_deadline_are_retained(tmp_path):
    pipeline = IncrementalPipeline(None, tmp_path)
    assert pipeline.verification is None
    assert pipeline.bronze_timeout_seconds == 180


@pytest.mark.parametrize("previous_marker", [None, "{", '{"run_id": "older-run"}'])
def test_resume_recovers_publication_marker_after_verified_run(tmp_path, monkeypatch, previous_marker):
    pipeline = IncrementalPipeline(None, tmp_path)
    calls = []
    for stage in STAGES:
        monkeypatch.setattr(pipeline, f"_{stage}", lambda _, stage=stage: calls.append(stage))
    run = pipeline.ledger.create({"accepted": 2, "matches": ["example"], "teams": [["football", "team"]]})
    pipeline.ledger.execute(run, {stage: getattr(pipeline, f"_{stage}") for stage in STAGES})
    marker = tmp_path / "last-success.json"
    if previous_marker is not None:
        marker.write_text(previous_marker, encoding="utf-8")

    restored = IncrementalPipeline(None, tmp_path)
    for stage in STAGES:
        monkeypatch.setattr(restored, f"_{stage}", lambda _: pytest.fail("A verified stage was rerun"))
    result = restored.resume(run)

    assert result["status"] == "succeeded"
    assert calls == list(STAGES)
    saved = json.loads(marker.read_text(encoding="utf-8"))
    assert saved["run_id"] == run
    assert (saved["accepted"], saved["changed_matches"], saved["affected_teams"]) == (2, 1, 1)
    assert saved["succeeded_at"] == restored.ledger.attempts(run)[-1]["finished_at"]
    before = marker.read_bytes()
    restored.resume(run)
    assert marker.read_bytes() == before


@pytest.mark.parametrize("remove_marker", [False, True])
def test_resuming_older_success_preserves_latest_publication_marker(tmp_path, monkeypatch, remove_marker):
    pipeline = IncrementalPipeline(None, tmp_path)
    for stage in STAGES:
        monkeypatch.setattr(pipeline, f"_{stage}", lambda _: None)
    runs = []
    for accepted in (1, 2):
        run = pipeline.ledger.create({"accepted": accepted, "matches": [], "teams": []})
        pipeline.resume(run)
        runs.append(run)
    marker = tmp_path / "last-success.json"
    before = marker.read_bytes()
    assert json.loads(before)["run_id"] == runs[-1]
    if remove_marker:
        marker.unlink()
    pipeline.resume(runs[0])
    assert marker.read_bytes() == before


def test_failed_marker_replacement_preserves_previous_success_and_can_resume(tmp_path, monkeypatch):
    pipeline = IncrementalPipeline(None, tmp_path)
    for stage in STAGES:
        monkeypatch.setattr(pipeline, f"_{stage}", lambda _: None)
    first = pipeline.ledger.create({"accepted": 1, "matches": [], "teams": []})
    pipeline.resume(first)
    marker = tmp_path / "last-success.json"
    before = marker.read_bytes()
    second = pipeline.ledger.create({"accepted": 2, "matches": [], "teams": []})
    replace = Path.replace

    def fail_marker(source, destination):
        if destination == marker:
            raise OSError("Synthetic marker replacement failure")
        return replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_marker)
        with pytest.raises(OSError, match="marker replacement"):
            pipeline.resume(second)
    assert pipeline.ledger.job(second)["status"] == "succeeded"
    assert marker.read_bytes() == before
    pipeline.resume(second)
    assert json.loads(marker.read_text(encoding="utf-8"))["run_id"] == second
    assert not marker.with_suffix(".tmp").exists()


def test_export_requires_publication_marker_for_latest_verified_run(tmp_path, monkeypatch):
    # The table and Spark verification are stubs. The ledger, recovery and
    # snapshot serializer run normally against synthetic observations.
    pipeline = IncrementalPipeline(None, tmp_path / "workspace", verification=lambda *_: None)
    for stage in STAGES:
        monkeypatch.setattr(pipeline, f"_{stage}", lambda _: None)
    payload = {"accepted": 20, "matches": [], "teams": []}
    old_run = pipeline.ledger.create(payload)
    pipeline.resume(old_run)
    verified = pipeline.ledger.create(payload)
    pipeline.ledger.execute(verified, {stage: getattr(pipeline, f"_{stage}") for stage in STAGES})

    events = sorted(generate(20, faults=False), key=lambda row: (row["match_id"], row["revision"]))
    table = Mock()
    table.select.return_value.orderBy.return_value.collect.return_value = [
        SimpleNamespace(asDict=lambda row=row: row) for row in events
    ]
    table.count.return_value = len(events)
    monkeypatch.setattr(pipeline, "_read", lambda _: table)

    output = tmp_path / "published"
    with pytest.raises(ValueError, match=f"resume --run-id {verified}"):
        pipeline.export(output)
    assert not output.exists()

    pipeline.resume(verified)
    package = pipeline.export(output)
    quality = json.loads((package / "quality.json").read_text(encoding="utf-8"))
    assert quality["run_id"] == verified
    assert quality["summary"]["valid_events"] == len(events)
    assert (output / "LATEST").read_text(encoding="utf-8").strip() == package.name


@pytest.mark.parametrize("contents", [(), ("gold/matches.parquet",), ("manifest.json",),
                                      ("gold/matches.parquet", "manifest.json")])
def test_benchmark_checks_snapshot_inputs_before_opening_spark(tmp_path, monkeypatch, contents):
    snapshot = tmp_path / "snapshot"
    for name in contents:
        file = snapshot / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("{}", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "pyspark", None)
    root = tmp_path / "output"
    with pytest.raises(ValueError, match="benchmark snapshot requires"):
        benchmark(snapshot, root)
    assert not root.exists()


@pytest.mark.parametrize("failure_point", ["log level", "workspace"])
def test_spark_is_stopped_when_cli_setup_fails(tmp_path, monkeypatch, failure_point):
    stopped = []

    def fail():
        raise OSError("setup failed")

    def set_log_level(_level):
        if failure_point == "log level":
            fail()

    def open_workspace(_spark, _workspace):
        assert failure_point == "workspace"
        fail()

    spark = SimpleNamespace(
        sparkContext=SimpleNamespace(setLogLevel=set_log_level),
        stop=lambda: stopped.append(True),
    )
    monkeypatch.setattr(sys, "argv", ["arena-spark", "--workspace", str(tmp_path), "resume"])
    monkeypatch.setattr(incremental, "session", lambda: spark)
    monkeypatch.setattr(incremental, "IncrementalPipeline", open_workspace)
    with pytest.raises(OSError, match="setup failed"):
        incremental.main()
    assert stopped == [True]


@pytest.mark.parametrize("command", ["replay", "backfill"])
@pytest.mark.parametrize("bad_input", ["json", "encoding", "missing"])
def test_invalid_observation_input_is_rejected_before_starting_spark(
    tmp_path, monkeypatch, capsys, command, bad_input,
):
    path = tmp_path / "observations.jsonl"
    if bad_input == "json":
        path.write_text("{}\n\n{bad JSON}\n", encoding="utf-8")
    elif bad_input == "encoding":
        path.write_bytes(b"\xff")
    workspace = tmp_path / "workspace"
    argv = ["arena-spark", "--workspace", str(workspace), command, str(path)]
    if command == "backfill":
        argv += ["--from", "2026-11-25T00:00:00Z", "--to", "2026-11-26T00:00:00Z"]
    monkeypatch.setattr(sys, "argv", argv)

    def unexpected_session():
        pytest.fail("The CLI started Spark before reading its observation file")

    monkeypatch.setattr(incremental, "session", unexpected_session)
    with pytest.raises(SystemExit) as exc:
        incremental.main()
    assert exc.value.code == 2
    diagnostic = capsys.readouterr().err
    assert ("Invalid JSON on line 3" if bad_input == "json" else "Cannot read the observations file") in diagnostic
    assert not workspace.exists()


@pytest.mark.parametrize("command", ["replay", "backfill"])
def test_preflight_passes_valid_observations_to_the_stage_runner(tmp_path, monkeypatch, command):
    row = generate(20, faults=False)[0]
    start = datetime.fromisoformat(row["observed_at"])
    path = tmp_path / "observations.jsonl"
    path.write_text("\n" + json.dumps(row) + "\n", encoding="utf-8")
    workspace = tmp_path / "workspace"
    argv = ["arena-spark", "--workspace", str(workspace), command, str(path)]
    if command == "backfill":
        argv += ["--from", start.isoformat(), "--to", (start + timedelta(days=1)).isoformat()]

    spark = Mock()
    runner = Mock()
    runner.replay.return_value = {
        "run_id": "synthetic", "status": "succeeded", "payload": {"accepted": 1}, "attempts": [],
    }
    open_workspace = Mock(return_value=runner)
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(incremental, "session", lambda: spark)
    monkeypatch.setattr(incremental, "IncrementalPipeline", open_workspace)
    incremental.main()

    open_workspace.assert_called_once_with(spark, workspace)
    runner.replay.assert_called_once_with([row], fail_after=None, reason=command)
    spark.stop.assert_called_once_with()


@pytest.mark.parametrize("experiment", ["scenario", "benchmark"])
def test_failed_experiment_setup_stops_spark(tmp_path, monkeypatch, experiment):
    # The benchmark imports its SQL helpers before creating a session.
    pyspark = ModuleType("pyspark")
    pyspark.__path__ = []
    sql = ModuleType("pyspark.sql")
    sql.functions = object()
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)

    snapshot = tmp_path / "synthetic"
    (snapshot / "bronze").mkdir(parents=True)
    (snapshot / "bronze/events.jsonl").write_text("", encoding="utf-8")
    spark = Mock(sparkContext=SimpleNamespace(setLogLevel=Mock(side_effect=RuntimeError("log setup failed"))))
    monkeypatch.setattr(incremental, "session", lambda: spark)
    with pytest.raises(RuntimeError, match="log setup failed"):
        getattr(incremental, experiment)(snapshot, tmp_path / "workspace")
    spark.stop.assert_called_once_with()
