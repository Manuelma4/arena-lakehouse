"""A scale verifier must still gate publication and surface failures."""

import json
import sys
from datetime import datetime, timedelta
from unittest.mock import Mock

import pytest

from arena_lakehouse import incremental
from arena_lakehouse.incremental import IncrementalPipeline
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
