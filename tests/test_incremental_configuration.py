"""A scale verifier must still gate publication and surface failures."""

import sys
from types import SimpleNamespace

import pytest

from arena_lakehouse import incremental
from arena_lakehouse.incremental import IncrementalPipeline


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
