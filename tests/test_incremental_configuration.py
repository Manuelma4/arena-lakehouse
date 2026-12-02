"""A scale verifier must still gate publication and surface failures."""

import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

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
