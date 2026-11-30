import ast
from pathlib import Path

import pytest
import yaml


def test_optional_bundle_is_manual_and_has_recoverable_dependencies():
    root = Path(__file__).resolve().parents[1]
    bundle = yaml.safe_load((root / "databricks.yml").read_text(encoding="utf-8"))
    resources = yaml.safe_load((root / "resources/arena.yml").read_text(encoding="utf-8"))["resources"]
    job = resources["jobs"]["arena_verified_refresh"]
    pipeline = resources["pipelines"]["arena_pipeline"]
    assert "schedule" not in job and "trigger" not in job
    assert job["max_concurrent_runs"] == 1
    assert [task["task_key"] for task in job["tasks"]] == ["update_layers", "verify_gold"]
    assert job["tasks"][1]["depends_on"] == [{"task_key": "update_layers"}]
    assert all(task["max_retries"] <= 2 for task in job["tasks"])
    assert pipeline["continuous"] is False
    assert pipeline["catalog"] == "${var.catalog}"
    assert "source_volume_path" in bundle["variables"]
    for file in ("databricks/pipeline.py", "databricks/verify_gold.py"):
        ast.parse((root / file).read_text(encoding="utf-8"))


@pytest.mark.parametrize("linked", [False, True])
def test_bundle_receipt_cannot_replace_the_schema(tmp_path, monkeypatch, capsys, linked):
    import runpy
    from os import link

    root = Path(__file__).resolve().parents[1]
    schema = tmp_path / "schema.json"
    original = b'{"type": "object"}\n'
    schema.write_bytes(original)
    report = tmp_path / "receipt.json" if linked else schema
    if linked:
        link(schema, report)
    script = root / "scripts/validate_bundle.py"
    monkeypatch.setattr("sys.argv", [str(script), "--schema", str(schema), "--report", str(report)])

    with pytest.raises(SystemExit) as failure:
        runpy.run_path(str(script), run_name="__main__")

    assert failure.value.code == 2
    assert "--report must not overwrite --schema" in capsys.readouterr().err
    assert schema.read_bytes() == report.read_bytes() == original
