import hashlib
import importlib.util
import json
from pathlib import Path

import pytest


@pytest.fixture
def bundle_check(tmp_path, monkeypatch):
    script = Path(__file__).resolve().parents[1] / "scripts/validate_bundle.py"
    spec = importlib.util.spec_from_file_location("validate_bundle", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "__file__", str(tmp_path / "scripts/validate_bundle.py"))
    (tmp_path / "databricks.yml").write_text('include: ["resources/base.yml", "resources/extra.yml"]\n',
                                           encoding="utf-8")
    resources = tmp_path / "resources"
    resources.mkdir()
    (resources / "base.yml").write_text("resources:\n  jobs:\n    example: {}\n", encoding="utf-8")
    (resources / "extra.yml").write_text("resources:\n  pipelines:\n    example: {}\n", encoding="utf-8")
    schema = tmp_path / "schema.json"
    # This exercises receipt generation with a synthetic schema, without managed validation.
    schema.write_bytes(b'\xef\xbb\xbf{"type":"object","required":["resources"]}')
    monkeypatch.setattr("sys.argv", ["validate_bundle.py", "--schema", str(schema), "--cli-version", "fixture"])
    return module, schema


def test_receipt_names_the_yaml_files_it_read(bundle_check, capsys):
    module, _ = bundle_check
    module.main()
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["yaml_files"] == ["databricks.yml", "resources/base.yml", "resources/extra.yml"]
    assert not receipt["authentication_attempted"] and not receipt["deployed"]


def test_receipt_hashes_the_same_schema_bytes_used_for_validation(bundle_check, capsys, monkeypatch):
    module, schema = bundle_check
    expected = hashlib.sha256(schema.read_bytes()).hexdigest()
    open_path = Path.open
    reads = []

    def tracked_open(path, *args, **kwargs):
        if path == schema:
            reads.append(path)
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", tracked_open)
    module.main()
    receipt = json.loads(capsys.readouterr().out)
    assert reads == [schema]
    assert receipt["schema_sha256"] == expected
