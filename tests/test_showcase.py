import json
from collections import Counter
from pathlib import Path

import pytest

from arena_lakehouse import cli
from arena_lakehouse.engine import Pipeline
from arena_lakehouse.prediction import train_and_predict
from arena_lakehouse.synthetic import SHOWCASE_COMPETITIONS, generate


def test_showcase_has_distinct_competition_windows_without_changing_results():
    original = generate(600, faults=False)
    showcase = generate(600, faults=False, showcase=True)
    by_id = {r["event_id"]: r for r in original}
    scheduled = [r for r in showcase if r["revision"] == 1]
    counts = Counter((r["sport"], r["competition"]) for r in scheduled)
    assert set(counts) == {(sport, name) for sport, names in SHOWCASE_COMPETITIONS.items() for name in names}
    assert set(counts.values()) == {100}
    windows = {}
    for row in showcase:
        assert {k: v for k, v in row.items() if k != "competition"} == {
            k: v for k, v in by_id[row["event_id"]].items() if k != "competition"}
    for row in scheduled:
        windows.setdefault(row["competition"], []).append(row["start_time"])
    for names in SHOWCASE_COMPETITIONS.values():
        assert all(max(windows[a]) < min(windows[b]) for a, b in zip(names, names[1:]))


def test_showcase_metadata_preserves_point_in_time_baseline_predictions():
    original, _ = train_and_predict(generate(160, faults=False))
    showcase, _ = train_and_predict(generate(160, faults=False, showcase=True))
    assert showcase == original and len(showcase) == 8


def test_demo_refuses_to_mix_showcase_and_legacy_workspaces(tmp_path, monkeypatch):
    workspace = tmp_path / "demo"
    pipeline = Pipeline(workspace)
    pipeline.ingest(generate(20))
    (workspace / "demo-config.json").write_text(json.dumps(dict(matches=20, seed=42)))
    before = pipeline.events()
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace),
                                    "demo", "--matches", "20", "--showcase"])
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2 and pipeline.events() == before


@pytest.mark.parametrize("matches", [19, 500001])
def test_invalid_demo_size_is_rejected_before_creating_workspace(tmp_path, monkeypatch, capsys, matches):
    workspace = tmp_path / "new-demo"
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace),
                                    "demo", "--matches", str(matches)])
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2
    assert "matches must be between 20 and 500000" in capsys.readouterr().err
    assert not workspace.exists()


@pytest.mark.parametrize(
    ("saved", "diagnostic"),
    [('{"matches":', "Cannot read demo-config.json"),
     (json.dumps({"matches": 20, "seed": 7}), "another seed/match configuration")],
)
def test_demo_checks_saved_configuration_before_opening_workspace(tmp_path, monkeypatch, capsys, saved, diagnostic):
    workspace = tmp_path / "demo"
    workspace.mkdir()
    config = workspace / "demo-config.json"
    config.write_text(saved, encoding="utf-8")

    def unexpected_pipeline(*args):
        pytest.fail("Invalid demo configuration opened the workspace")

    monkeypatch.setattr(cli, "Pipeline", unexpected_pipeline)
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace), "demo", "--matches", "20"])
    with pytest.raises(SystemExit) as error:
        cli.main()

    assert error.value.code == 2
    assert diagnostic in capsys.readouterr().err
    assert list(workspace.iterdir()) == [config]
    assert config.read_text(encoding="utf-8") == saved


def test_demo_reuses_matching_configuration(tmp_path, monkeypatch, capsys):
    workspace = tmp_path / "demo"
    args = ["arena-lakehouse", "--workspace", str(workspace), "demo", "--matches", "20"]
    monkeypatch.setattr("sys.argv", args)
    cli.main()
    first = json.loads(capsys.readouterr().out)
    assert first["accepted"] > 0
    assert (workspace / "demo-config.json").read_text(encoding="utf-8") == json.dumps(dict(matches=20, seed=42))
    cli.main()
    second = json.loads(capsys.readouterr().out)
    assert second["accepted"] == 0
    assert Path(second["snapshot_dir"]).is_dir()
