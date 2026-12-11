# Replay a synthetic OpenFootball export in Arena Copilot

This offline example checks that Arena Lakehouse and Arena Copilot agree on
the same research package. It builds two fictional fixtures and one revision
with the documented Colombian catalogue entry. It makes no provider requests
and leaves both repository checkouts intact.

The tested sources are the Arena Lakehouse
[staging byte-budget revision](https://github.com/Manuelma4/arena-lakehouse/commit/c666a7859dda421461efee00da47fc66b77072f0)
and the Arena Copilot
[main revision](https://github.com/Manuelma4/lakehouse-copilot/commit/a6cc6d58df2e4999f907c22b3f10d60c969ff698).
Run the example with Python 3.11 in an environment that already has the
projects' offline dependencies. Point the two paths at those source
checkouts. The temporary directory is the only destination.

```bash
export ARENA_PRODUCER=/path/to/arena-lakehouse
export ARENA_CONSUMER=/path/to/lakehouse-copilot
PYTHONPATH="$ARENA_PRODUCER/src:$ARENA_CONSUMER/src" python -B - <<'PY'
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from arena_lakehouse.openfootball import OpenFootballCollector, load_sources
from arena_lakehouse.openfootball_research import publish_research
from arena_copilot.openfootball import OpenFootballResearch, write_public_research


def inventory(folder):
    return {path.relative_to(folder).as_posix(): sha256(path.read_bytes()).hexdigest()
            for path in folder.rglob("*") if path.is_file()}


with TemporaryDirectory() as temporary:
    root = Path(temporary)
    catalogue = Path(os.environ["ARENA_PRODUCER"]) / "config/openfootball_sources.json"
    source = load_sources(catalogue)["colombia-primera-a-2025"]
    clock = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
    first = {"round": "Apertura, Matchday 1", "date": "2025-01-24",
             "team1": "Research Club One", "team2": "Research Club Two"}
    second = first | {"round": "Apertura, Matchday 2", "time": "18:00",
                      "score": {"ft": [1, 1], "et": [2, 2], "p": [4, 5]}}
    collector = OpenFootballCollector(root / "collector")
    original = json.dumps({"name": source.name, "matches": [first, second]}).encode()
    corrected = json.dumps(
        {"name": source.name, "matches": [first | {"date": "2025-01-25"}, second]}
    ).encode()
    collector.ingest_bytes(source, original, observed_at=clock)
    collector.ingest_bytes(source, corrected, observed_at=clock + timedelta(minutes=2))

    staging, package = root / "staging", root / "research"
    collector.export(staging)
    staging_before = inventory(staging)
    manifest = publish_research(staging, package, generated_at=clock + timedelta(hours=1))
    package_before = inventory(package)
    research = OpenFootballResearch(package)
    assert research.snapshot()["manifest"] == manifest
    output = root / "site" / "open-football.json"
    payload = write_public_research(package, output)
    assert payload == json.loads(output.read_bytes())
    assert payload["manifest"] == manifest
    assert (manifest["matches"], manifest["revisions"]) == (2, 3)
    assert {row["prediction_eligible"] for row in payload["matches"]} == {False}
    assert inventory(staging) == staging_before
    assert inventory(package) == package_before
    print("2 current matches, 3 revisions, staging and research bytes unchanged")
PY
```

The example verifies publication, consumption, public asset export and input
preservation for this fixture. It does not exercise Spark, Delta, live
provider collection or forecasting.
