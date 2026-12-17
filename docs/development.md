# Development reference

The reference CLI runs on Python 3.11. Spark execution uses a Linux container
with Java 17, PySpark 4.1.3 and Delta Lake 4.4.0's Spark 4.1-specific artifact.
Run Spark and local model inference in separate stages on a 16 GB host.

## Reference environment

From the repository root on Windows:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\arena-lakehouse.exe --workspace data/showcase demo --matches 600 --seed 42 --showcase
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests scripts databricks
```

On Linux, use `python3.11`, `.venv/bin/python` and
`.venv/bin/arena-lakehouse`. Activate the environment before the commands below.

`demo --matches` accepts 20 through 500,000. The CLI rejects an out-of-range
count before initializing the workspace. Start with a small fixture for local checks.

`--showcase` assigns the original records to three chronological competitions
per sport. It changes competition metadata only. Without that flag, the original
single-competition fixtures are preserved. Use a fresh workspace when changing
the seed, size or showcase option; observations with the same identity must not
silently acquire different payloads. If the saved `demo-config.json` is
unreadable or invalid JSON, use a fresh workspace and keep the original for
inspection. An invalid saved configuration is rejected before the SQLite
workspace is opened.

## Check the synthetic producer in another Python environment

Choose an interpreter allowed by [`pyproject.toml`](../pyproject.toml) when creating
a separate environment. Install the project with the same development extra used
above. Activate that environment and run the following from the repository root.

```bash
(
  set -euo pipefail
  mkdir -p data
  workspace=$(mktemp -d data/export-smoke.XXXXXX)
  python -m arena_lakehouse.cli --workspace "$workspace" demo --matches 240 --seed 42 > "$workspace/demo.json"
  export_dir="$workspace/snapshots/$(cat "$workspace/snapshots/LATEST")"
  python - "$export_dir" "$workspace/demo.json" <<'PYTHON'
import hashlib
import json
import sys
from pathlib import Path

import pyarrow.parquet as parquet

package = Path(sys.argv[1])
receipt = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
assert (receipt["accepted"], receipt["duplicates"], receipt["quarantined"]) == (472, 2, 2)
manifest = json.loads((package / "manifest.json").read_text(encoding="utf-8"))
assert manifest["data_kind"] == "synthetic"
assert parquet.read_metadata(package / "gold/matches.parquet").num_rows == 240
assert parquet.read_metadata(package / "gold/match_history.parquet").num_rows == 472
for name, expected in manifest["files"].items():
    assert hashlib.sha256((package / name).read_bytes()).hexdigest() == expected, name
print(manifest["dataset_version"], "240 matches, 472 history rows, package checksums verified")
PYTHON
)
```

The demo uses fictional data and writes to an ignored workspace. This checks
the ingest receipt, selected package, two row counts and the inventory checksums. Independent
demo runs get separate ingestion IDs and publication times. Compare decoded
content and dataset IDs across environments. For a strict comparison, export
copies of one idle synthetic workspace with the same generation time and
dependency versions. Use the consumer's validator for a full contract check.

## Replay and export

Use a local JSON Lines file with one match observation per nonempty line. Replay
the whole file into one workspace, or use backfill in a separate workspace to
inspect a slice without first ingesting observations outside the window.

Export uses an existing reference workspace with a successful ingest and at
least one accepted observation. A missing workspace is rejected without
creating it.

```bash
arena-lakehouse --workspace data/replay replay data/input/observations.jsonl
arena-lakehouse --workspace data/replay export
```

Both commands read UTF-8 JSONL before opening the workspace. Errors identify the line.
Replay quarantines rejected observations during ingestion. Backfill validates the schema
and selects by observation time in the half-open interval from the start to the end.
Use timezone-aware bounds up to 31 days apart. The budget defaults to 100,000 selected
events and accepts 1 to 100,000. Backfill stops at the first event over budget.

```bash
arena-lakehouse --workspace data/backfill backfill data/input/observations.jsonl \
  --from 2025-01-01T00:00:00Z --to 2025-02-01T00:00:00Z --max-events 10000
arena-lakehouse --workspace data/backfill export
```

Export requires accepted observations, a successful latest ingest and a generation time
at or after the latest observation. The `snapshots/LATEST` pointer selects the immutable
[snapshot](../CONTRACT.md).

If writing the payload fails, the exporter removes the
staging directory and preserves the previous selection. Each export writes its
own selector file before replacing `LATEST`. If the replacement fails, the
exporter removes its selector file. The old selection and the new, complete but
unselected snapshot remain. See [CONTRACT.md](../CONTRACT.md) for the interface.

The reference exporter reads quality metadata and accepted observations in one
SQLite read transaction. An ingest committed after the first read belongs to
the next export. It cannot add rows to a package with an earlier quality report.
The transaction ends after the inputs have been materialized, before model
training or file serialization. This consistency check does not run Spark.

The reference ingest retains conflicting versions in quarantine. If a blocked
event ID later identifies another match, all affected matches remain blocked
after restart. IDs retired by a match-identity conflict stay reserved, including
when a third match reuses the ID. Opening an older workspace restores these
reservations from canonical quarantine records and removes active reuse of a
retired ID. Previously exported immutable packages are not rewritten. Active
event IDs are checked before blocked match/version guards,
so an ignored attempt cannot hide a collision with another active match.
A distinct later revision of the same match retains the existing
version-conflict behavior. Reproduce the overlapping-ID and valid-revision
controls without Spark:

```bash
python -m pytest -q tests/test_operations.py -k 'overlapping_event_id or same_match_version_conflict'
```

The combined regression commits an identity-triggered deletion during a WAL
export. The first package retains its previous quality report and observations.
The next contains only the unaffected match and the new run ID. Bronze and Gold
identities, event counts, selector and restart behavior are checked together:

```bash
python -m pytest -q tests/test_export_composition.py
```

### Reopening a reference workspace

The reference CLI opens `control.db` when running `export`, `replay` or
`backfill`. With the retired-ID reconciliation change, that open can update
reservations and move accepted observations into quarantine. To inspect an
older workspace with this version, stop its writers and use a private copy
made while the workspace is idle. Keep the original workspace available for
comparison.

If the export from the copy succeeds, inspect the manifest and `quality.json`
in the package named by `LATEST`. Check warning counts and the current match
set. The quality `run_id` comes from the most recent ingest record, because
opening the workspace does not record a separate ingest run. An export requires
remaining accepted observations and a successful last ingest. If no accepted
observations remain, export stops before changing `LATEST`. Review the selected
package before pointing a consumer at it, since an earlier selection may
predate the reconciliation.

The [reference regression](../tests/test_export_composition.py) opens
synthetic workspaces where a retired ID is already reserved, unreserved, or
reused by a third match. It checks the resulting accepted events and exported
Bronze and Gold identities. The assertions cover the SQLite reference path
and its Parquet export.

## Spark container

Docker Desktop must use Linux containers. From PowerShell:

```powershell
docker build -t arena-lakehouse:0.3.0 .
$arenaSnapshot = Get-Content .\data\showcase\snapshots\LATEST
$arenaData = (Resolve-Path .\data).Path
docker run --rm --memory 6g --cpus 2 --mount "type=bind,source=$arenaData,target=/data" arena-lakehouse:0.3.0 --snapshot "/data/showcase/snapshots/$arenaSnapshot" --output /data/spark-smoke-v0.3
```

Use a fresh output directory to retain previous reports. Checkpoint restart is
part of the smoke. Persistent incremental commands, failure injection and layout
measurements are documented in [incremental operations](incremental-operations.md).
The `arena-spark` entry point provides `scenario`, `replay`, `backfill`, `resume`,
`export` and `benchmark` in the same container.

Local Spark defaults remain two execution threads and a 2048 MB driver heap.
For a constrained review, pass only `-e ARENA_SPARK_THREADS=1` and
`-e ARENA_SPARK_DRIVER_MEMORY_MB=512` to the container. Supported budgets are
1–2 threads and 512–2048 MB; invalid budgets fail before Spark starts. Container
limits such as `--cpus 1 --memory 1536m --memory-swap 1536m` also bound overhead;
the Java heap setting alone does not cap the whole container. These settings do
not alter Docker/WSL allocation or install an inference model.

The image separates dependency installation and the Java smoke into separate
layers, so a delayed Maven preparation does not invalidate completed Python
dependency installation. The build smoke uses one thread and a 512 MB heap;
runtime acceptance must still be measured with the actual workload.

## Optional providers

Source checks can be reviewed without starting a collector:

```powershell
python -m arena_lakehouse.source_health --workspace data/live --provider football-data --window-seconds 86400 --max-age-seconds 7200 --success-target 0.99
```

`arena-health` provides the same command after reinstalling the editable project.
Exit code zero means the observed local checks meet the configured policy; other
states return one. Failed, quota-limited, interrupted and missing-credential checks
count as failures. The window includes checks by completion time, with older
successful checks retained only for age calculation. No completed checks means
no observed success ratio. The report includes the observed history length;
a small sample does not prove a service SLA, complete match coverage or score
latency. Publication presence does not replace checksum validation by consumers.

On this Windows host, `scripts/repair-local-docker.ps1` performs read-only
diagnostics by default. Its explicit `-InstallKernel` option requires an
Administrator console and the prepared, signature/hash-checked Microsoft MSI.
It installs the missing WSL kernel without an automatic restart or memory
changes. Follow [Microsoft's kernel procedure](https://learn.microsoft.com/en-us/windows/wsl/install-manual)
and [Docker's WSL2 backend instructions](https://docs.docker.com/desktop/features/wsl/)
before claiming repaired Docker or native Spark acceptance. The existing
Hyper-V image/volume data is not reset or removed.

Copy `.env.example` to an ignored `.env` and supply personal provider tokens.
Keep API workspaces separate from synthetic data.

```bash
arena-lakehouse --workspace data/real collect --provider football-data --competition PL
arena-lakehouse --workspace data/real collect --provider pandascore --pages 1
arena-lakehouse --workspace data/real poll --provider football-data --cycles 3 --interval 300
```

The reference CLI accepts 1–10 pages. Polling also requires 1–100 cycles and
an interval of at least 30 seconds. Invalid budgets are rejected before opening
the workspace.

The collector preserves raw bodies privately, validates normalized observations
and advances its cursor after the canonical transaction and any required
snapshot export succeed. An export failure leaves the cursor available for
the next collection attempt. Historical
downloads become available at collection time. [Provider notes](providers.md)
describe rate limits and account-dependent coverage; no live account is verified
by the offline tests.

## Managed target

[The Databricks profile](databricks-profile.md) describes the configurable
Auto Loader/SDP/AUTO CDC graph, manual Lakeflow Job and bundle. Offline schema
validation and local Spark evidence are separate from workspace acceptance.
There is no enabled schedule by default.

## Private match details from free captures

Each successful provider worker poll optionally writes a curated match-insight
package without more API calls. Football lists request the documented unfolding
headers; account coverage still determines whether lineups and statistical
counters are present. Rebuild an optional package from the selected completed
poll's exact private archives:

```powershell
python -m arena_lakehouse.match_insights --workspace data/live --provider football-data
python -m arena_lakehouse.match_insights --workspace data/live --provider pandascore
```

The command verifies the completed intent and archive checksums, never discovers
arbitrary old archives, and makes zero provider requests. Immutable files live
under `data/live/<provider>/match-insights`; the optional selector lives under
`snapshots/CURRENT_MATCH_INSIGHTS.json`. The consumer must match its exact
publication fingerprint. The worker reuses its already-verified intent so this
optional step does not repeat expensive canonical validation. Failed details
cannot replace canonical scores. Only free sources are authorized; individual
VALORANT kills/KDA and currently omitted football lineups remain acquisition
gates. Current squads cannot establish historical match participants.
