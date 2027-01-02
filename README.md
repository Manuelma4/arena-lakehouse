# Arena Lakehouse

A data platform for football and competitive VALORANT research.

[Companion application](https://github.com/Manuelma4/lakehouse-copilot) ·
[Architecture](ARCHITECTURE.md) · [Measured evidence](docs/evidence/README.md) · [Engineering roadmap](ROADMAP.md)

Fixtures move, scores are corrected and the same match can arrive through several
source responses. Arena Lakehouse preserves those observations, reconstructs
match history and publishes consistent datasets for Arena Copilot. A correction
can be traced from its original response to the result and team statistics shown
in the application.

The project connects a Spark/Delta pipeline for incremental data engineering
with a SQLite/Arrow reference for acquisition, independent correctness checks
and publication. Their measurements are reported separately.

The public interface between the two repositories is the
[version 2.0 snapshot contract](https://github.com/Manuelma4/lakehouse-copilot/blob/main/CONTRACT.md).
The [October architecture notes](ARCHITECTURE.md) describe an earlier local
service demonstration, including SOAP/WSDL and API replicas. The walkthrough
below uses files and runs without those services.

## Run the synthetic showcase locally

On macOS or Linux, run these commands from the repository root with Python 3.11.
The demo and tests use local fixtures and need no provider credentials.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
arena-lakehouse --workspace data/showcase demo --matches 600 --seed 42 --showcase
python -m ruff check src tests scripts databricks
python -m pytest -q
```

The command prints the immutable snapshot directory. `data/showcase/snapshots/LATEST`
selects the completed export, which includes the manifest, match and team tables,
quality metrics and model evidence. Rerunning the same command exercises replay
without creating duplicate revisions. See the [development guide](docs/development.md)
for the Windows setup and the separate Linux Spark/Delta checks.

## Data and coverage

| Collection | Purpose | Boundary |
| --- | --- | --- |
| Original synthetic fixtures | Replay, corrections, recovery and baseline experiments | Fictional teams and results, preserved independently of real sources |
| OpenFootball research | Club competitions in Europe and Latin America, plus selected international editions | Community observations with explicit missing results and source-date precision |
| Historical Archive | Selected club and national-team editions with reviewed identities | Retrospective research; acquisition does not establish pre-match availability |
| Current provider captures | football-data.org fixtures/results and PandaScore VALORANT series/calendars | Documented free-account scopes, delayed or incomplete information, no in-game round feed |

Each publication records its sources, observation cutoff and checksums. Coverage
changes between captures; the [evidence index](docs/evidence/README.md) retains
the counts and conditions for each measured import. These collections do not
constitute a complete live calendar or official standings.

### Check a snapshot with Arena Copilot

After running the showcase, stay in the Lakehouse root with its environment
active. Set `COPILOT` to a separate [Arena Copilot checkout](https://github.com/Manuelma4/lakehouse-copilot)
with its own virtual environment installed in `.venv`.

```bash
snapshots="$PWD/data/showcase/snapshots"
snapshot="$snapshots/$(cat "$snapshots/LATEST")"
"$COPILOT/.venv/bin/arena-copilot" --snapshot "$snapshot" validate
```

The command prints the validated manifest. Check that `schema_version` is
`2.0`, `data_kind` is `synthetic` and `dataset_version` matches the selected
snapshot's `manifest.json`. Resolving `LATEST` once keeps both commands on the
same export even if a later run advances the pointer.

To inspect the catalogue, metrics, lineage, quality and incidents separately,
export a metadata companion to a fresh directory outside the snapshot.

```bash
python -m arena_lakehouse.source_evidence --snapshot "$snapshot" --output data/showcase/companion
```

The companion contains those five JSON files, the original source manifest
and its own manifest. Copilot validation requires the full snapshot, including
the Gold tables. The companion omits match rows.

## Processing and publication

**Bronze** retains observations. **Silver** maintains current matches and revision
history. **Gold** exposes results and team aggregates through a
[versioned snapshot contract](CONTRACT.md).

The Spark path uses Python, Spark 4.1.3 and Delta Lake 4.4.0, with AvailableNow file
streaming, persistent checkpoints, MERGE and Change Data Feed. Late observations
update affected matches and aggregates. A stage ledger records attempts and
recovery; incomplete runs cannot publish snapshots. An independent reconstruction
checks state, history intervals and Gold results.

Source collection uses bounded requests, quota accounting, checksum-addressed
archives and sanitized failures. Failed checks preserve the last verified
publication. A successful provider check, a source observation and a publication
change have separate clocks. API polling and downstream Delta CDF are distinct
from transaction-log CDC.

A request reservation counts against quota even if the worker stops before
it records a response. Only an active poll can record the first outcome for
that reservation. A duplicate response cannot overwrite a timeout, and a
late response cannot complete a request from an interrupted poll.

Lowering the request limit on restart keeps prior attempts in the rolling
window. For example, after two football-data requests, switching to one per
minute can produce `used=2`, `limit=1` and `remaining=0` in `LIVE_STATUS.json`.
Polling can send another request once usage falls below the new limit.
Each attempt expires separately. With attempts at seconds 0 and 10 and a
new limit of one, the next request can go out at second 70 for football-data
or second 3610 for PandaScore. Run both examples offline with
`python -m pytest -q tests/test_live.py -k "lower_limit_on_restart or staggered_requests"`.

The [paired publication contract](docs/provider-publication.md) binds canonical
matches and their nullable source calendar in one recoverable capture. Unknown
opponents or unconfirmed kickoff times remain calendar evidence. Conflicting
announcements cannot silently become confirmed scores.

## Engineering decisions

- Provider-scoped identities keep clubs, national teams and unrelated same-name
  events separate. Source corrections retain their original evidence.
- Dates and local clocks stay at their supplied precision. UTC kickoff is derived
  only from a supported explicit offset; completion times are not invented.
- Football goals, extra time and shootout kicks remain distinct. VALORANT series
  scores represent maps won, rather than rounds or individual performance.
- Exports bind schema versions, JSON/Parquet contents and checksums. Pinned-source
  validation rejects altered facts even when modified package hashes agree.
- Replay preserves accepted state. Quarantine, cancellation, backfill and recovery
  are checked against the independent reference, with original fixtures retained.

### Which revision was available at noon?

The reference pipeline includes an observation at `12:00:00Z` in a noon replay.
An observation at `12:00:00.000001Z` belongs to a later replay. An input at
`13:00:00.000000001+01:00` falls between the two instants. Truncating it would
move it into the noon result, so the reference ingest quarantines it.

The cutoff `13:00:00+01:00` also denotes noon UTC. The parser rejects
`13:00:00+00:60` even though Python normalizes the offset to one hour.
Offset minutes and seconds must each be below 60.

Run the [replay checks](tests/test_pipeline.py) in the development environment.

```bash
python -m pytest -q tests/test_pipeline.py -k 'between_microseconds or compares_cutoff_instants or offset_components'
```

The synthetic cases cover both decimal separators, equivalent UTC offsets and
out-of-order revisions. They exercise the local Python path without Spark.

## Measured verification

The [native Spark report](docs/evidence/spark-native-local-2026-10-07.json) records
a synthetic 10,000-observation correctness run under one CPU and a 1.5 GiB
container limit, including replay and reference comparisons. It establishes that
specific configuration; million-observation Spark execution remains pending.

The [incremental scenario](docs/evidence/incremental-report.json) covers late
corrections, cancellation, backfill and failure recovery. The
[layout experiment](docs/evidence/layout-benchmark-report.json) records plans,
file counts and query times while checking identical results.

Separate reports cover [actual provider access](docs/evidence/authenticated-provider-verification-v0.6.json),
[open-data replay](docs/evidence/openfootball-acquisition-v0.5.json) and
[publication recovery](docs/evidence/paired-publication-v0.7.json). Offline
fixtures, intercepted responses and authenticated measurements are identified
within those reports.

## Checking forecast inputs before export

A team with eight previous matches has two different history windows in
[the baseline model](src/arena_lakehouse/prediction.py). Recent form averages
the last five results. A value of 0.125 would fit one win and seven losses
over eight matches, but cannot come from the last five in either sport.
Elo starts at 1500 and moves by at most 24 points per result. All eight
matches count, so a rating above 1692 would also be impossible.

The [source evidence exporter](src/arena_lakehouse/source_evidence.py) checks
these bounds for `scaled_logistic_v1` before publishing a metadata packet.
Passing the checks does not establish which results the model used or how
accurate the predictions are. Run the synthetic export tests from the
repository root in the development environment.

```bash
python -m pytest -q tests/test_source_evidence.py -k scaled_forecast
```

## Development status

The [roadmap](ROADMAP.md) maps the implementation to ingestion,
streaming, workflows, optimization, privacy and deployment learning objectives.

The optional [Databricks profile](docs/databricks-profile.md) supplies Auto Loader,
Spark Declarative Pipelines, AUTO CDC and Lakeflow Job configuration. It has
offline configuration evidence; managed workspace execution is still unverified.
Further gates include million-observation Spark execution, sustained operational
measurements, roster history and fuller retention/access-policy evidence.

The companion application's calibration studies use separately reviewed sources
through the [forecast boundary](docs/historical-forecast-source-boundary-2026-10-13.md).
Retrospective experiments cannot rewrite recorded Current forecasts.

## Project documentation

[World Cup source and v2 contract](docs/worldcup-research.md) |
[OpenFootball v1 research contract](docs/openfootball-research.md) |
[Canonical snapshot interface](CONTRACT.md) |
[Development guide](docs/development.md) |
[Engineering roadmap](ROADMAP.md)

## Credentials and data reuse

Original code and fictional data use the MIT license. OpenFootball records retain
[CC0-1.0](https://github.com/openfootball/worldcup.json/blob/516d3825c3bd23fdc298c4014e84bde78f2d4965/LICENSE.md)
with source revisions recorded in the [research documentation](docs/worldcup-research.md).
Football-data.org and PandaScore each govern reuse of their own data. Treat their
raw responses, normalized extracts, logs and generated snapshots as private
runtime artifacts. Keep them under the ignored `data/` directory or outside the
checkout. Review files staged for Git and release attachments before publishing.

For optional authenticated polling, supply `FOOTBALL_DATA_TOKEN` and
`PANDASCORE_TOKEN` through the process environment or an ignored local `.env`
copied from [`.env.example`](.env.example). The [worker guide](docs/live-data.md)
documents bounded polling and the [provider notes](docs/providers.md) describe
coverage and redistribution boundaries.
