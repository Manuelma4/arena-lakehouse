# OpenFootball alias migration preflight

Use this review before changing the team-alias lookup for a retained
OpenFootball workspace. Literal keys and keys trimmed and normalized to
Unicode NFC can produce different team IDs from the same archived body.
Keep the existing workspace available for read-only inspection. For new
collection under a different policy, use a separate workspace.

## Inspect the retained workspace

1. Record the collector revision, staging schema, source ID, catalogue
   fingerprint and stored alias lookup for each source. Inspect a retained
   staging export or a consistent offline SQLite copy from a quiesced
   workspace. If SQLite has a WAL, a copy of the database file alone does
   not establish a consistent snapshot.
2. Check the archived body digest against its recorded references. Keep the
   original source URL, poll observation, catalogue and history alongside
   the digest. A digest checks byte identity. Publisher identity requires
   separate evidence.
3. Compare the literal and normalized lookups against the same archived
   observations. Cover both current rows and history. Flag alias keys
   that collide after normalization and matches whose opponents would
   resolve to the same team. For every changed match, record its source,
   competition, season, match number if supplied, previous revision, body
   digest and the old and candidate match and team IDs.

## Copy the staging database before the identity review

Set workspace to the retained workspace path. Pause the collector and create
a private review directory. Copy through SQLite so committed rows in a
write-ahead log are included with the main database pages.

~~~bash
review=$(mktemp -d)
python3 - "$workspace/staging.sqlite" "$review" <<'PYTHON'
from contextlib import closing
from pathlib import Path
import sqlite3
import sys

source = Path(sys.argv[1]).resolve(strict=True)
destination = Path(sys.argv[2]) / "staging.sqlite"
with destination.open("xb"):
    pass
with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as retained:
    with closing(sqlite3.connect(destination)) as copied:
        retained.backup(copied)
        if copied.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise SystemExit("Copied staging database failed SQLite quick_check")
        for table in ("sources", "current", "history", "polls"):
            rows = copied.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            print(f"{table}: {rows}")
print(destination)
PYTHON
~~~

Compare the archived body digests separately from the copy. Keep the staging
database and reviewed archive files private, and open the copy read-only
for the remaining inspection. Use a fresh review directory when repeating
the copy.

## Compare lookups on one retained archive

Run this from a checkout with the Arena Lakehouse Python environment.
Set catalogue to the retained catalogue path, source_id to the matching
source, archive to one retained body, archive_sha256 to its recorded digest,
observed_at to its recorded UTC observation and staging_version to the
recorded staging contract. The comparison parses the body twice in memory.

~~~bash
python3 - "$catalogue" "$source_id" "$archive" "$archive_sha256" "$observed_at" "$staging_version" <<'PYTHON'
from dataclasses import replace
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import sys
import unicodedata

from arena_lakehouse.openfootball import MAX_BYTES, load_sources, parse_payload

catalogue, source_id, archive, expected_digest, observation, version = sys.argv[1:]
source = load_sources(Path(catalogue))[source_id]
with Path(archive).open("rb") as stream:
    body = stream.read(MAX_BYTES + 1)
if len(body) > MAX_BYTES or sha256(body).hexdigest() != expected_digest:
    raise SystemExit("Archive size or digest differs from the retained evidence")

def name(value):
    return unicodedata.normalize("NFC", value).strip()

literal, normalized = {}, {}
for key, value in (source.team_aliases or {}).items():
    canonical = name(value)
    normalized_key = name(key)
    if normalized_key in normalized and normalized[normalized_key] != canonical:
        raise SystemExit("Conflicting aliases after normalization")
    normalized[normalized_key] = canonical
    if key == normalized_key:
        literal[key] = canonical

observed = datetime.fromisoformat(observation)
def identities(aliases):
    parsed = parse_payload(body, replace(source, team_aliases=aliases), observed, staging_version=version)
    if parsed.quarantine or parsed.duplicates:
        raise SystemExit("Review rejected or repeated source rows before comparing identities")
    result = {}
    for row in parsed.rows:
        key = (row["source_date"], row["round"], row["team_a"], row["team_b"], row["occurrence"],
               row.get("source_match_number"))
        if key in result:
            raise SystemExit("Multiple rows have the same comparison key")
        result[key] = {field: row[field] for field in ("match_id", "team_a_id", "team_b_id")}
    return result

before, after = identities(literal), identities(normalized)
if before.keys() != after.keys():
    raise SystemExit("Source rows differ between lookups")
print(f"Verified {expected_digest}; compared {len(before)} source records")
for key, old in before.items():
    if old != after[key]:
        print(key, old, after[key])
PYTHON
~~~

Repeat with all archived observations that contributed retained revisions.
The example stops on rejected or repeated rows because they need individual
review. Keep the output private with the source bodies and catalogue.

## Review both identity changes

| Match identity | Finding to record | Why it matters |
| --- | --- | --- |
| Derived from the opponents | The candidate creates a different `match_id` for the same source observation. | A resumed workspace could retain two current rows for one match. |
| Derived from a source match number | The candidate keeps the `match_id` and changes a team ID in its business fields. | A resumed workspace could append a revision even though the source body did not change. |

Proceed with the collector's normal resume checks only if the lookup has
no effect on identities. A change to either identity requires a separately
reviewed migration or a new workspace. Stop the review when evidence is
missing, policy is mixed within a source, or alias collisions remain
unresolved. Editing the policy marker can hide a mismatch without changing
the retained rows.

The [collector regression](https://github.com/Manuelma4/arena-lakehouse/commit/ad2629cb91cb7c6d9ffdc07c37c4b0078f8f2480)
covers a numbered match with a synthetic alias in an offline fixture.
That maintenance branch checks that incompatible resume stops before fetch or archive writes
and leaves retained revisions intact. The compatibility check does not
rewrite old workspaces. This preflight describes a review procedure.
