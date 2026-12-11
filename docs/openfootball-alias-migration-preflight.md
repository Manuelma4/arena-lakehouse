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
