"""Offline protocol and staging invariants; no test makes a network request."""

import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest

from arena_lakehouse.openfootball import (
    AcquisitionError, OpenFootballCollector, STAGING_VERSION, STAGING_VERSION_V2,
    WORLD_CUP_REF, WORLD_CUP_SHA256, load_sources, parse_payload,
)


NOW = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
CATALOGUE = Path(__file__).parents[1] / "config/openfootball_sources.json"
SOURCE = load_sources(CATALOGUE)["england-premier-2026-27"]
MATCH = dict(round="Matchday 1", date="2026-08-21", team1="Original Club One", team2="Original Club Two")


def body(*rows, source=SOURCE):
    return json.dumps(dict(name=source.name, matches=list(rows)), ensure_ascii=False).encode()


def read_state(collector, table="current"):
    with sqlite3.connect(collector.state_path) as connection:
        return [json.loads(row[0]) for row in connection.execute(f"SELECT row_json FROM {table} ORDER BY match_id")]


def test_catalogue_has_exactly_verified_no_token_sources():
    sources = load_sources(CATALOGUE)
    assert len(sources) == 12
    assert {s.region for s in sources.values()} == {"Europe", "South America", "International"}
    assert sum(s.region == "Europe" for s in sources.values()) == 5
    assert all(s.url.startswith("https://raw.githubusercontent.com/openfootball/football.json/master/")
               for s in sources.values() if s.team_type == "club")
    worldcup = sources["worldcup-2026"]
    assert worldcup.url == f"https://raw.githubusercontent.com/openfootball/worldcup.json/{WORLD_CUP_REF}/2026/worldcup.json"
    assert worldcup.team_type == "national"


@pytest.mark.parametrize("bad", ["../private", "https://example.test/data", "2026-27/../data.json"])
def test_source_cannot_fetch_arbitrary_url_or_traverse_paths(bad):
    with pytest.raises(ValueError):
        replace(SOURCE, path=bad)


def test_precise_staging_keeps_dates_local_times_and_unknown_results():
    parsed = parse_payload(body(MATCH, dict(MATCH, round="Matchday 2", time="19:30", score=[0, 0])), SOURCE, NOW)
    date_only = next(row for row in parsed.rows if row["round"] == "Matchday 1")
    local = next(row for row in parsed.rows if row["round"] == "Matchday 2")
    assert parsed.quarantine == []
    assert date_only["source_date"] == "2026-08-21"
    assert date_only["kickoff_precision"] == "date_only" and date_only["local_time"] is None
    assert date_only["result_status"] == "unknown_result" and date_only["score_a"] is None
    assert local["kickoff_precision"] == "local_minute" and local["local_time"] == "19:30"
    assert local["result_status"] == "observed_result" and local["score_a"] == local["score_b"] == 0
    for row in parsed.rows:
        assert row["timezone"] is row["start_time"] is row["completed_at"] is None
        assert row["observed_at"] == "2026-10-06T12:00:00.000000Z"
        assert row["prediction_eligible"] is False


def test_knockout_score_fields_are_preserved_without_winner_or_regulation_inference():
    score = {"ft": [1, 1], "ht": [0, 0], "et": [2, 2], "p": [4, 5]}
    row = parse_payload(body(dict(MATCH, score=score)), SOURCE, NOW).rows[0]
    assert json.loads(row["score_details_json"]) == score
    assert row["score_a"] == row["score_b"] == 1
    assert row["score_basis"] == "source_ft_unverified_regulation"
    assert row["prediction_eligible"] is False


@pytest.mark.parametrize("score", [[1], [-1, 0], [True, 0], [1.5, 0], {"winner": 1}, "1-0"])
def test_invalid_score_variants_quarantine(score):
    parsed = parse_payload(body(dict(MATCH, score=score)), SOURCE, NOW)
    assert parsed.rows == [] and len(parsed.quarantine) == 1


@pytest.mark.parametrize("change", [dict(round=None), dict(team1=""), dict(team2=MATCH["team1"]),
                                  dict(date="2026-02-30"), dict(time="24:00"), dict(occurrence=0)])
def test_schema_identity_and_clock_errors_quarantine(change):
    parsed = parse_payload(body(dict(MATCH, **change)), SOURCE, NOW)
    assert parsed.rows == [] and len(parsed.quarantine) == 1


def test_idempotency_schedule_score_corrections_and_collection_availability(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    raw = body(MATCH)
    first = collector.ingest_bytes(SOURCE, raw, observed_at=NOW)
    replay = collector.ingest_bytes(SOURCE, raw, observed_at=NOW + timedelta(hours=1))
    assert (first.changed, replay.changed, replay.unchanged) == (1, 0, 1)
    first_row = read_state(collector)[0]
    assert first_row["observed_at"] == first.observed_at
    corrected = body(dict(MATCH, date="2026-09-01", time="20:00", score={"ft": [2, 1]}))
    third = collector.ingest_bytes(SOURCE, corrected, observed_at=NOW + timedelta(days=1))
    row = read_state(collector)[0]
    assert row["match_id"] == first_row["match_id"] and row["team_a_id"] == first_row["team_a_id"]
    assert row["revision"] == 2 and row["source_date"] == "2026-09-01"
    assert row["observed_at"] == third.observed_at
    assert len(read_state(collector, "history")) == 2
    assert row["completed_at"] is None
    with pytest.raises(ValueError, match="backwards"):
        collector.ingest_bytes(SOURCE, raw, observed_at=NOW)
    assert len(read_state(collector, "history")) == 2


def test_equivalent_score_shapes_do_not_create_a_revision(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    collector.ingest_bytes(SOURCE, body(dict(MATCH, score=[2, 1])), observed_at=NOW)
    report = collector.ingest_bytes(SOURCE, body(dict(MATCH, score={"ft": [2, 1]})),
                                   observed_at=NOW + timedelta(days=1))
    assert report.changed == 0 and report.unchanged == 1


def test_team_identity_survives_seasons_but_country_names_do_not_conflate():
    one = parse_payload(body(MATCH), SOURCE, NOW).rows[0]
    next_season = replace(SOURCE, source_id="england-premier-2027-28", season="2027-28",
                          path="2027-28/en.1.json", name="English Premier League 2027/28")
    two = parse_payload(body(MATCH, source=next_season), next_season, NOW).rows[0]
    another_country = replace(SOURCE, team_namespace="openfootball-spain")
    three = parse_payload(body(MATCH, source=another_country), another_country, NOW).rows[0]
    assert one["team_a_id"] == two["team_a_id"] and one["match_id"] != two["match_id"]
    assert one["team_a_id"] != three["team_a_id"]
    assert one["team_identity_status"] == "unresolved_name_derived_not_official"


def test_reviewed_alias_preserves_match_identity_on_rename(tmp_path):
    source = replace(SOURCE, team_aliases={"Original Club One Renamed": "Original Club One"})
    collector = OpenFootballCollector(tmp_path)
    collector.ingest_bytes(source, body(MATCH, source=source), observed_at=NOW)
    first = read_state(collector)[0]
    report = collector.ingest_bytes(source, body(dict(MATCH, team1="Original Club One Renamed"), source=source),
                                   observed_at=NOW + timedelta(days=1))
    second = read_state(collector)[0]
    assert report.changed == 1 and second["match_id"] == first["match_id"]
    assert second["team_a_id"] == first["team_a_id"] and second["team_a"].endswith("Renamed")
    with pytest.raises(AcquisitionError, match="catalogue changed"):
        collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW + timedelta(days=2))


def test_duplicate_collapse_collision_is_symmetric_and_explicit_occurrence_separates():
    assert parse_payload(body(MATCH, MATCH), SOURCE, NOW).duplicates == 1
    conflict = dict(MATCH, date="2026-08-22")
    for records in ((MATCH, conflict), (conflict, MATCH)):
        parsed = parse_payload(body(*records), SOURCE, NOW)
        assert parsed.rows == [] and len(parsed.quarantine) == 2
        assert all("Conflicting match identity" in q["reason"] for q in parsed.quarantine)
    parsed = parse_payload(body(MATCH, dict(conflict, occurrence=2)), SOURCE, NOW)
    assert len(parsed.rows) == 2 and parsed.quarantine == []


def test_dry_offline_validation_makes_no_workspace_or_cursor(tmp_path):
    workspace = tmp_path / "uncreated"
    collector = OpenFootballCollector(workspace)
    report = collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, dry_run=True)
    assert report.changed == 1 and report.dry_run and report.archive_path is None
    assert not workspace.exists()


def test_conditional_fetch_archives_once_and_304_emits_no_revision(tmp_path):
    requests = []
    raw = body(MATCH)
    def response(request):
        requests.append(request)
        assert "authorization" not in request.headers and request.url == SOURCE.url
        if len(requests) == 1:
            return httpx.Response(200, content=raw, headers={"ETag": '"v1"'})
        assert request.headers["If-None-Match"] == '"v1"'
        return httpx.Response(304)
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        collector = OpenFootballCollector(tmp_path, client, min_interval=0)
        first = collector.collect(SOURCE, observed_at=NOW)
        second = collector.collect(SOURCE, observed_at=NOW + timedelta(minutes=1))
    assert second.status == "not_modified" and second.changed == 0
    assert first.source_sha256 == hashlib.sha256(raw).hexdigest()
    assert (tmp_path / first.archive_path).read_bytes() == raw
    row = read_state(collector)[0]
    assert row["source_sha256"] == first.source_sha256 and row["source_url"] == SOURCE.url
    assert row["license"] == "CC0-1.0" and len(read_state(collector, "history")) == 1
    with sqlite3.connect(collector.state_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM polls").fetchone()[0] == 2


def test_last_modified_and_dry_fetch_do_not_update_cursor(tmp_path):
    headers_seen = []
    def response(request):
        headers_seen.append(dict(request.headers))
        return httpx.Response(200, content=body(MATCH), headers={"Last-Modified": "Tue, 06 Oct 2026 11:00:00 GMT"})
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        collector = OpenFootballCollector(tmp_path, client, min_interval=0)
        collector.collect(SOURCE, observed_at=NOW)
        collector.collect(SOURCE, observed_at=NOW + timedelta(hours=1), dry_run=True)
    assert headers_seen[1]["if-modified-since"] == "Tue, 06 Oct 2026 11:00:00 GMT"
    assert len(read_state(collector, "history")) == 1
    with sqlite3.connect(collector.state_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM polls").fetchone()[0] == 1


def test_missing_and_corrupt_conditional_cache_are_not_successful(tmp_path):
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(304))) as client:
        collector = OpenFootballCollector(tmp_path, client, min_interval=0)
        with pytest.raises(AcquisitionError, match="no previously archived"):
            collector.collect(SOURCE, observed_at=NOW)
        assert not collector.state_path.exists()
        first = collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, validators={"etag": '"v1"'})
        (tmp_path / first.archive_path).write_bytes(b"corrupt")
        with pytest.raises(AcquisitionError, match="missing or corrupt"):
            collector.collect(SOURCE, observed_at=NOW + timedelta(minutes=1))


def test_retry_and_rate_budgets_are_bounded(tmp_path):
    clock, sleeps, calls = [0.0], [], []
    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds
    def response(request):
        calls.append(request)
        if len(calls) < 3:
            return httpx.Response(429, headers={"Retry-After": "1000"})
        return httpx.Response(200, content=body(MATCH))
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        collector = OpenFootballCollector(tmp_path, client, attempts=3, min_interval=1,
                                          sleep=sleep, monotonic=lambda: clock[0])
        assert collector.collect(SOURCE, observed_at=NOW).changed == 1
    assert len(calls) == 3 and all(0 <= delay <= 10 for delay in sleeps) and sum(sleeps) == 20


@pytest.mark.parametrize(("header", "delay"), [
    ("Wed, 01 Jan 2098 00:00:00 GMT", 10),
    ("Sat, 01 Jan 2000 00:00:00 GMT", 0),
])
def test_dated_retry_after_uses_the_openfootball_delay_bound(tmp_path, header, delay):
    calls, sleeps = [], []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": header})
        return httpx.Response(200, content=body(MATCH))

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        collector = OpenFootballCollector(
            tmp_path, client, attempts=2, min_interval=0, sleep=sleeps.append,
        )
        assert collector.collect(SOURCE, observed_at=NOW).changed == 1
    assert len(calls) == 2
    assert sleeps == [delay, 0]


@pytest.mark.parametrize("status,expected_calls", [(503, 2), (403, 1), (302, 1)])
def test_http_failure_never_commits_state(tmp_path, status, expected_calls):
    calls = []
    def response(request):
        calls.append(request)
        return httpx.Response(status)
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        collector = OpenFootballCollector(tmp_path, client, attempts=2, min_interval=0, sleep=lambda _: None)
        with pytest.raises(AcquisitionError):
            collector.collect(SOURCE, observed_at=NOW)
    assert len(calls) == expected_calls and not collector.state_path.exists()


def test_timeout_retries_then_stops(tmp_path):
    calls = []
    def response(request):
        calls.append(request)
        raise httpx.ReadTimeout("offline timeout", request=request)
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        collector = OpenFootballCollector(tmp_path, client, attempts=2, min_interval=0, sleep=lambda _: None)
        with pytest.raises(AcquisitionError, match="2 attempts"):
            collector.collect(SOURCE, observed_at=NOW)
    assert len(calls) == 2 and not collector.state_path.exists()


def test_malformed_payload_is_archived_and_quarantine_is_idempotent(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    raw = b'{"matches": malformed}'
    first = collector.ingest_bytes(SOURCE, raw, observed_at=NOW)
    collector.ingest_bytes(SOURCE, raw, observed_at=NOW + timedelta(days=1))
    assert first.quarantined == 1 and first.changed == 0
    assert (tmp_path / first.archive_path).read_bytes() == raw
    with sqlite3.connect(collector.state_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 1


def test_duplicate_json_keys_cannot_silently_change_schema():
    raw = ('{"name":"' + SOURCE.name + '","matches":[],"matches":[{}]}').encode()
    parsed = parse_payload(raw, SOURCE, NOW)
    assert parsed.rows == [] and "Duplicate JSON key" in parsed.quarantine[0]["reason"]


def test_overlapping_source_scope_cannot_steal_a_stable_match_identity(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    overlapping = replace(SOURCE, source_id="another-source-same-competition-season")
    with pytest.raises(AcquisitionError, match="another source"):
        collector.ingest_bytes(overlapping, body(MATCH, source=overlapping),
                               observed_at=NOW + timedelta(days=1))
    assert len(read_state(collector, "history")) == 1 and read_state(collector)[0]["source_id"] == SOURCE.source_id


def test_database_failure_rolls_back_revision_and_poll_but_preserves_raw(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    with sqlite3.connect(collector.state_path) as connection:
        connection.execute("CREATE TRIGGER test_fail BEFORE INSERT ON current BEGIN SELECT RAISE(ABORT,'failure'); END")
    corrected = body(dict(MATCH, score=[2, 1]))
    with pytest.raises(sqlite3.IntegrityError, match="failure"):
        collector.ingest_bytes(SOURCE, corrected, observed_at=NOW + timedelta(days=1))
    assert len(read_state(collector, "history")) == 1 and read_state(collector)[0]["score_a"] is None
    assert (tmp_path / "raw" / SOURCE.source_id / (hashlib.sha256(corrected).hexdigest() + ".json")).exists()


def test_export_preserves_a_dangling_destination(tmp_path):
    collector = OpenFootballCollector(tmp_path / "workspace")
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    destination = tmp_path / "staging"
    missing = tmp_path / "elsewhere"
    destination.symlink_to(missing, target_is_directory=True)
    with pytest.raises(ValueError, match="Staging export destination already exists"):
        collector.export(destination)
    assert destination.readlink() == missing
    assert not missing.exists()


@pytest.mark.parametrize(("response_tag", "is_current"), [
    ('"first"', True), ('W/"first"', True), ('"second"', False), ('W/"second"', False),
])
def test_304_cannot_revalidate_a_different_response_tag(tmp_path, response_tag, is_current):
    def respond(request):
        assert request.headers["If-None-Match"] == '"first"'
        return httpx.Response(304, headers={"etag": response_tag})

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path, client=http)
        collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, validators={"etag": '"first"'})
        before = collector.state_path.read_bytes()
        if is_current:
            assert collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1)).status == "not_modified"
        else:
            with pytest.raises(AcquisitionError, match="304 ETag does not match the request validator"):
                collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1))
            assert collector.state_path.read_bytes() == before


@pytest.mark.parametrize(("response_date", "uses_tag", "reusable"), [
    (None, False, True),
    ("Tue, 06 Oct 2026 10:59:59 GMT", False, True),
    ("Tue Oct  6 11:00:00 2026", False, True),
    ("Tue, 06 Oct 2026 11:00:01 GMT", False, False),
    ("invalid", False, False),
    ("Tue, 06 Oct 2026 11:00:01 GMT", True, True),
])
def test_304_last_modified_respects_the_request_validator(tmp_path, response_date, uses_tag, reusable):
    original_date = "Tue, 06 Oct 2026 11:00:00 GMT"

    def respond(request):
        if uses_tag:
            assert request.headers["If-None-Match"] == '"first"'
            assert "If-Modified-Since" not in request.headers
        else:
            assert request.headers["If-Modified-Since"] == original_date
        return httpx.Response(304, headers={"Last-Modified": response_date} if response_date else {})

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path, client=http)
        validators = {"last-modified": original_date}
        if uses_tag:
            validators["etag"] = '"first"'
        collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, validators=validators)
        if reusable:
            assert collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1)).status == "not_modified"
        else:
            before = collector.state_path.read_bytes()
            with pytest.raises(AcquisitionError, match="304 Last-Modified"):
                collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1))
            assert collector.state_path.read_bytes() == before


def test_invalid_saved_last_modified_does_not_make_a_conditional_request(tmp_path):
    def respond(request):
        assert "If-Modified-Since" not in request.headers
        return httpx.Response(200, content=body(MATCH))

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path, client=http, min_interval=0)
        collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, validators={"last-modified": "invalid"})
        collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1))


def test_304_cannot_restore_an_archive_superseded_during_the_request(tmp_path):
    def respond(request):
        assert request.headers["If-None-Match"] == '"old"'
        updater.ingest_bytes(SOURCE, corrected, observed_at=NOW + timedelta(seconds=1),
                             validators={"etag": '"new"'})
        return httpx.Response(304)

    corrected = body(dict(MATCH, score=[1, 0]))
    updater = OpenFootballCollector(tmp_path)
    updater.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW, validators={"etag": '"old"'})
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path, client=http)
        with pytest.raises(AcquisitionError, match="Source archive changed during conditional collection"):
            collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=2))
    with sqlite3.connect(updater.state_path) as state:
        assert state.execute("SELECT etag FROM cache").fetchall() == [('"new"',)]
        assert state.execute("SELECT status FROM polls ORDER BY poll_id").fetchall() == [("collected",), ("collected",)]


def test_304_requires_a_validator_on_the_request_even_with_a_saved_body(tmp_path):
    def respond(request):
        assert "If-None-Match" not in request.headers
        assert "If-Modified-Since" not in request.headers
        return httpx.Response(304)

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path, client=http)
        collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
        before = collector.state_path.read_bytes()
        with pytest.raises(AcquisitionError, match="304 received for an unconditional request"):
            collector.collect(SOURCE, observed_at=NOW + timedelta(seconds=1))
        assert collector.state_path.read_bytes() == before


def test_export_json_parquet_contract_checksums_and_empty_types(tmp_path):
    collector = OpenFootballCollector(tmp_path / "staging")
    collector.ingest_bytes(SOURCE, body(MATCH, dict(MATCH, round="Matchday 2", score=[1, 0])), observed_at=NOW)
    destination = tmp_path / "export"
    manifest = collector.export(destination)
    rows = json.loads((destination / "matches.json").read_text())
    assert rows == pq.read_table(destination / "matches.parquet").to_pylist()
    assert manifest["matches"] == manifest["revisions"] == 2 and manifest["canonical_compatible"] is False
    for name, digest in manifest["files"].items():
        assert hashlib.sha256((destination / name).read_bytes()).hexdigest() == digest
    with pytest.raises(ValueError, match="already exists"):
        collector.export(destination)
    empty = OpenFootballCollector(tmp_path / "empty")
    empty.ingest_bytes(SOURCE, body(dict(MATCH, round=None)), observed_at=NOW)
    empty.export(tmp_path / "empty-export")
    table = pq.read_table(tmp_path / "empty-export/matches.parquet")
    assert table.num_rows == 0 and str(table.schema.field("score_a").type) == "int64"


def test_export_audit_order_is_independent_of_sqlite_indexes(tmp_path):
    collector = OpenFootballCollector(tmp_path / "staging")
    for index, invalid_round in enumerate((None, "")):
        collector.ingest_bytes(
            SOURCE, body(MATCH, dict(MATCH, round=invalid_round)),
            observed_at=NOW + timedelta(seconds=index),
        )
    baseline = tmp_path / "baseline"
    collector.export(baseline)
    with closing(sqlite3.connect(collector.state_path)) as connection, connection:
        connection.execute("CREATE INDEX poll_export_order ON polls(source_id, poll_id DESC)")
        connection.execute("CREATE INDEX quarantine_export_order ON quarantine(source_id, sha256 DESC)")
    reindexed = tmp_path / "reindexed"
    collector.export(reindexed)
    for name in ("polls.json", "quarantine.json"):
        assert (baseline / name).read_bytes() == (reindexed / name).read_bytes()
    polls = json.loads((reindexed / "polls.json").read_bytes())
    assert [poll["poll_id"] for poll in polls] == [1, 2]


def test_export_requires_a_generation_time_at_or_after_the_latest_poll(tmp_path, monkeypatch):
    from arena_lakehouse import openfootball

    collector = OpenFootballCollector(tmp_path / "staging")
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)

    class FixedClock(datetime):
        instant = NOW - timedelta(microseconds=1)

        @classmethod
        def now(cls, tz=None):
            return cls.fromisoformat(cls.instant.astimezone(tz).isoformat())

    monkeypatch.setattr(openfootball, "datetime", FixedClock)
    destination = tmp_path / "exports" / "package"
    with pytest.raises(ValueError, match="Staging generation predates the latest poll"):
        collector.export(destination)
    assert not destination.parent.exists()

    FixedClock.instant = NOW
    assert collector.export(destination)["generated_at"] == "2026-10-06T12:00:00.000000Z"


def test_export_cannot_write_into_the_raw_archive(tmp_path):
    collector = OpenFootballCollector(tmp_path / "runtime")
    collected = collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    archive_path = collector.workspace / collected.archive_path
    original = archive_path.read_bytes()
    destination = archive_path.parent / "export"

    with pytest.raises(ValueError, match="Staging export must be outside the raw archive"):
        collector.export(destination)
    assert not destination.exists()
    assert archive_path.read_bytes() == original

    output = collector.workspace / "exports" / "package"
    assert collector.export(output)["matches"] == 1


@pytest.mark.parametrize("timestamp", [
    datetime.min.replace(tzinfo=timezone(timedelta(hours=1))),
    datetime.max.replace(tzinfo=timezone(timedelta(hours=-1))),
    datetime.min,
])
def test_unusable_collection_time_is_rejected_before_fetching(tmp_path, timestamp):
    def respond(_request):
        pytest.fail("Collector fetched the source despite an unusable observation time")

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        collector = OpenFootballCollector(tmp_path / "staging", client=http)
        with pytest.raises(ValueError, match="Collection time"):
            collector.collect(SOURCE, observed_at=timestamp)
        with pytest.raises(ValueError, match="Collection time"):
            collector.ingest_bytes(SOURCE, body(MATCH), observed_at=timestamp)
        assert not collector.workspace.exists()


def test_collection_time_requires_aware_instant_and_converts_offset():
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_payload(body(MATCH), SOURCE, NOW.replace(tzinfo=None))
    row = parse_payload(body(MATCH), SOURCE, NOW.astimezone(timezone(timedelta(hours=-5)))).rows[0]
    assert row["observed_at"] == "2026-10-06T12:00:00.000000Z"


WORLD_CUP = load_sources(CATALOGUE)['worldcup-2026']
PINNED_BODY = Path(__file__).parent / 'fixtures/worldcup-2026-pinned.json'


def test_worldcup_pinned_fixture_preserves_native_precision_and_scores():
    raw = PINNED_BODY.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == WORLD_CUP_SHA256
    parsed = parse_payload(raw, WORLD_CUP, NOW, staging_version=STAGING_VERSION_V2)
    assert parsed.quarantine == [] and len(parsed.rows) == 104
    assert len({r[f'team_{side}_id'] for r in parsed.rows for side in ('a', 'b')}) == 48
    assert {r['source_match_number'] for r in parsed.rows if r['source_match_number'] is not None} == set(range(73, 105))
    assert sum(r['source_match_number'] is None for r in parsed.rows) == 72
    final = next(r for r in parsed.rows if r['source_match_number'] == 104)
    assert (final['score_a'], final['score_b']) == (0, 0)
    assert json.loads(final['score_details_json']) == {'ft': [0, 0], 'ht': [0, 0], 'et': [1, 0]}
    assert all(r['kickoff_precision'] == 'offset_minute' and r['utc_offset_minutes'] is not None for r in parsed.rows)
    assert all(r['timezone'] is r['completed_at'] is None and r['prediction_eligible'] is False for r in parsed.rows)
    rollover = next(r for r in parsed.rows if r['team_a'] == 'South Korea' and r['source_date'] == '2026-06-11')
    assert rollover['local_time'] == '20:00' and rollover['utc_offset_minutes'] == -360
    assert rollover['start_time'] == '2026-06-12T02:00:00.000000Z'
    assert rollover['source_group'] == 'Group A' and rollover['ground'] == 'Guadalajara (Zapopan)'


@pytest.mark.parametrize('clock,expected', [
    ('23:30 UTC-4', '2026-06-12T03:30:00.000000Z'),
    ('00:30 UTC+5:30', '2026-06-10T19:00:00.000000Z'),
    ('12:00 UTC+0', '2026-06-11T12:00:00.000000Z'),
])
def test_explicit_numeric_offsets_include_calendar_rollover(clock, expected):
    row = dict(round='Group A', date='2026-06-11', time=clock, team1='Nation One', team2='Nation Two')
    parsed = parse_payload(body(row, source=WORLD_CUP), WORLD_CUP, NOW, staging_version=STAGING_VERSION_V2)
    assert parsed.quarantine == [] and parsed.rows[0]['start_time'] == expected


@pytest.mark.parametrize('changes', [dict(time='20:00 CET'), dict(time='20:00 UTC-14:01'),
    dict(time='20:00 UTC+15'), dict(time='20:00 UTC-4:60'), dict(num=True), dict(num=74.0),
    dict(group=[]), dict(ground=''), dict(num=0)])
def test_v2_unsupported_clocks_and_source_metadata_quarantine(changes):
    match = dict(round='Round of 32', date='2026-06-29', time='20:00 UTC-4',
                 team1='Nation One', team2='Nation Two', num=74)
    parsed = parse_payload(body(dict(match, **changes), source=WORLD_CUP), WORLD_CUP, NOW,
                           staging_version=STAGING_VERSION_V2)
    assert parsed.rows == [] and len(parsed.quarantine) == 1


@pytest.mark.parametrize("date_value,clock", [("0001-01-01", "00:00 UTC+1"), ("9999-12-31", "23:59 UTC-1")])
def test_unrepresentable_kickoff_quarantines_only_its_source_row(date_value, clock):
    normal = dict(round="Group A", date="2026-06-11", time="12:00 UTC+0",
                  team1="Nation One", team2="Nation Two", num=1)
    invalid = dict(normal, date=date_value, time=clock, num=2)
    parsed = parse_payload(body(invalid, normal, source=WORLD_CUP), WORLD_CUP, NOW,
                           staging_version=STAGING_VERSION_V2)
    assert [row["source_match_number"] for row in parsed.rows] == [1]
    assert len(parsed.quarantine) == 1
    assert parsed.quarantine[0]["index"] == 0
    assert parsed.quarantine[0]["reason"] == "kickoff cannot be represented in UTC"


def test_numbered_identity_survives_corrections_but_conflicts_are_symmetric():
    match = dict(round='Round of 32', date='2026-06-29', time='20:00 UTC-4',
                 team1='Nation One', team2='Nation Two', num=74, score={'ft': [1, 1], 'et': [1, 1], 'p': [3, 4]})
    correction = dict(match, round='Revised source round', date='2026-06-30', team1='Reviewed Nation One')
    before = parse_payload(body(match, source=WORLD_CUP), WORLD_CUP, NOW, staging_version=STAGING_VERSION_V2)
    after = parse_payload(body(correction, source=WORLD_CUP), WORLD_CUP, NOW, staging_version=STAGING_VERSION_V2)
    assert before.rows[0]['match_id'] == after.rows[0]['match_id']
    assert before.rows[0]['identity_basis'] == 'competition-season-source-match-number'
    for rows in ((match, correction), (correction, match)):
        conflict = parse_payload(body(*rows, source=WORLD_CUP), WORLD_CUP, NOW, staging_version=STAGING_VERSION_V2)
        assert conflict.rows == [] and len(conflict.quarantine) == 2


def test_pinned_worldcup_acquisition_is_idempotent_and_archives_exact_bytes(tmp_path):
    collector = OpenFootballCollector(tmp_path, staging_version=STAGING_VERSION_V2)
    raw = PINNED_BODY.read_bytes()
    first = collector.ingest_bytes(WORLD_CUP, raw, observed_at=NOW)
    replay = collector.ingest_bytes(WORLD_CUP, raw, observed_at=NOW + timedelta(minutes=1))
    assert first.changed == first.accepted == replay.unchanged == 104
    assert replay.changed == 0 and len(read_state(collector, 'history')) == 104
    assert (tmp_path / first.archive_path).read_bytes() == raw
    assert all(row['observed_at'] == first.observed_at for row in read_state(collector))
    stage = tmp_path / 'export'
    manifest = collector.export(stage)
    assert manifest['staging_version'] == STAGING_VERSION_V2
    schema = pq.read_table(stage / 'matches.parquet').schema
    assert str(schema.field('source_match_number').type) == str(schema.field('utc_offset_minutes').type) == 'int64'


def test_pinned_source_rejects_modified_bytes_before_archival(tmp_path):
    collector = OpenFootballCollector(tmp_path / 'runtime', staging_version=STAGING_VERSION_V2)
    raw = PINNED_BODY.read_bytes() + b' '
    with pytest.raises(AcquisitionError, match='reviewed immutable source'):
        collector.ingest_bytes(WORLD_CUP, raw, observed_at=NOW)
    assert not collector.workspace.exists()


@pytest.mark.parametrize('first_version,second_version', [(STAGING_VERSION, STAGING_VERSION_V2),
                                                         (STAGING_VERSION_V2, STAGING_VERSION)])
def test_workspace_version_cannot_migrate_implicitly(tmp_path, first_version, second_version):
    first = OpenFootballCollector(tmp_path, staging_version=first_version)
    first.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    before = first.state_path.read_bytes()
    second = OpenFootballCollector(tmp_path, staging_version=second_version)
    with pytest.raises(AcquisitionError, match='separate workspace'):
        second.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW + timedelta(minutes=1))
    with pytest.raises(AcquisitionError, match='separate workspace'):
        second.export(tmp_path / 'wrong-version-export')
    assert first.state_path.read_bytes() == before


def test_old_v1_workspace_fingerprint_and_business_identity_remain_exact(tmp_path):
    # Golden values measured from the pre-v2 collector at HEAD, not recomputed with the new code.
    assert SOURCE.fingerprint == 'f96477f8ec54b8cb1c4c6638a8103f9d05e74c1b15b6dcbace31e4ae506ebf9f'
    collector = OpenFootballCollector(tmp_path)
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    row = read_state(collector)[0]
    assert row['match_id'] == 'openfootball:match:e5b76d8146eb337a5bbfc167'
    assert row['source_sha256'] == '845ecd7a527e3c19c5b05e731f8f6650e20a4dc00368955a9e4473e63310e067'
    assert row['event_id'] == row['match_id'] + ':1:921ebf8cba170c2f'
    with sqlite3.connect(collector.state_path) as connection:
        connection.execute('DROP TABLE metadata')
    replay = OpenFootballCollector(tmp_path).ingest_bytes(SOURCE, body(MATCH), observed_at=NOW + timedelta(minutes=1))
    assert replay.changed == 0 and replay.unchanged == 1
    export = tmp_path / 'legacy'
    collector.export(export)
    assert 'repository' not in json.loads((export / 'sources.json').read_text())[0]
    assert 'team_type' not in json.loads((export / 'matches.json').read_text())[0]


def test_conditional_cache_checks_archive_size_before_recording_a_poll(tmp_path, monkeypatch):
    payload = body(MATCH)
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(304))) as client:
        collector = OpenFootballCollector(tmp_path, client, min_interval=0)
        first = collector.ingest_bytes(SOURCE, payload, observed_at=NOW, validators={"etag": '"v1"'})
        archive = tmp_path / first.archive_path
        monkeypatch.setattr("arena_lakehouse.openfootball.MAX_BYTES", len(payload))
        assert collector.collect(SOURCE, observed_at=NOW + timedelta(minutes=1)).status == "not_modified"
        monkeypatch.setattr("arena_lakehouse.openfootball.MAX_BYTES", len(payload) - 1)

        with pytest.raises(AcquisitionError, match="missing or corrupt archive"):
            collector.collect(SOURCE, observed_at=NOW + timedelta(minutes=2))

    assert archive.read_bytes() == payload
    with sqlite3.connect(collector.state_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM polls").fetchone()[0] == 2


def test_validate_reads_only_up_to_the_local_body_limit(tmp_path, monkeypatch, capsys):
    from arena_lakehouse.openfootball import main

    payload = body(MATCH)
    path = tmp_path / "synthetic.json"
    path.write_bytes(payload)
    workspace = tmp_path / "not-created"
    command = ["--workspace", str(workspace), "validate", "--source", SOURCE.source_id, "--file", str(path)]
    monkeypatch.setattr("arena_lakehouse.openfootball.MAX_BYTES", len(payload))
    main(command)
    assert json.loads(capsys.readouterr().out)["changed"] == 1
    assert not workspace.exists()

    path.write_bytes(payload + b"\n")
    with pytest.raises(SystemExit) as error:
        main(command)
    assert error.value.code == 2
    assert "exceeds the 10 MB staging bound" in capsys.readouterr().err
    assert not workspace.exists()


@pytest.mark.parametrize(("payload", "message"), [
    ('{"catalogue_version":"1.0","license":"wrong","license":"CC0-1.0","sources":[]}', "Duplicate JSON key"),
    ('[]', "Unsupported source catalogue"),
    ('{"catalogue_version":"1.0","license":"CC0-1.0","sources":{}}', "sources must be a list"),
    ('{"catalogue_version":"1.0","license":"CC0-1.0","sources":[{}]}', "Invalid source catalogue entry"),
])
def test_load_sources_rejects_malformed_catalogues(tmp_path, payload, message):
    path = tmp_path / "sources.json"
    path.write_text(payload, encoding="utf-8")

    with pytest.raises(ValueError, match=message):
        load_sources(path)


@pytest.mark.parametrize('value', [b'1e309', b'-1e309'])
def test_openfootball_quarantines_decimal_overflow_without_losing_the_source(tmp_path, value):
    collector = OpenFootballCollector(tmp_path)
    payload = body(dict(MATCH, score={'ft': [123456, 0]})).replace(b'123456', value)
    report = collector.ingest_bytes(SOURCE, payload, observed_at=NOW)
    assert report.accepted == 0 and report.quarantined == 1
    assert (tmp_path / report.archive_path).read_bytes() == payload
    exported = tmp_path / 'export'
    assert collector.export(exported)['quarantine_rows'] == 1
    [entry] = json.loads((exported / 'quarantine.json').read_text(encoding='utf-8'))
    assert entry['reason'] == 'Non-finite JSON number' and entry['raw_json'] == 'null'


@pytest.mark.parametrize("observed_at", [NOW.replace(tzinfo=None), False, "2026-10-06T12:00:00Z"])
def test_collection_rejects_an_invalid_explicit_clock_before_fetch(tmp_path, observed_at):
    calls = []

    def reply(request):
        calls.append(request)
        return httpx.Response(200, content=body(MATCH))

    workspace = tmp_path / "unused"
    with httpx.Client(transport=httpx.MockTransport(reply)) as client:
        collector = OpenFootballCollector(workspace, client)
        with pytest.raises(ValueError, match="timezone-aware"):
            collector.collect(SOURCE, observed_at=observed_at)
    assert calls == []
    assert not workspace.exists()


def test_openfootball_alias_keys_follow_the_same_normalization_as_payload_names():
    review_key = ' Cafe\u0301 Club '
    source = replace(SOURCE, team_aliases={review_key: 'Reviewed Club'})
    payload = body(dict(MATCH, team1='Café Club'))
    parsed = parse_payload(payload, source, NOW)
    expected = parse_payload(payload, replace(SOURCE, team_aliases={'Café Club': 'Reviewed Club'}), NOW)
    assert parsed.rows[0]['team_a'] == 'Café Club'
    assert parsed.rows[0]['team_a_id'] == expected.rows[0]['team_a_id']
    assert parsed.rows[0]['match_id'] == expected.rows[0]['match_id']
    assert source.to_wire()['team_aliases'] == {review_key: 'Reviewed Club'}


def test_openfootball_alias_catalog_rejects_equivalent_keys():
    source = replace(SOURCE, team_aliases={'Café Club': 'One Club', 'Cafe\u0301 Club': 'Another Club'})
    with pytest.raises(ValueError, match='Duplicate normalized team alias'):
        parse_payload(body(MATCH), source, NOW)


def _legacy_alias_workspace(root, source, raw):
    collector = OpenFootballCollector(root)
    collector.ingest_bytes(replace(source, team_aliases=None), raw, observed_at=NOW)
    # The former collector recorded the original catalogue but ignored a padded key.
    with sqlite3.connect(collector.state_path) as db:
        db.execute("UPDATE sources SET fingerprint=?, source_json=? WHERE source_id=?",
                   (source.fingerprint, json.dumps(source.to_wire()), source.source_id))
        db.execute("DROP TABLE metadata")  # Pre-versioned v1 workspace.
    return collector


def test_legacy_alias_policy_blocks_before_fetch_or_archival(tmp_path):
    source = replace(SOURCE, team_aliases={" Cafe\u0301 Club ": "Reviewed Club"})
    raw = body(dict(MATCH, team1="Café Club"))
    legacy = _legacy_alias_workspace(tmp_path / "legacy", source, raw)
    before = legacy.state_path.read_bytes()
    archives = sorted(legacy.workspace.glob("raw/**/*.json"))
    calls = []
    def respond(request):
        calls.append(request)
        return httpx.Response(200, content=raw)

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        resumed = OpenFootballCollector(legacy.workspace, http)
        for dry_run in (True, False):
            with pytest.raises(AcquisitionError, match="alias lookup policy"):
                resumed.collect(source, observed_at=NOW + timedelta(minutes=1), dry_run=dry_run)
            with pytest.raises(AcquisitionError, match="alias lookup policy"):
                resumed.ingest_bytes(source, raw + b"\n", observed_at=NOW + timedelta(minutes=1), dry_run=dry_run)
    assert calls == []
    assert legacy.state_path.read_bytes() == before
    assert sorted(legacy.workspace.glob("raw/**/*.json")) == archives


def test_normalized_alias_policy_resumes_after_reopen_and_304(tmp_path):
    root = tmp_path / "fresh"
    source = replace(SOURCE, team_aliases={" Cafe\u0301 Club ": "Reviewed Club"})
    raw = body(dict(MATCH, team1="Café Club"))
    collector = OpenFootballCollector(root)
    first = collector.ingest_bytes(source, raw, observed_at=NOW, validators={"etag": '"one"'})
    assert first.changed == 1
    [first_row] = read_state(collector)

    def not_modified(request):
        assert request.headers["if-none-match"] == '"one"'
        return httpx.Response(304)

    with httpx.Client(transport=httpx.MockTransport(not_modified)) as http:
        resumed = OpenFootballCollector(root, http)
        second = resumed.collect(source, observed_at=NOW + timedelta(minutes=1))
        assert second.status == "not_modified" and second.changed == 0
        third = resumed.ingest_bytes(source, raw, observed_at=NOW + timedelta(minutes=2))
        assert third.changed == 0 and third.unchanged == 1
    assert read_state(collector) == [first_row]
    assert len(list(root.glob("raw/**/*.json"))) == 1


def test_alias_policy_is_rechecked_after_preflight(tmp_path, monkeypatch):
    import shutil

    source = replace(SOURCE, team_aliases={" Cafe\u0301 Club ": "Reviewed Club"})
    raw = body(dict(MATCH, team1="Café Club"))
    previous = _legacy_alias_workspace(tmp_path / "legacy", source, raw)
    target = tmp_path / "fresh"
    collector = OpenFootballCollector(target)
    preflight = collector._read_cache

    def interleave(other):
        assert preflight(other) is None
        shutil.copytree(previous.workspace, target)
        return None

    monkeypatch.setattr(collector, "_read_cache", interleave)
    with pytest.raises(AcquisitionError, match="alias lookup policy"):
        collector.ingest_bytes(source, raw, observed_at=NOW + timedelta(minutes=1))
    assert collector.state_path.read_bytes() == previous.state_path.read_bytes()
    assert len(list(target.glob("raw/**/*.json"))) == 1


def test_legacy_alias_that_keeps_the_same_identity_can_resume(tmp_path):
    source = replace(SOURCE, team_aliases={" Cafe\u0301 Club ": "Café Club"})
    raw = body(dict(MATCH, team1="Café Club"))
    previous = _legacy_alias_workspace(tmp_path / "legacy", source, raw)
    [first] = read_state(previous)
    report = OpenFootballCollector(previous.workspace).ingest_bytes(
        source, raw, observed_at=NOW + timedelta(minutes=1))
    assert report.changed == 0 and report.unchanged == 1
    assert read_state(previous) == [first]


def test_failed_first_poll_does_not_leave_an_alias_policy_marker(tmp_path):
    source = replace(SOURCE, team_aliases={" Cafe\u0301 Club ": "Reviewed Club"})
    raw = body(dict(MATCH, team1="Café Club"))
    collector = OpenFootballCollector(tmp_path / "fresh")
    with collector._connect() as db:
        db.execute("""CREATE TRIGGER reject_poll BEFORE INSERT ON polls BEGIN
                      SELECT RAISE(FAIL, 'fixture poll error'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="fixture poll error"):
        collector.ingest_bytes(source, raw, observed_at=NOW)
    with sqlite3.connect(collector.state_path) as db:
        assert db.execute("SELECT key FROM metadata").fetchall() == [("staging_version",)]
        assert db.execute("SELECT source_id FROM sources").fetchall() == []
        assert db.execute("SELECT event_id FROM history").fetchall() == []
        db.execute("DROP TRIGGER reject_poll")
    assert collector.ingest_bytes(source, raw, observed_at=NOW).changed == 1
    assert collector.ingest_bytes(source, raw, observed_at=NOW + timedelta(minutes=1)).unchanged == 1


@pytest.mark.parametrize('version', [STAGING_VERSION, STAGING_VERSION_V2])
def test_empty_sqlite_file_can_bootstrap_staging(tmp_path, version):
    collector = OpenFootballCollector(tmp_path, staging_version=version)
    with closing(sqlite3.connect(collector.state_path)) as connection, connection:
        connection.execute('VACUUM')
    empty = collector.state_path.read_bytes()
    payload = body(MATCH)

    assert collector.ingest_bytes(SOURCE, payload, observed_at=NOW, dry_run=True).changed == 1
    assert collector.state_path.read_bytes() == empty
    assert collector.ingest_bytes(SOURCE, payload, observed_at=NOW).changed == 1
    replay = collector.ingest_bytes(SOURCE, payload, observed_at=NOW + timedelta(minutes=1))
    assert replay.unchanged == 1 and replay.changed == 0
    assert collector.export(tmp_path / 'export')['staging_version'] == version


def test_empty_sqlite_file_has_no_exportable_state(tmp_path):
    collector = OpenFootballCollector(tmp_path)
    collector.state_path.touch()
    with pytest.raises(ValueError, match='No staging state exists'):
        collector.export(tmp_path / 'empty-export')
    assert not (tmp_path / 'empty-export').exists()


def test_failed_staging_version_write_leaves_the_schema_uninitialized(tmp_path, monkeypatch):
    collector = OpenFootballCollector(tmp_path, staging_version=STAGING_VERSION_V2)
    connect = sqlite3.connect

    class FailedVersionWrite(sqlite3.Connection):
        def execute(self, sql, parameters=()):
            if sql.startswith('INSERT INTO metadata'):
                raise sqlite3.OperationalError('simulated version write failure')
            return super().execute(sql, parameters)

    def connect_with_failure(*args, **kwargs):
        return connect(*args, factory=FailedVersionWrite, **kwargs)

    with monkeypatch.context() as injection:
        injection.setattr(sqlite3, 'connect', connect_with_failure)
        with pytest.raises(sqlite3.OperationalError, match='simulated version write failure'):
            collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    with closing(connect(collector.state_path)) as connection:
        assert connection.execute('SELECT name FROM sqlite_master').fetchall() == []
    assert collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW).changed == 1


def test_staging_connection_is_closed_when_schema_initialization_fails(tmp_path, monkeypatch):
    actual_connect = sqlite3.connect
    opened = []

    def refuse_table_creation(*args, **kwargs):
        connection = actual_connect(*args, **kwargs)
        opened.append(connection)
        connection.set_authorizer(
            lambda operation, *_: sqlite3.SQLITE_DENY if operation == sqlite3.SQLITE_CREATE_TABLE else sqlite3.SQLITE_OK
        )
        return connection

    collector = OpenFootballCollector(tmp_path)
    monkeypatch.setattr(sqlite3, "connect", refuse_table_creation)
    try:
        with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
            collector._connect()
        assert len(opened) == 1
        with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
            opened[0].execute("SELECT 1")
    finally:
        for connection in opened:
            connection.close()


@pytest.mark.parametrize("version", [STAGING_VERSION, STAGING_VERSION_V2])
def test_failed_staging_export_removes_only_its_incomplete_directory(tmp_path, monkeypatch, version):
    collector = OpenFootballCollector(tmp_path / "staging", staging_version=version)
    collector.workspace.mkdir()
    collector.state_path.touch()
    collector.ingest_bytes(SOURCE, body(MATCH), observed_at=NOW)
    before = collector.state_path.read_bytes()
    destination = tmp_path / "exports" / "example"
    unrelated = destination.with_name("example.tmp-preserved")
    unrelated.mkdir(parents=True)
    (unrelated / "receipt").write_text("another export", encoding="utf-8")

    def fail_write(_table, target, **_kwargs):
        target.write_bytes(b"partial Parquet")
        raise OSError("fixture disk error")

    with monkeypatch.context() as patch:
        patch.setattr(pq, "write_table", fail_write)
        with pytest.raises(OSError, match="fixture disk error"):
            collector.export(destination)
    assert list(destination.parent.iterdir()) == [unrelated]
    assert (unrelated / "receipt").read_text(encoding="utf-8") == "another export"
    assert collector.state_path.read_bytes() == before

    manifest = collector.export(destination)
    assert manifest["matches"] == 1 and manifest["staging_version"] == version
    assert (destination / "manifest.json").is_file()


def test_numbered_national_legacy_alias_resume_preserves_original_revision(tmp_path, monkeypatch):
    raw = PINNED_BODY.read_bytes()
    source = replace(WORLD_CUP, team_aliases={" Spain ": "Reviewed Spain"})
    collector = OpenFootballCollector(tmp_path, staging_version=STAGING_VERSION_V2)
    with monkeypatch.context() as legacy:
        legacy.setattr(type(source), "normalized_aliases", lambda self: self.team_aliases or {})
        first = collector.ingest_bytes(source, raw, observed_at=NOW, validators={"etag": '"legacy"'})

    with closing(sqlite3.connect(collector.state_path)) as db, db:
        db.execute("DELETE FROM metadata WHERE key=?", [f"source_alias_lookup:{source.source_id}"])
        assert db.execute("SELECT value FROM metadata WHERE key='staging_version'").fetchone() == (STAGING_VERSION_V2,)

    original = next(row for row in read_state(collector) if row["source_match_number"] == 104)
    refreshed = parse_payload(raw, source, NOW, staging_version=STAGING_VERSION_V2)
    numbered = next(row for row in refreshed.rows if row["source_match_number"] == 104)
    assert first.changed == 104
    assert numbered["match_id"] == original["match_id"]
    assert numbered["identity_basis"] == original["identity_basis"] == "competition-season-source-match-number"
    assert numbered["team_a_id"] != original["team_a_id"]

    previous_bytes = collector.state_path.read_bytes()
    previous_history = read_state(collector, "history")
    previous_archives = {path: path.read_bytes() for path in (tmp_path / "raw").rglob("*.json")}
    assert previous_archives == {tmp_path / first.archive_path: raw}
    attempts = []

    def respond(request):
        attempts.append(request)
        return httpx.Response(304)

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        resumed = OpenFootballCollector(tmp_path, http, staging_version=STAGING_VERSION_V2)
        for dry_run in (False, True):
            with pytest.raises(AcquisitionError, match="alias lookup policy"):
                resumed.collect(source, observed_at=NOW + timedelta(minutes=1), dry_run=dry_run)
            with pytest.raises(AcquisitionError, match="alias lookup policy"):
                resumed.ingest_bytes(source, raw, observed_at=NOW + timedelta(minutes=1), dry_run=dry_run)
    assert attempts == []
    assert collector.state_path.read_bytes() == previous_bytes
    assert read_state(collector, "history") == previous_history
    assert {path: path.read_bytes() for path in (tmp_path / "raw").rglob("*.json")} == previous_archives
