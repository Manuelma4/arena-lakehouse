import itertools
import json
import sqlite3
from datetime import datetime, timedelta

import pytest

from arena_lakehouse import cli
from arena_lakehouse.engine import Pipeline, latest, team_stats
from arena_lakehouse.operations import STAGES, StageLedger, bounded_window, validated_new_events
from arena_lakehouse.schema import MatchEvent
from arena_lakehouse.synthetic import generate


@pytest.mark.parametrize("field", ["event_id", "match_id", "competition", "team_a_id", "team_b_id", "team_a", "team_b"])
def test_blank_match_fields_are_quarantined_or_rejected_before_publication(tmp_path, field):
    event = generate(20, faults=False)[0]
    invalid = {**event, field: " \t\u00a0"}
    pipeline = Pipeline(tmp_path)
    assert pipeline.ingest([invalid])["quarantined"] == 1
    assert pipeline.events() == []
    with pytest.raises(ValueError, match=field):
        validated_new_events([], [invalid])
    original = {**event, field: " Équipe 甲 "}
    assert MatchEvent.model_validate(original).row()[field] == original[field]


def test_oversized_revision_does_not_abort_reference_ingestion(tmp_path):
    event = generate(20, faults=False)[0]
    invalid = dict(event, revision=2**63)
    boundary = dict(event, revision=2**63 - 1)
    pipeline = Pipeline(tmp_path)
    result = pipeline.ingest([invalid, boundary])
    assert (result["quarantined"], result["accepted"]) == (1, 1)
    assert pipeline.events()[0]["revision"] == 2**63 - 1
    with pytest.raises(ValueError, match="revision"):
        validated_new_events([], [invalid])


@pytest.mark.parametrize("clock", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
def test_event_outside_utc_range_does_not_abort_reference_ingestion(tmp_path, clock):
    event = generate(20, faults=False)[0]
    invalid = {**event, "observed_at": clock}
    pipeline = Pipeline(tmp_path)
    result = pipeline.ingest([invalid, event])
    assert (result["quarantined"], result["accepted"]) == (1, 1)
    with pytest.raises(ValueError, match="UTC range"):
        validated_new_events([], [invalid])


@pytest.mark.parametrize("incompatibility", ["team_identity", "observation_time"])
def test_inconsistent_revision_chain_is_order_independent(tmp_path, incompatibility):
    versions = [r for r in generate(20, faults=False) if r["match_id"] == "synthetic:football:000000"]
    one, two = sorted(versions, key=lambda r: r["revision"])
    if incompatibility == "team_identity":
        two = dict(two, team_a_id="football:changed")
    else:
        one = dict(one, observed_at=two["observed_at"])
    for index, ordering in enumerate(itertools.permutations([one, two])):
        root = tmp_path / str(index)
        pipeline = Pipeline(root)
        for event in ordering:
            pipeline.ingest([event])
        assert pipeline.events() == []
        assert pipeline.quality()["summary"]["quarantined"] == 2
        # The decision survives a restart and later retransmission.
        Pipeline(root).ingest([one, two])
        assert Pipeline(root).events() == []
        assert Pipeline(root).quality()["summary"]["quarantined"] == 2


def test_reference_uses_latest_team_name_with_stable_scoped_identity():
    events = generate(60, faults=False)
    target = next(r for r in latest(events) if r["status"] == "scheduled" and r["sport"] == "football")
    corrected = MatchEvent.model_validate(dict(target, event_id=target["event_id"] + "rename", revision=2,
        observed_at="2026-01-01T00:00:00Z", team_a="Renamed Atlas")).row()
    results = team_stats(latest(events + [corrected]))
    team = next(r for r in results if r["team_id"] == corrected["team_a_id"] and r["sport"] == "football")
    assert team["team_name"] == "Renamed Atlas"
    assert len([r for r in results if r["team_id"] == team["team_id"] and r["sport"] == team["sport"]]) == 1


def test_global_event_id_collision_blocks_both_matches_regardless_of_order(tmp_path):
    completed = [e for e in generate(30, faults=False) if e["status"] == "finished" and e["sport"] == "football"][:2]
    original = completed[0]
    conflict = dict(completed[1], event_id=original["event_id"])
    for index, ordering in enumerate(itertools.permutations([original, conflict])):
        pipeline = Pipeline(tmp_path / str(index))
        pipeline.ingest(list(ordering))
        assert pipeline.events() == []
        pipeline.ingest([dict(original, event_id="retry-original"), dict(conflict, event_id="retry-conflict")])
        assert pipeline.events() == []


def test_overlapping_event_id_conflicts_cannot_restore_a_match_after_restart(tmp_path):
    original = next(e for e in generate(30, faults=False) if e["sport"] == "football" and e["status"] == "finished")
    second = dict(original, event_id="event-b", match_id="match-b")
    bridge = dict(second, event_id=original["event_id"])
    for index, ordering in enumerate(itertools.permutations([original, second, bridge])):
        root = tmp_path / str(index)
        pipeline = Pipeline(root)
        pipeline.ingest(list(ordering))
        assert pipeline.events() == []
        restarted = Pipeline(root)
        restarted.ingest([dict(original, event_id="retry-original"), dict(second, event_id="retry-second")])
        assert restarted.events() == []


def test_same_match_version_conflict_does_not_block_a_later_distinct_revision(tmp_path):
    original = next(e for e in generate(30, faults=False) if e["sport"] == "football" and e["status"] == "finished")
    pipeline = Pipeline(tmp_path)
    pipeline.ingest([original, dict(original, score_a=original["score_a"] + 1)])
    pipeline.ingest([original])
    assert pipeline.events() == []
    revised = dict(original, event_id="later-revision", revision=original["revision"] + 1,
                   observed_at="2026-01-01T00:00:00Z")
    pipeline.ingest([revised])
    assert [e["event_id"] for e in pipeline.events()] == ["later-revision"]


@pytest.mark.parametrize("blocked_kind", ["match", "version"])
def test_blocked_match_or_version_cannot_hide_an_active_event_id_collision(tmp_path, blocked_kind):
    original = next(e for e in generate(30, faults=False) if e["sport"] == "football" and e["status"] == "finished")
    pipeline = Pipeline(tmp_path)
    if blocked_kind == "match":
        conflict = dict(original, match_id="blocked-other")
    else:
        conflict = dict(original, event_id="conflict-version", score_a=original["score_a"] + 1)
    pipeline.ingest([original, conflict])
    active = dict(original, match_id="active-match", event_id="active-event")
    sentinel = dict(original, match_id="sentinel-match", event_id="sentinel-event")
    pipeline.ingest([active, sentinel])
    pipeline.ingest([dict(original, event_id=active["event_id"])])
    assert [e["match_id"] for e in pipeline.events()] == [sentinel["match_id"]]
    restarted = Pipeline(tmp_path)
    restarted.ingest([dict(active, event_id="retry-active")])
    assert [e["match_id"] for e in restarted.events()] == [sentinel["match_id"]]


def test_blocked_match_retry_with_an_unrelated_id_preserves_other_matches(tmp_path):
    original = next(e for e in generate(30, faults=False) if e["sport"] == "football" and e["status"] == "finished")
    pipeline = Pipeline(tmp_path)
    pipeline.ingest([original, dict(original, match_id="blocked-other")])
    active = dict(original, match_id="active-match", event_id="active-event")
    pipeline.ingest([active])
    pipeline.ingest([dict(original, event_id="unrelated-retry")])
    assert [e["match_id"] for e in pipeline.events()] == [active["match_id"]]


def test_spark_candidate_rejects_conflicts_before_commit_and_preserves_api_retry_time():
    rows = generate(30, faults=False)
    old = next(r for r in rows if r["status"] == "finished" and r["sport"] == "football")
    assert validated_new_events([old], [old, old]) == []
    with pytest.raises(ValueError, match="Conflicting"):
        validated_new_events([old], [dict(old, score_a=old["score_a"] + 1)])
    api = dict(old, provider="football-data" if old["sport"] == "football" else "pandascore")
    retry = dict(api, observed_at="2026-10-06T12:00:00Z")
    assert validated_new_events([api], [retry]) == []


def test_bounded_backfill_half_open_window_and_budgets():
    records = generate(40, faults=False)
    start = min(datetime.fromisoformat(e["observed_at"].replace("Z", "+00:00")) for e in records)
    end = start + timedelta(days=1)
    selected = bounded_window(records, start.isoformat(), end.isoformat())
    assert selected
    assert bounded_window(records, start.isoformat(timespec="microseconds").replace("+00:00", "000Z"),
                          end.isoformat()) == selected
    assert all(start <= datetime.fromisoformat(e["observed_at"].replace("Z", "+00:00")) < end for e in selected)
    with pytest.raises(ValueError, match="timezone"):
        bounded_window(records, "2025-01-01", "2025-01-02")
    with pytest.raises(ValueError, match="31 days"):
        bounded_window(records, start.isoformat(), (start + timedelta(days=32)).isoformat())
    with pytest.raises(ValueError, match="event budget"):
        bounded_window(records, start.isoformat(), end.isoformat(), max_events=1)


def test_stage_resume_skips_successful_commits_and_records_attempts(tmp_path):
    ledger = StageLedger(tmp_path)
    calls = []
    callbacks = {stage: lambda payload, stage=stage: calls.append(stage) for stage in STAGES}
    with ledger.writer():
        run = ledger.create({"events": []})
        with pytest.raises(RuntimeError, match="Injected"):
            ledger.execute(run, callbacks, fail_after="silver")
        assert ledger.pending() == run
        with pytest.raises(ValueError, match="Resume"):
            ledger.create({"events": []})
    restored = StageLedger(tmp_path)
    with restored.writer():
        restored.execute(run, callbacks)
    assert calls == list(STAGES)
    assert restored.pending() is None
    assert all(a["status"] == "succeeded" for a in restored.attempts(run))


def test_stage_transient_retries_are_bounded_and_permanent_failures_surface(tmp_path):
    ledger, calls = StageLedger(tmp_path), []
    def flaky(_):
        calls.append("bronze")
        if len(calls) == 1:
            raise TimeoutError("source transient")
    callbacks = {stage: lambda _: None for stage in STAGES}
    callbacks["bronze"] = flaky
    run = ledger.create({})
    ledger.execute(run, callbacks)
    attempts = ledger.attempts(run)
    assert [a["status"] for a in attempts if a["stage"] == "bronze"] == ["failed", "succeeded"]
    run2 = ledger.create({})
    callbacks["bronze"] = lambda _: (_ for _ in ()).throw(ValueError("invalid schema"))
    with pytest.raises(ValueError):
        ledger.execute(run2, callbacks)
    assert len(ledger.attempts(run2)) == 1


def test_stage_retries_and_following_stages_receive_the_saved_input(tmp_path, monkeypatch):
    ledger = StageLedger(tmp_path)
    run = ledger.create({"batch": {"matches": ["match-1"]}})
    monkeypatch.setattr("arena_lakehouse.operations.time.sleep", lambda _: None)
    observed = []

    def consume(payload):
        matches = payload["batch"]["matches"]
        observed.append(list(matches))
        matches.clear()
        if len(observed) == 1:
            raise TimeoutError("retry this batch")

    ledger.execute(run, dict.fromkeys(STAGES, consume))
    assert observed == [["match-1"]] * (len(STAGES) + 1)
    assert ledger.job(run)["payload"] == {"batch": {"matches": ["match-1"]}}


@pytest.mark.parametrize("raw", ['{"batch": 1, "batch": 2}', '{"rows": [{"id": 1, "id": 2}]}'])
def test_ambiguous_saved_payload_never_reaches_a_reader_or_callback(tmp_path, raw):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        db.execute("UPDATE jobs SET payload=? WHERE run_id=?", (raw, run))
    calls = []
    with pytest.raises(ValueError, match="Duplicate"):
        ledger.job(run)
    with pytest.raises(ValueError, match="Duplicate"):
        ledger.execute(run, dict.fromkeys(STAGES, calls.append))
    assert not calls
    assert ledger.attempts(run) == []
    assert ledger.pending() == run


@pytest.mark.parametrize("number", ["NaN", "Infinity", "-Infinity", "1e999", "-1e999"])
def test_nonfinite_saved_number_cannot_start_a_stage(tmp_path, number):
    ledger = StageLedger(tmp_path)
    run = ledger.create({"rows": [1.25]})
    with ledger.connect() as db:
        db.execute("UPDATE jobs SET payload=? WHERE run_id=?", ('{"rows": [' + number + ']}', run))
    calls = []
    with pytest.raises(ValueError, match="Non-finite"):
        ledger.job(run)
    with pytest.raises(ValueError, match="Non-finite"):
        ledger.execute(run, dict.fromkeys(STAGES, calls.append))
    assert not calls and not ledger.attempts(run)
    assert ledger.pending() == run


def test_stage_payload_is_checked_before_marking_the_run_started(tmp_path):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        db.execute("UPDATE jobs SET payload='{' WHERE run_id=?", (run,))
    with pytest.raises(json.JSONDecodeError):
        ledger.execute(run, dict.fromkeys(STAGES, lambda _: None))
    assert ledger.pending() == run
    assert ledger.attempts(run) == []


def test_stage_writer_lock_prevents_concurrent_mutation(tmp_path):
    ledger = StageLedger(tmp_path)
    with ledger.writer():
        with pytest.raises(RuntimeError, match="writer lock"):
            with StageLedger(tmp_path).writer():
                pass


@pytest.mark.parametrize("stage, number, status", [("silver", 1, "succeeded"), ("bronze", 2, "failed")])
def test_resume_rejects_gaps_in_stage_history(tmp_path, stage, number, status):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                   (run, stage, number, "2026-10-06T00:00:00Z", None, status, None, None))
    before = ledger.attempts(run)
    calls = []
    with pytest.raises(ValueError, match="stage history"):
        ledger.execute(run, {stage: calls.append for stage in STAGES})
    assert not calls
    assert ledger.attempts(run) == before
    assert ledger.job(run)["status"] == "pending"


@pytest.mark.parametrize("statuses, finished", [
    (["running", "succeeded"], False),
    (["unknown"], False),
    (["succeeded"], True),
])
def test_resume_rejects_impossible_transitions_before_mutation(tmp_path, statuses, finished):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        for index, status in enumerate(statuses, 1):
            db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                       (run, "bronze", index, "2026-10-06T00:00:00Z", None, status, None, None))
        if finished:
            db.execute("UPDATE jobs SET status='succeeded' WHERE run_id=?", (run,))
    before = ledger.job(run), ledger.attempts(run)
    calls = []
    with pytest.raises(ValueError, match="stage history"):
        ledger.execute(run, dict.fromkeys(STAGES, calls.append))
    assert not calls
    assert (ledger.job(run), ledger.attempts(run)) == before


def test_resume_retries_only_the_last_open_attempt(tmp_path):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        for stage, number, status in [("bronze", 1, "failed"), ("bronze", 2, "failed"),
                                      ("bronze", 3, "succeeded"), ("silver", 1, "running")]:
            db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                       (run, stage, number, "2026-10-06T00:00:00Z", None, status, None, None))
    ledger.execute(run, {stage: lambda _: None for stage in STAGES if stage != "bronze"})
    attempts = ledger.attempts(run)
    assert attempts[3]["status"] == "interrupted"
    assert (attempts[4]["stage"], attempts[4]["attempt"]) == ("silver", 2)


def test_interrupted_attempt_is_retried_after_process_restart(tmp_path):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                   (run, "bronze", 1, "2026-10-06T00:00:00Z", None, "running", None, None))
    ledger.execute(run, {stage: lambda _: None for stage in STAGES})
    assert ledger.attempts(run)[0]["status"] == "interrupted"
    assert ledger.attempts(run)[1]["attempt"] == 2


def test_demo_workspace_configuration_cannot_be_mixed(tmp_path, monkeypatch, capsys):
    from arena_lakehouse.cli import main
    root = tmp_path / "demo"
    root.mkdir()
    (root / "demo-config.json").write_text(json.dumps({"matches": 20, "seed": 42}))
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(root), "demo", "--matches", "30"])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert "another seed/match configuration" in capsys.readouterr().err


def test_cli_export_rejects_a_missing_workspace_without_creating_it(tmp_path, monkeypatch, capsys):
    workspace = tmp_path / "missing"
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace), "export"])

    with pytest.raises(SystemExit) as error:
        cli.main()

    assert error.value.code == 2
    assert "existing reference workspace" in capsys.readouterr().err
    assert not workspace.exists()


def test_cli_export_requires_successful_ingest_in_an_existing_workspace(tmp_path, monkeypatch, capsys):
    workspace = tmp_path / "existing"
    Pipeline(workspace)
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace), "export"])

    with pytest.raises(SystemExit) as error:
        cli.main()

    assert error.value.code == 2
    assert "successful ingest" in capsys.readouterr().err
    assert not (workspace / "snapshots").exists()


def test_cli_export_uses_existing_successful_ingest(tmp_path, monkeypatch, capsys):
    workspace = tmp_path / "existing"
    Pipeline(workspace).ingest(generate(20, faults=False))
    monkeypatch.setattr("sys.argv", ["arena-lakehouse", "--workspace", str(workspace), "export"])

    cli.main()

    selected = (workspace / "snapshots" / "LATEST").read_text(encoding="utf-8").strip()
    assert capsys.readouterr().out.strip() == str((workspace / "snapshots" / selected).resolve())
    assert (workspace / "snapshots" / selected / "manifest.json").is_file()


def test_collection_export_failure_does_not_advance_the_cursor(tmp_path, monkeypatch):
    from arena_lakehouse import cli

    cursor = tmp_path / "football-data-cursor.json"
    cursor.write_text("before", encoding="utf-8")
    ingested = []
    attempts = []

    class Pipeline:
        def __init__(self, path):
            assert path == tmp_path

        def ingest(self, events):
            ingested.extend(events)
            return {"accepted": int(len(ingested) == 1)}

    def collect(provider, state_path, competition, pages):
        assert provider == "football-data"
        assert state_path == cursor and cursor.read_text() == "before"
        return ["fixture event"], {"state": {"fixture": {"revision": 1}}, "returned": 1, "unsupported": 0}

    def export(pipeline, output):
        attempts.append(output)
        if len(attempts) == 1:
            raise OSError("snapshot export failed")
        return output / "published"

    monkeypatch.setattr(cli, "Pipeline", Pipeline)
    monkeypatch.setattr(cli, "collect", collect)
    monkeypatch.setattr(cli, "export_snapshot", export)
    monkeypatch.setattr("sys.argv", [
        "arena", "--workspace", str(tmp_path), "poll", "--provider", "football-data", "--cycles", "1",
    ])
    with pytest.raises(OSError, match="snapshot export failed"):
        cli.main()
    assert cursor.read_text() == "before"

    cli.main()
    assert json.loads(cursor.read_text()) == {"fixture": {"revision": 1}}
    assert attempts == [tmp_path / "snapshots"] * 2
    assert ingested == ["fixture event"] * 2


def test_latest_success_reads_one_row_and_releases_the_connection(tmp_path, monkeypatch):
    ledger = StageLedger(tmp_path)
    assert ledger.latest_success() is None
    run_id = ledger.create({"events": ["first"]})
    ledger.execute(run_id, {stage: lambda _: None for stage in STAGES})
    expected = ledger.job(run_id)
    ledger.create({"events": ["pending"]})
    opened = []
    connect = ledger.connect

    def track():
        db = connect()
        opened.append(db)
        return db

    monkeypatch.setattr(ledger, "connect", track)
    assert ledger.latest_success() == expected
    assert len(opened) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        opened[0].execute("SELECT 1")


@pytest.mark.parametrize("payload", [None, b'{"events": []}', '{"events": [1e999]}'])
def test_latest_success_rejects_corruption_without_falling_back(tmp_path, monkeypatch, payload):
    ledger = StageLedger(tmp_path)
    for event in ("first", "latest"):
        run = ledger.create({"events": [event]})
        ledger.execute(run, {stage: lambda _: None for stage in STAGES})
    ledger.create({"events": ["pending"]})
    with ledger._transaction() as db:
        db.execute("UPDATE jobs SET payload=? WHERE run_id=?", (payload, run))

    connection = ledger.connect()
    monkeypatch.setattr(ledger, "connect", lambda: connection)
    with pytest.raises(ValueError, match="saved stage payload"):
        ledger.latest_success()
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        connection.execute("SELECT 1")


def test_stage_transactions_close_connections_after_commit_and_rollback(tmp_path, monkeypatch):
    opened = []
    connect = StageLedger.connect

    def track(ledger):
        db = connect(ledger)
        opened.append(db)
        return db

    monkeypatch.setattr(StageLedger, "connect", track)
    try:
        ledger = StageLedger(tmp_path)
        run_id = ledger.create({"events": []})
        callbacks = {stage: lambda _: None for stage in STAGES}
        ledger.execute(run_id, callbacks)
        assert ledger.job(run_id)["status"] == "succeeded"
        assert len(ledger.attempts(run_id)) == len(STAGES)

        # A forced SQL failure rolls back the insert and still closes the connection.
        with pytest.raises(sqlite3.IntegrityError):
            with ledger._transaction() as db:
                db.execute(
                    "INSERT INTO jobs SELECT 'transient', created_at, status, payload, error FROM jobs WHERE run_id=?",
                    (run_id,),
                )
                db.execute("INSERT INTO jobs SELECT * FROM jobs WHERE run_id=?", (run_id,))
        assert ledger.pending() is None
        with pytest.raises(ValueError, match="Unknown run ID"):
            ledger.job("transient")
        assert opened
        for db in opened:
            with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
                db.execute("SELECT 1")
    finally:
        for db in opened:
            db.close()


def test_spark_candidate_rejects_repeated_persisted_event_ids():
    first, second = [row for row in generate(30, faults=False)
                     if row['status'] == 'finished' and row['sport'] == 'football'][:2]
    collision = dict(second, event_id=first['event_id'])
    for history in ([first, collision], [collision, first]):
        with pytest.raises(ValueError, match='Repeated event ID in persisted history'):
            validated_new_events(history, [])
    assert validated_new_events([first, second], []) == []


def test_persisted_history_rejects_repeated_revision_with_distinct_observations():
    rows = generate(30, faults=False)
    old = next(row for row in rows if row['status'] == 'finished' and row['sport'] == 'football')
    moved = datetime.fromisoformat(old['observed_at']) + timedelta(minutes=5)
    same_revision = dict(old, event_id=old['event_id'] + '-other', observed_at=moved.isoformat())
    for history in ([old, same_revision], [same_revision, old]):
        with pytest.raises(ValueError, match='Repeated match revision in persisted history'):
            validated_new_events(history, [])
    legitimate = dict(same_revision, revision=old['revision'] + 1)
    assert validated_new_events([old, legitimate], []) == []


def test_parallel_stage_creates_leave_one_unfinished_run(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    ledger = StageLedger(tmp_path)
    start = Barrier(2, timeout=5)
    preflight = Barrier(2, timeout=5)
    pending = StageLedger.pending

    def synchronized_pending(self):
        existing = pending(self)
        preflight.wait()
        return existing

    monkeypatch.setattr(StageLedger, 'pending', synchronized_pending)

    def create(value):
        start.wait()
        try:
            return StageLedger(tmp_path).create({'sample': value})
        except ValueError as error:
            assert 'Resume the unfinished run' in str(error)
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        created = [run for run in pool.map(create, (1, 2)) if run is not None]
    assert len(created) == 1
    assert pending(ledger) == created[0]


@pytest.mark.parametrize('value', [float('nan'), float('inf'), float('-inf')])
def test_stage_ledger_refuses_nonfinite_json_without_creating_a_run(tmp_path, value):
    ledger = StageLedger(tmp_path)
    with pytest.raises(ValueError, match='JSON compliant'):
        ledger.create({'nested': [value]})
    assert ledger.pending() is None
    run = ledger.create({'nested': [1.5, None]})
    assert ledger.job(run)['payload'] == {'nested': [1.5, None]}


@pytest.mark.parametrize(("command", "content", "options", "message"), [
    ("replay", "\n{bad json}\n", [], "Invalid JSON on line 2"),
    ("backfill", "", ["--from", "2025-01-01", "--to", "2025-01-02"], "must include a timezone"),
    ("backfill", "{bad json}", ["--from", "2025-01-01T00:00:00.000000001Z", "--to", "2025-01-02T00:00Z"],
     "microsecond precision"),
    ("backfill", "{bad json}", ["--from", "2025-01-01T00:00Z", "--to", "2025-01-02T00:00:00,0000001Z"],
     "microsecond precision"),
    ("backfill", "{bad json}", ["--from", "0001-01-01T00:00:00+01:00", "--to", "0001-01-02T00:00:00Z"],
     "outside the supported UTC range"),
    ("backfill", "{bad json}", ["--from", "9999-12-30T00:00:00Z", "--to", "9999-12-31T23:59:59-01:00"],
     "outside the supported UTC range"),
    ("backfill", '{"unrecognized": "synthetic"}', ["--from", "2024-12-01T00:00Z", "--to", "2025-01-01T00:00Z"],
     "does not match the event schema"),
])
def test_bad_replay_input_leaves_new_workspace_uncreated(tmp_path, monkeypatch, capsys, command, content, options, message):
    observations = tmp_path / "observations.jsonl"
    observations.write_text(content, encoding="utf-8")
    workspace = tmp_path / "new-workspace"
    args = ["arena-lakehouse", "--workspace", str(workspace), command, str(observations), *options]
    monkeypatch.setattr("sys.argv", args)
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2
    assert message in capsys.readouterr().err
    assert not workspace.exists()


@pytest.mark.parametrize("command", ["replay", "backfill"])
def test_valid_replay_input_creates_a_workspace_and_accepts_event(tmp_path, monkeypatch, capsys, command):
    source = tmp_path / "observations.jsonl"
    source.write_text(json.dumps(generate(20, faults=False)[0]), encoding="utf-8")
    workspace = tmp_path / "workspace"
    args = ["arena-lakehouse", "--workspace", str(workspace), command, str(source)]
    if command == "backfill":
        args += ["--from", "2024-12-01T00:00:00Z", "--to", "2025-01-01T00:00:00Z"]
    monkeypatch.setattr("sys.argv", args)
    cli.main()
    assert json.loads(capsys.readouterr().out)["accepted"] == 1
    assert len(Pipeline(workspace).events()) == 1


def test_backfill_stops_requesting_rows_on_the_first_over_budget_observation():
    records = generate(20, faults=False)
    start = min(datetime.fromisoformat(event["observed_at"]) for event in records)
    representative = next(event for event in records if datetime.fromisoformat(event["observed_at"]) == start)

    def inputs():
        yield representative
        yield representative
        pytest.fail("the selector requested a third record after exceeding the event budget")

    with pytest.raises(ValueError, match="event budget"):
        bounded_window(inputs(), start.isoformat(), (start + timedelta(days=1)).isoformat(), max_events=1)
    assert bounded_window([representative], start.isoformat(), (start + timedelta(days=1)).isoformat(),
                          max_events=1) == [representative]
    for invalid in (True, 1.5):
        with pytest.raises(ValueError, match="max_events"):
            bounded_window([], start.isoformat(), (start + timedelta(days=1)).isoformat(), max_events=invalid)


def test_backfill_budget_precedes_unread_tail_and_workspace_creation(tmp_path, monkeypatch, capsys):
    record = generate(20, faults=False)[0]
    start = datetime.fromisoformat(record["observed_at"])
    source = tmp_path / "observations.jsonl"
    source.write_text(json.dumps(record) + "\n" + json.dumps(record) + "\n{bad json}\n", encoding="utf-8")
    workspace = tmp_path / "workspace"
    monkeypatch.setattr("sys.argv", [
        "arena-lakehouse", "--workspace", str(workspace), "backfill", str(source),
        "--from", start.isoformat(), "--to", (start + timedelta(days=1)).isoformat(), "--max-events", "1",
    ])
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2
    assert "exceeds its event budget" in capsys.readouterr().err
    assert not workspace.exists()


def test_replay_quarantines_an_invalid_event_after_parsing_jsonl(tmp_path, monkeypatch, capsys):
    source = tmp_path / "synthetic.jsonl"
    source.write_text('{"unknown":"fixture"}\n', encoding="utf-8")
    workspace = tmp_path / "workspace"
    monkeypatch.setattr("sys.argv", [
        "arena-lakehouse", "--workspace", str(workspace), "replay", str(source),
    ])
    cli.main()
    counts = json.loads(capsys.readouterr().out)
    assert counts["accepted"] == 0 and counts["quarantined"] == 1
    assert Pipeline(workspace).events() == []


@pytest.mark.parametrize('value', [1730000000, 1730000000.5, '1730000000'])
def test_event_clocks_require_explicit_datetimes(value):
    row = next(item for item in generate(30, faults=False) if item['status'] == 'scheduled')
    with pytest.raises(ValueError, match='ISO 8601 or a datetime'):
        MatchEvent.model_validate(dict(row, observed_at=value))
    clock = datetime.fromisoformat(row['observed_at'])
    assert MatchEvent.model_validate(dict(row, observed_at=clock)).row() == row


@pytest.mark.parametrize("status", [None, "bogus"])
def test_invalid_job_status_blocks_execution_and_new_batches(tmp_path, status):
    ledger = StageLedger(tmp_path)
    run = ledger.create({})
    with ledger.connect() as db:
        db.execute("UPDATE jobs SET status=? WHERE run_id=?", (status, run))
    assert ledger.pending() == run
    with pytest.raises(ValueError, match="unfinished"):
        ledger.create({})
    calls = []
    with pytest.raises(ValueError, match="job status"):
        ledger.execute(run, dict.fromkeys(STAGES, calls.append))
    assert not calls and not ledger.attempts(run)
    assert ledger.job(run)["status"] == status


def test_stage_configuration_errors_leave_the_new_run_untouched(tmp_path):
    ledger = StageLedger(tmp_path)
    run = ledger.create({"sample": 1})
    seen = []
    callbacks = {stage: lambda payload, stage=stage: seen.append(stage) for stage in STAGES}

    for invalid in (True, 1.5):
        with pytest.raises(ValueError, match="Stage retries"):
            ledger.execute(run, callbacks, max_attempts=invalid)
        assert ledger.job(run)["status"] == "pending"
        assert ledger.attempts(run) == []
        assert seen == []

    with pytest.raises(ValueError, match=STAGES[-1]):
        ledger.execute(run, {stage: callbacks[stage] for stage in STAGES[:-1]})
    assert ledger.job(run)["status"] == "pending"
    assert ledger.attempts(run) == []
    assert seen == []

    assert ledger.execute(run, callbacks)["status"] == "succeeded"
    assert seen == list(STAGES)
