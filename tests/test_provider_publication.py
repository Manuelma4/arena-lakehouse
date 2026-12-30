"""Synthetic provider publications; no provider, model, or Spark execution."""

import copy
import json
import sys
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import arena_lakehouse.live as live
import arena_lakehouse.provider_publication as publication
from arena_lakehouse.calendar import publish_calendar, validate_calendar
from arena_lakehouse.live import LiveConfig, LiveWorker
from arena_lakehouse.snapshot import export_snapshot

NOW = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
RESOLVED = dict(id=201, name="Example fixture", status="not_started", begin_at="2026-10-07T18:00:00Z",
                tournament={"name": "Example tournament"}, number_of_games=3,
                opponents=[{"opponent": {"id": 1, "name": "Team One"}},
                           {"opponent": {"id": 2, "name": "Team Two"}}], results=[])
UNRESOLVED = dict(id=201, name="Example pending fixture", status="not_started", begin_at=None,
                  tournament=None, opponents=[], results=[])


class Clock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value

    def advance(self):
        self.value += timedelta(seconds=60)


@pytest.fixture(autouse=True)
def synthetic_credentials(monkeypatch):
    monkeypatch.setenv("PANDASCORE_TOKEN", "synthetic-unit-test")
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "synthetic-unit-test")
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _seconds: None)


def panda_client(rows, requests):
    def respond(request):
        phase = request.url.path.rsplit("/", 1)[-1]
        requests.append(phase)
        return httpx.Response(200, json=rows if phase == "upcoming" else [])
    return httpx.Client(transport=httpx.MockTransport(respond))


def selection(worker, clock):
    return publication.current_publication(worker.root, now=clock())


@pytest.mark.parametrize("clock", [
    "2026-10-06T12:00:00.0000001Z", "2026-10-06T12:00:00-00:00:00.000001", "0001-01-01T00:00:00+01:00",
])
def test_publication_clock_never_discards_precision_or_overflows(clock):
    with pytest.raises(ValueError):
        publication.stamp(clock)


def test_config_rejects_scope_codes_that_cannot_be_published():
    with pytest.raises(ValueError, match="uppercase"):
        LiveConfig("football-data", competition="pl")
    with pytest.raises(ValueError, match="competition codes"):
        LiveConfig("football-data", competitions=("PL", "pd"))


@pytest.mark.parametrize("rows", [[], [UNRESOLVED]])
def test_complete_empty_or_unresolved_panda_poll_selects_valid_calendar(tmp_path, rows):
    clock, requests = Clock(), []
    with panda_client(rows, requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        status = worker.poll_once()
    selected = selection(worker, clock)
    assert status["status"] == "empty" and selected["poll_id"] == 1
    assert selected["canonical"] is None and selected["calendar"] is not None
    assert requests == ["past", "upcoming", "running"]
    package = worker.root / "calendars" / selected["calendar"]["basename"]
    calendar = validate_calendar(package)
    assert calendar["quality"]["source_records"] == len(rows)
    assert len(calendar["sources"]) == 3
    assert not (worker.snapshots / "LATEST").exists()
    assert (package.parent / "CALENDAR_LATEST").read_text().strip() == package.name
    unsigned = {key: value for key, value in selected.items() if key != "fingerprint"}
    assert selected["fingerprint"] == publication.sha256(publication.canonical(unsigned))
    if rows:
        row = calendar["announcements"][0]
        assert row["canonical_match_id"] is row["start_time"] is row["team_a"] is row["team_b"] is None


def test_same_identity_nullable_announcement_retains_valid_historic_canonical(tmp_path):
    clock, rows, requests = Clock(), [copy.deepcopy(RESOLVED)], []
    with panda_client(rows, requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        first = selection(worker, clock)
        observations = worker.pipeline.events()
        rows[:] = [copy.deepcopy(UNRESOLVED)]
        clock.advance()
        assert worker.poll_once()["status"] == "ready"
        second = selection(worker, clock)
    assert second["poll_id"] == 2 and second["canonical"] == first["canonical"]
    assert second["calendar"] != first["calendar"] and worker.pipeline.events() == observations
    calendar = validate_calendar(worker.root / "calendars" / second["calendar"]["basename"])
    row = calendar["announcements"][0]
    assert row["canonical_match_id"] == "pandascore:201"
    assert row["start_time"] is row["team_a"] is row["team_b"] is None
    assert publication.validate_publication(worker.root, second, now=clock()) == second


def test_partial_panda_phase_never_replaces_last_good_pair_or_cursors(tmp_path):
    clock, requests, fail = Clock(), [], [False]
    def respond(request):
        phase = request.url.path.rsplit("/", 1)[-1]
        requests.append(phase)
        return httpx.Response(403) if fail[0] and phase == "upcoming" else httpx.Response(200, json=[])
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        first = worker.poll_once()
        selector_bytes = (worker.snapshots / publication.SELECTOR).read_bytes()
        cursor_bytes = worker.cursor.read_bytes()
        calendar_pointer = (worker.root / "calendars" / "CALENDAR_LATEST").read_bytes()
        fail[0] = True
        clock.advance()
        failed = worker.poll_once()
    assert failed["last_error_code"] == "authentication_denied"
    assert failed["last_success_at"] == first["last_success_at"]
    assert (worker.snapshots / publication.SELECTOR).read_bytes() == selector_bytes
    assert worker.cursor.read_bytes() == cursor_bytes
    assert (worker.root / "calendars" / "CALENDAR_LATEST").read_bytes() == calendar_pointer
    assert requests == ["past", "upcoming", "running", "past", "upcoming"]
    assert worker.ledger.prepared() is None


def crash_after(original):
    def wrapped(*args, **kwargs):
        original(*args, **kwargs)
        raise KeyboardInterrupt("synthetic crash boundary")
    return wrapped


@pytest.mark.parametrize("boundary", ["prepared", "before_cursor", "after_cursor", "selection_persisted",
                                      "before_selector", "after_selector", "ledger", "legacy", "status", "ack"])
def test_restart_finishes_same_prepared_poll_without_requests_or_reselection(tmp_path, monkeypatch, boundary):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            if boundary == "prepared":
                patch.setattr(worker.ledger, "prepare", crash_after(worker.ledger.prepare))
            elif boundary in {"before_cursor", "after_cursor"}:
                original = live.commit_state
                if boundary == "after_cursor":
                    patch.setattr(live, "commit_state", crash_after(original))
                else:
                    patch.setattr(live, "commit_state", lambda *_args: (_ for _ in ()).throw(KeyboardInterrupt()))
            elif boundary == "selection_persisted":
                patch.setattr(worker.ledger, "update_selection", crash_after(worker.ledger.update_selection))
            elif boundary in {"before_selector", "after_selector"}:
                original = publication.atomic_json
                def interrupt_selector(path, value):
                    if path.name == publication.SELECTOR and boundary == "before_selector":
                        raise KeyboardInterrupt()
                    original(path, value)
                    if path.name == publication.SELECTOR:
                        raise KeyboardInterrupt()
                patch.setattr(publication, "atomic_json", interrupt_selector)
            elif boundary == "ledger":
                patch.setattr(worker.ledger, "complete_publication", crash_after(worker.ledger.complete_publication))
            elif boundary == "legacy":
                patch.setattr(worker, "_legacy_pointers", crash_after(worker._legacy_pointers))
            elif boundary == "status":
                original = worker._publish_status
                def interrupt_final_status(now):
                    result = original(now)
                    if worker.ledger.summary()["last"]["status"] == "succeeded":
                        raise KeyboardInterrupt()
                    return result
                patch.setattr(worker, "_publish_status", interrupt_final_status)
            else:
                patch.setattr(worker.ledger, "acknowledge_publication", lambda *_args: (_ for _ in ()).throw(KeyboardInterrupt()))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        pending = worker.ledger.prepared()
        intended = copy.deepcopy(pending["intent"]["candidate"])
        before = selection(worker, clock)
        observations = worker.pipeline.events()
        assert pending["poll_id"] == 1 and requests == ["past", "upcoming", "running"]
        if before is None:
            assert not (worker.root / "calendars" / "CALENDAR_LATEST").exists()
        clock.advance()
        restarted = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        recovered = restarted.poll_once()
        after = selection(restarted, clock)
    assert recovered["status"] == "empty" and recovered["poll_counts"]["attempted"] == 1
    assert recovered["last_poll"] == dict(source_rows=1, changed_rows=0, unsupported_rows=1, requests=3)
    assert requests == ["past", "upcoming", "running"]
    assert after["poll_id"] == restarted.ledger.summary()["last"]["id"] == 1
    assert all(after[key] == value for key, value in intended.items())
    assert restarted.pipeline.events() == observations and restarted.ledger.prepared() is None
    if before is not None:
        assert after == before
    else:
        assert after["selected_at"] == publication.stamp(clock())
        assert after["selected_at"] > after["collected_at"]


def test_interruption_before_intent_is_a_new_collection_attempt(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "prepare", lambda *_args: (_ for _ in ()).throw(KeyboardInterrupt()))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        assert worker.ledger.prepared() is None and selection(worker, clock) is None
        assert not worker.cursor.exists() and not (worker.root / "calendars" / "CALENDAR_LATEST").exists()
        clock.advance()
        recovered = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        status = recovered.poll_once()
    assert selection(recovered, clock)["poll_id"] == 2
    assert status["poll_counts"]["interrupted"] == status["poll_counts"]["succeeded"] == 1
    assert requests == ["past", "upcoming", "running"] * 2


def test_selected_poll_is_not_downgraded_after_status_write_failure(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        original, failures = worker._publish_status, []
        def fail_once(now):
            if worker.ledger.summary()["last"]["status"] == "succeeded" and not failures:
                failures.append(True)
                raise OSError("synthetic status failure")
            return original(now)
        monkeypatch.setattr(worker, "_publish_status", fail_once)
        assert worker.poll_once()["status"] == "empty"
        before = selection(worker, clock)
        clock.advance()
        assert worker.poll_once()["status"] == "empty"
    assert selection(worker, clock) == before and worker.ledger.prepared() is None
    assert requests == ["past", "upcoming", "running"]


def test_selected_but_unacknowledged_tamper_is_degraded_and_never_recollected(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "acknowledge_publication", lambda *_args: (_ for _ in ()).throw(KeyboardInterrupt()))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        assert worker.ledger.summary()["last"]["status"] == "succeeded"
        pending = worker.ledger.prepared()["intent"]
        archive = worker.root / pending["archives"][0]["path"]
        archive.write_bytes(archive.read_bytes() + b" ")
        clock.advance()
        status = worker.poll_once()
    assert status["status"] == "degraded" and status["last_error_code"] == "publication_failed"
    assert worker.ledger.prepared() is not None and requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("tamper", ["archive", "intent", "manifest", "linked_manifest"])
def test_recovery_rejects_tampered_exact_evidence_without_new_requests(tmp_path, monkeypatch, tamper):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "prepare", crash_after(worker.ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        pending = worker.ledger.prepared()["intent"]
        package = worker.root / "calendars" / pending["candidate"]["calendar"]["basename"]
        if tamper == "archive":
            archive = worker.root / pending["archives"][0]["path"]
            archive.write_bytes(archive.read_bytes() + b" ")
        elif tamper == "intent":
            with worker.ledger.connect() as db:
                db.execute("UPDATE publication_intents SET payload=payload || ' '")
                db.commit()
        elif tamper == "manifest":
            (package / "manifest.json").write_bytes((package / "manifest.json").read_bytes() + b" ")
        else:
            target = package / "manifest.json"
            outside = tmp_path / "outside.json"
            outside.write_bytes(target.read_bytes())
            target.unlink()
            try:
                target.symlink_to(outside)
            except OSError:
                pytest.skip("Creating symlinks requires local Windows privilege")
        clock.advance()
        failed = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock).poll_once()
    assert failed["last_error_code"] == "publication_failed" and failed["status"] == "degraded"
    assert requests == ["past", "upcoming", "running"] and not worker.cursor.exists()
    assert not (worker.snapshots / publication.SELECTOR).exists()


def test_calendar_link_requires_selected_canonical_identity(tmp_path):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        worker.poll_once()
    current = selection(worker, clock)
    with worker.ledger.connect() as db:
        body = db.execute("SELECT payload FROM publication_intents").fetchone()[0]
    intent = json.loads(body)
    paths = [worker.root / row["path"] for row in intent["archives"]]
    manifest = publish_calendar(paths, worker.root / "calendars", archive_root=worker.root / "provider_raw",
                                canonical_match_ids=["pandascore:201"], generated_at=clock(), select_latest=False)
    path = worker.root / "calendars" / f"calendar-{manifest['dataset_version']}"
    candidate = {key: current[key] for key in publication.Candidate.model_fields}
    candidate["calendar"] = publication.describe_calendar(path, now=clock())
    with pytest.raises(publication.PublicationError, match="canonical identity"):
        publication.validate_candidate(worker.root, candidate, now=clock())


def test_standalone_calendar_selection_default_is_preserved(tmp_path):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        worker.poll_once()
    with worker.ledger.connect() as db:
        intent = json.loads(db.execute("SELECT payload FROM publication_intents").fetchone()[0])
    paths = [worker.root / row["path"] for row in intent["archives"]]
    output = tmp_path / "standalone"
    manifest = publish_calendar(paths, output, archive_root=worker.root / "provider_raw", generated_at=clock())
    assert (output / "CALENDAR_LATEST").read_text().strip() == f"calendar-{manifest['dataset_version']}"


def test_selector_rejects_fingerprint_clock_scope_and_descriptor_mutations(tmp_path):
    clock, requests = Clock(), []
    with panda_client([], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        worker.poll_once()
    selected = selection(worker, clock)
    mutations = []
    changed = copy.deepcopy(selected)
    changed["fingerprint"] = "0" * 64
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["poll_id"] = True
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["selected_at"] = "2026-10-06T11:59:59.000000Z"
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["source_scope"]["pages"] = 2
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["calendar"]["manifest_sha256"] = "0" * 64
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["calendar"]["basename"] = "../calendar-0123456789abcdef"
    mutations.append(changed)
    changed = copy.deepcopy(selected)
    changed["unknown"] = None
    mutations.append(changed)
    for changed in mutations:
        if changed["fingerprint"] != "0" * 64:
            changed["fingerprint"] = publication.sha256(publication.canonical(
                {key: value for key, value in changed.items() if key != "fingerprint"}))
        with pytest.raises(publication.PublicationError):
            publication.validate_publication(worker.root, changed, now=clock())
    assert selection(worker, clock) == selected


def test_standalone_snapshot_default_and_candidate_selection(tmp_path):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
    output = tmp_path / "standalone-snapshots"
    candidate = export_snapshot(worker.pipeline, output, with_predictions=False, select_latest=False, generated_at=clock())
    assert candidate.is_dir() and not (output / "LATEST").exists()
    selected = export_snapshot(worker.pipeline, output, with_predictions=False, generated_at=clock())
    assert (output / "LATEST").read_text().strip() == selected.name


def test_backdated_recovery_preserves_the_prepared_intent(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "prepare", crash_after(ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        pending, before = ledger.prepared(), ledger.summary()
        earlier = "2026-10-06T11:59:59.999999Z"
        with pytest.raises(live.LiveFailure, match="clock_regression"):
            ledger.complete_publication(pending["poll_id"], earlier, pending["intent"])
        with pytest.raises(live.LiveFailure, match="clock_regression"):
            ledger.recovery_failure(earlier, "publication_failed")
        assert ledger.prepared() == pending and ledger.summary() == before
        clock.advance()
        assert worker.poll_once()["status"] == "empty"
        assert requests == ["past", "upcoming", "running"]


def test_clock_reversal_after_selection_cannot_confirm_early_success(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        commit = live.commit_selection

        def reverse_clock(*args, **kwargs):
            clock.advance()
            selected = commit(*args, **kwargs)
            clock.value -= timedelta(seconds=1)
            return selected

        with monkeypatch.context() as patch:
            patch.setattr(live, "commit_selection", reverse_clock)
            status = worker.poll_once()
        assert status["status"] == "degraded"
        assert status["last_error_code"] == "clock_regression"
        assert status["last_success_at"] is None
        pending = worker.ledger.prepared()
        assert pending is not None
        # Restart before the clock catches up. The same selection is still pending.
        pointer = worker.snapshots / "CURRENT_PUBLICATION.json"
        original = pointer.read_bytes()
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        retry = worker.poll_once()
        assert retry["last_error_code"] == "clock_regression"
        assert retry["poll_counts"]["attempted"] == 1 and retry["last_success_at"] is None
        assert worker.ledger.prepared() == pending and pointer.read_bytes() == original
        clock.advance()
        selected = selection(worker, clock)
        assert selected == pending["intent"]["selection"]
        recovered = worker.poll_once()
        assert recovered["status"] == "empty"
        assert recovered["last_success_at"] >= selected["selected_at"]
        assert selection(worker, clock) == selected and worker.ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("before_request", [False, True])
def test_recovery_keeps_prior_success_until_confirmation(tmp_path, monkeypatch, before_request):
    clock, requests, rows = Clock(), [], [copy.deepcopy(RESOLVED)]
    config = LiveConfig("pandascore")
    with panda_client(rows, requests) as client:
        worker = LiveWorker(tmp_path, config, client=client, clock=clock)
        previous = worker.poll_once()
        assert previous["status"] == "ready"
        first = selection(worker, clock)
        rows[:] = [copy.deepcopy(UNRESOLVED)]
        clock.advance()
        commit = live.commit_selection

        def reverse_clock(*args, **kwargs):
            if not before_request:
                clock.advance()
            selected = commit(*args, **kwargs)
            clock.value -= timedelta(seconds=1)
            return selected

        with monkeypatch.context() as patch:
            patch.setattr(live, "commit_selection", reverse_clock)
            if before_request:
                with pytest.raises(live.LiveFailure, match="clock_regression"):
                    worker.poll_once()
            else:
                assert worker.poll_once()["last_error_code"] == "clock_regression"
        pending = worker.ledger.prepared()["intent"]["selection"]
        assert pending["canonical"] == first["canonical"] and pending["calendar"] != first["calendar"]
        worker = LiveWorker(tmp_path, config, client=client, clock=clock)
        status_path = worker.snapshots / "LIVE_STATUS.json"
        status = json.loads(status_path.read_bytes())
        for field in ("last_success_at", "last_change_at", "latest_snapshot"):
            assert status[field] == previous[field]
        if before_request:
            # Even recording failure would predate the most recent request.
            assert status["status"] == "polling"
            with pytest.raises(live.LiveFailure, match="clock_regression"):
                worker.poll_once()
        else:
            assert status["status"] == "degraded"
            assert worker.poll_once()["last_error_code"] == "clock_regression"
        assert json.loads(status_path.read_bytes()) == status

        clock.value += timedelta(seconds=1)
        assert live._utc(clock()) == pending["selected_at"]
        with monkeypatch.context() as patch:
            patch.setattr(worker, "_legacy_pointers", crash_after(worker._legacy_pointers))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        assert worker.ledger.summary()["last"]["finished_at"] == pending["selected_at"]
        clock.advance()
        worker = LiveWorker(tmp_path, config, client=client, clock=clock)
        recovered = worker.poll_once()
        assert recovered["status"] == "ready" and recovered["poll_counts"]["attempted"] == 2
        assert recovered["last_success_at"] == pending["selected_at"]
        assert selection(worker, clock) == pending and worker.ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"] * 2


def test_calendar_only_recovery_cannot_claim_a_snapshot_change(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "prepare", crash_after(worker.ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = worker.ledger.prepared()
        intent = row["intent"]
        assert intent["candidate"]["canonical"] is None
        altered = dict(intent, metrics=dict(intent["metrics"], snapshot_changed=True))
        with pytest.raises(publication.PublicationError, match="prepared evidence"):
            worker.ledger.update_selection(row["poll_id"], altered)
        assert worker.ledger.prepared() == row

        # A previously written intent can have a valid checksum but impossible metrics.
        def restore(value):
            body = publication.canonical(value)
            with worker.ledger.connect() as db:
                db.execute("UPDATE publication_intents SET payload=?,payload_sha256=? WHERE poll_id=?",
                           (body.decode(), publication.sha256(body), row["poll_id"]))

        restore(altered)
        clock.advance()
        failed = worker.poll_once()
        assert failed["last_error_code"] == "publication_failed"
        assert not worker.cursor.exists() and selection(worker, clock) is None
        assert worker.ledger.summary()["last_change_at"] is None

        restore(intent)
        clock.advance()
        recovered = worker.poll_once()
        assert recovered["status"] == "empty" and recovered["last_change_at"] is None
        assert requests == ["past", "upcoming", "running"]


def test_selection_retry_must_keep_the_prepared_candidate(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "update_selection", crash_after(worker.ledger.update_selection))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = worker.ledger.prepared()
        intent = row["intent"]
        candidate = intent["candidate"]
        clock.advance()
        other = publication.make_selection(dict(candidate, poll_id=row["poll_id"] + 1), selected_at=clock())
        stale = dict(intent["selection"], selected_at=publication.stamp(clock()))
        for invalid in (other, None, stale):
            with pytest.raises(publication.PublicationError, match="selection"):
                worker.ledger.update_selection(row["poll_id"], dict(intent, selection=invalid))
            assert worker.ledger.prepared() == row
        assert worker.poll_once()["status"] == "empty"
        assert selection(worker, clock) == publication.make_selection(candidate, selected_at=clock())
        assert requests == ["past", "upcoming", "running"]


def test_early_acknowledgement_cannot_discard_recoverable_work(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "prepare", crash_after(worker.ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = worker.ledger.prepared()
        with pytest.raises(publication.PublicationError, match="successful poll"):
            worker.ledger.acknowledge_publication(row["poll_id"])
        assert worker.ledger.prepared() == row
        clock.advance()
        assert worker.poll_once()["status"] == "empty"
        assert requests == ["past", "upcoming", "running"]
        # Retrying the acknowledgement after success is harmless.
        worker.ledger.acknowledge_publication(row["poll_id"])
        assert worker.ledger.prepared() is None


def test_completion_cannot_replace_prepared_metrics_or_reopen_an_acknowledged_poll(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row, before = ledger.prepared(), ledger.summary()
        intent = row["intent"]
        metrics = intent["metrics"]
        changed = dict(intent, metrics=dict(metrics, source_rows=metrics["source_rows"] + 1))
        clock.advance()
        with pytest.raises(publication.PublicationError, match="prepared"):
            ledger.complete_publication(row["poll_id"], publication.stamp(clock()), changed)
        assert ledger.summary() == before and ledger.prepared() == row
        assert worker.poll_once()["status"] == "empty"
        assert requests == ["past", "upcoming", "running"]
        completed = ledger.summary()
        with pytest.raises(publication.PublicationError, match="prepared"):
            ledger.complete_publication(row["poll_id"], publication.stamp(clock()), intent)
        assert ledger.summary() == completed and ledger.prepared() is None


def test_generic_success_cannot_bypass_prepared_publication(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "prepare", crash_after(ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = ledger.prepared()
        assert row["intent"]["selection"] is None
        clock.advance()
        with pytest.raises(publication.PublicationError, match="prepared"):
            ledger.finish(row["poll_id"], publication.stamp(clock()), "succeeded")
        with pytest.raises(publication.PublicationError, match="successful poll"):
            ledger.acknowledge_publication(row["poll_id"])
        assert ledger.prepared() == row
        assert worker.poll_once()["status"] == "empty"
        assert requests == ["past", "upcoming", "running"]

        # Reversing the calls must not attach new work to a finished poll.
        other = live.LiveLedger(tmp_path / "other.db", worker.config)
        stamp = publication.stamp(clock())
        poll_id = other.begin(stamp)
        other.finish(poll_id, stamp, "succeeded")
        with pytest.raises(publication.PublicationError, match="active poll"):
            other.prepare(poll_id, row["intent"])
        assert other.prepared() is None


def test_completed_poll_keeps_its_original_selection_until_acknowledged(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row, completed = ledger.prepared(), ledger.summary()
        intent = row["intent"]
        clock.advance()
        later = publication.make_selection(intent["candidate"], selected_at=clock())
        with pytest.raises(publication.PublicationError, match="completed"):
            ledger.update_selection(row["poll_id"], dict(intent, selection=later))
        ledger.update_selection(row["poll_id"], intent)
        assert ledger.prepared() == row
        assert worker.poll_once()["status"] == "empty"
        assert ledger.summary() == completed
        assert selection(worker, clock) == intent["selection"]
        assert requests == ["past", "upcoming", "running"]


def test_completion_retry_skips_identical_writes_but_restores_changed_metrics(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row, completed = ledger.prepared(), ledger.summary()
        with ledger.connect() as db:
            db.execute("CREATE TABLE writes (poll_id INTEGER)")
            db.execute("CREATE TRIGGER count_writes AFTER UPDATE ON polls BEGIN "
                       "INSERT INTO writes VALUES (NEW.id); END")
        clock.advance()
        ledger.complete_publication(row["poll_id"], publication.stamp(clock()), row["intent"])
        assert ledger.summary() == completed and ledger.prepared() == row
        with ledger.connect() as db:
            assert db.execute("SELECT COUNT(*) FROM writes").fetchone()[0] == 0
            db.execute("UPDATE polls SET source_rows=source_rows+1 WHERE id=?", (row["poll_id"],))
        assert worker.poll_once()["status"] == "empty"
        assert ledger.summary() == completed and ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


def test_prepare_rejects_foreign_or_preselected_evidence(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        intent = ledger.prepared()["intent"]
        assert worker.poll_once()["status"] == "empty"
        now = publication.stamp(clock())
        second = ledger.begin(now)
        fresh = live.LiveLedger(tmp_path / "fresh.db", worker.config)
        first = fresh.begin(now)
        foreign = live.LiveLedger(tmp_path / "football.db", LiveConfig("football-data"))
        other = foreign.begin(now)
        unselected = dict(intent, selection=None)
        for target, poll, payload in ((ledger, second, intent), (ledger, second, unselected),
                                      (fresh, first, intent), (foreign, other, unselected)):
            with pytest.raises(publication.PublicationError):
                target.prepare(poll, payload)
            assert target.prepared() is None
        fresh.prepare(first, unselected)
        assert fresh.prepared()["intent"] == unselected
        assert requests == ["past", "upcoming", "running"]


def test_canonical_retry_repairs_metrics_but_never_invents_a_finish_time(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row, completed = ledger.prepared(), ledger.summary()
        assert completed["success"]["snapshot"] and completed["success"]["snapshot_changed"] == 1
        clock.advance()
        now = publication.stamp(clock())
        with ledger.connect() as db:
            db.execute("UPDATE polls SET snapshot=NULL, snapshot_changed=0 WHERE id=?", (row["poll_id"],))
        ledger.complete_publication(row["poll_id"], now, row["intent"])
        assert ledger.summary() == completed
        with ledger.connect() as db:
            db.execute("UPDATE polls SET finished_at=NULL WHERE id=?", (row["poll_id"],))
        with pytest.raises(publication.PublicationError, match="finish time"):
            ledger.complete_publication(row["poll_id"], now, row["intent"])
        with pytest.raises(publication.PublicationError, match="successful poll"):
            ledger.acknowledge_publication(row["poll_id"])
        assert ledger.prepared() == row
        assert ledger.summary()["success"]["finished_at"] is None
        with ledger.connect() as db:
            db.execute("UPDATE polls SET finished_at=? WHERE id=?",
                       (completed["success"]["finished_at"], row["poll_id"]))
        assert worker.poll_once()["status"] == "ready"
        assert ledger.summary() == completed and ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


def test_prepared_poll_cannot_reserve_more_provider_requests(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "prepare", crash_after(ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = ledger.prepared()
        now = publication.stamp(clock())
        budget = ledger.budget(now)
        assert budget["used"] == 3 and budget["remaining"] > 0
        with pytest.raises(ValueError, match="active poll"):
            ledger.reserve(row["poll_id"], now)
        assert ledger.budget(now) == budget and ledger.prepared() == row
        clock.advance()
        assert worker.poll_once()["last_poll"]["requests"] == 3
        assert requests == ["past", "upcoming", "running"]
        now = publication.stamp(clock())
        assert ledger.reserve(ledger.begin(now), now) > 0


@pytest.mark.parametrize("legacy", [False, True])
def test_retry_retains_completion_time_after_temporary_archive_damage(tmp_path, monkeypatch, legacy):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            patch.setattr(worker.ledger, "complete_publication", crash_after(worker.ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        outcome = worker.ledger.summary()
        row = worker.ledger.prepared()
        if legacy:
            with worker.ledger.connect() as db:
                db.execute("DROP TABLE pending_completions")
            worker = LiveWorker(tmp_path, worker.config, client=client, clock=clock)
        archive = worker.root / row["intent"]["archives"][0]["path"]
        original = archive.read_bytes()
        archive.write_bytes(original + b" ")
        clock.advance()
        assert worker.poll_once()["status"] == "degraded"
        archive.write_bytes(original)
        clock.value -= timedelta(seconds=30)
        with pytest.raises(live.LiveFailure, match="clock_regression"):
            worker.poll_once()
        assert worker.ledger.prepared() == row
        clock.value += timedelta(seconds=30)
        intent = row["intent"]
        later = publication.make_selection(intent["candidate"], selected_at=clock())
        with pytest.raises(publication.PublicationError, match="completed"):
            worker.ledger.update_selection(row["poll_id"], dict(intent, selection=later))
        worker.ledger.update_selection(row["poll_id"], intent)
        assert worker.ledger.prepared() == row
        clock.advance()
        assert worker.poll_once()["status"] == "ready"
        assert worker.ledger.summary() == outcome
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("legacy", [False, True])
def test_retry_can_detect_a_plausible_but_changed_poll_finish(tmp_path, monkeypatch, legacy):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        completed = ledger.summary()
        poll_id = ledger.prepared()["poll_id"]
        clock.advance()
        with ledger.connect() as db:
            if legacy:
                db.execute("DROP TABLE pending_completions")
            else:
                db.execute("UPDATE polls SET finished_at=? WHERE id=?", (publication.stamp(clock()), poll_id))
        clock.advance()
        if not legacy:
            with pytest.raises(publication.PublicationError):
                ledger.acknowledge_publication(poll_id)
        restarted = LiveWorker(tmp_path, worker.config, client=client, clock=clock)
        assert restarted.poll_once()["last_success_at"] == completed["success"]["finished_at"]
        assert restarted.ledger.summary() == completed
        assert restarted.ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]
        with restarted.ledger.connect() as db:
            assert db.execute("SELECT COUNT(*) FROM pending_completions").fetchone()[0] == 0


def test_late_request_result_cannot_change_a_prepared_poll(tmp_path, monkeypatch):
    clock, requests = Clock(), []
    with panda_client([UNRESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        deferred = []
        record = ledger.request_result

        def delay_first(request_id, **result):
            if not deferred:
                deferred.append(request_id)
            else:
                record(request_id, **result)

        with monkeypatch.context() as patch:
            patch.setattr(ledger, "request_result", delay_first)
            patch.setattr(ledger, "prepare", crash_after(ledger.prepare))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = ledger.prepared()
        now = publication.stamp(clock())
        budget = ledger.budget(now)
        with pytest.raises(ValueError, match="active poll"):
            ledger.request_result(deferred[0], status_code=429, error="provider_rate_limited")
        with ledger.connect() as db:
            results = db.execute("SELECT status_code, error_code FROM requests ORDER BY id")
            assert list(map(tuple, results)) == [(None, None), (200, None), (200, None)]
        assert ledger.prepared() == row and ledger.budget(now) == budget
        clock.advance()
        assert worker.poll_once()["last_poll"]["requests"] == 3
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize(("field", "value"), [
    ("source_rows", 99), ("changed_rows", 99), ("unsupported_rows", 99),
    ("snapshot", None), ("snapshot_changed", 0), ("error_code", "publication_failed"),
])
def test_acknowledgement_keeps_a_changed_outcome_recoverable(tmp_path, monkeypatch, field, value):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row, completed = ledger.prepared(), ledger.summary()
        with ledger.connect() as db:
            db.execute(f"UPDATE polls SET {field}=? WHERE id=?", (value, row["poll_id"]))
        with pytest.raises(publication.PublicationError):
            ledger.acknowledge_publication(row["poll_id"])
        assert ledger.prepared() == row
        clock.advance()
        assert worker.poll_once()["status"] == "ready"
        assert ledger.summary() == completed and ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("damage", ["payload || ' '", "CAST(payload AS BLOB)", "CAST(x'80' AS TEXT)"])
def test_changed_payload_blocks_acknowledgement_until_restored(tmp_path, monkeypatch, damage):
    requests = []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=Clock())
        ledger = worker.ledger
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        row = ledger.prepared()
        with ledger.connect() as db:
            original = db.execute("SELECT payload FROM publication_intents").fetchone()[0]
            db.execute(f"UPDATE publication_intents SET payload={damage}")
        with pytest.raises(publication.PublicationError):
            ledger.acknowledge_publication(row["poll_id"])
        with pytest.raises(publication.PublicationError):
            ledger.prepared()
        with pytest.raises(publication.PublicationError):
            ledger.update_selection(row["poll_id"], row["intent"])
        with ledger.connect() as db:
            db.execute("UPDATE publication_intents SET payload=?", (original,))
        assert ledger.prepared() == row
        ledger.acknowledge_publication(row["poll_id"])
        assert ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("number", [
    b"1e500", b"-1e500", b"NaN", b"Infinity",
    pytest.param(b"9" * 5000, marks=pytest.mark.skipif(
        not 0 < sys.get_int_max_str_digits() < 5000, reason="Interpreter accepts 5000-digit integers")),
])
def test_unreadable_publication_numbers_raise_a_contract_error(number):
    with pytest.raises(publication.PublicationError):
        publication.parse_json(b'{"cursor": [' + number + b']}')
    assert publication.parse_json(b'{"cursor": [1.25e2]}') == {"cursor": [125.0]}


@pytest.mark.parametrize("revision", [True, 1.0])
def test_restart_repairs_a_numerically_equal_cursor_revision(tmp_path, monkeypatch, revision):
    clock, requests = Clock(), []
    with panda_client([RESOLVED], requests) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        with monkeypatch.context() as patch:
            ledger = worker.ledger
            patch.setattr(ledger, "complete_publication", crash_after(ledger.complete_publication))
            with pytest.raises(KeyboardInterrupt):
                worker.poll_once()
        completed = ledger.summary()
        original = json.loads(worker.cursor.read_text())
        state = copy.deepcopy(original)
        assert state["pandascore:201"]["revision"] == 1
        state["pandascore:201"]["revision"] = revision
        worker.cursor.write_text(json.dumps(state))
        clock.advance()
        restarted = LiveWorker(tmp_path, worker.config, client=client, clock=clock)
        assert restarted.poll_once()["status"] == "ready"
        restored = json.loads(restarted.cursor.read_text())
        assert type(restored["pandascore:201"]["revision"]) is int
        assert restored == original
        assert restarted.ledger.summary() == completed and restarted.ledger.prepared() is None
        assert requests == ["past", "upcoming", "running"]


@pytest.mark.parametrize("body", [
    br'{"cursor": [{"id": "\ud800"}]}',
    br'{"cursor": {"\udfff": 1}}',
    br'["\ud800x\udc00"]',
])
def test_publication_json_requires_round_trippable_unicode(body):
    with pytest.raises(publication.PublicationError):
        publication.parse_json(body)
    # A valid escaped pair becomes one code point. A literal escape stays text.
    valid = br'{"\ud83c\udfc6": ["\\ud800"]}'
    decoded = publication.parse_json(valid)
    assert decoded == {"\U0001f3c6": [r"\ud800"]}
    assert publication.parse_json(publication.canonical(decoded)) == decoded


def test_bmp_escapes_do_not_trigger_a_second_publication_walk(monkeypatch):
    def unexpected_walk(_):
        pytest.fail("No surrogate code unit was present")

    monkeypatch.setattr(publication, "_check_unicode", unexpected_walk)
    assert publication.parse_json(br'{"\ud55c": ["\uD7FF"]}') == {"한": ["\ud7ff"]}


@pytest.mark.parametrize("escape", [br"\uD800", br"\udBff", br"\uDC00", br"\uDFFF"])
def test_surrogate_detection_covers_mixed_case_and_range_boundaries(escape):
    with pytest.raises(publication.PublicationError):
        publication.parse_json(br'{"\ud55c": [{"' + escape + br'": 1}]}')


@pytest.mark.parametrize("damage", ["non_object", "blank", "too_long", "control"])
def test_canonical_catalog_rejects_invalid_rows_even_with_a_matching_checksum(tmp_path, damage):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    catalog = package / "catalog.json"
    manifest = package / "manifest.json"
    metadata = json.loads(manifest.read_bytes())
    rows = json.loads(catalog.read_bytes())
    if damage == "non_object":
        rows.append(None)
    else:
        rows[0]["description"] = {"blank": "   ", "too_long": "x" * 2001, "control": "a\tb"}[damage]
    catalog.write_bytes(publication.canonical(rows))
    metadata["files"]["catalog.json"] = publication.sha256(catalog.read_bytes())
    manifest.write_bytes(publication.canonical(metadata))
    with pytest.raises(publication.PublicationError, match="catalog"):
        publication.validate_canonical(package, "pandascore", now=clock())


@pytest.mark.parametrize("damage", ["flag", "float", "duplicate", "blank_rule", "control_rule"])
def test_canonical_incidents_preserve_grouped_quarantine_counts(tmp_path, damage):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    manifest = package / "manifest.json"
    metadata = json.loads(manifest.read_bytes())
    quality = json.loads((package / "quality.json").read_bytes())
    check = dict(rule="fixture", table="bronze_events", passed=1, failed=1, severity="warning")
    incident = dict(incident_id=publication.digest(check)[:16], rule="fixture", table="bronze_events",
                    severity="warning", description="1 quarantined observations", status="open", event_count=1,
                    remediation="Inspect quarantined source records, correct and replay")

    def rewrite(count):
        quality["checks"] = [check] * count
        quality["summary"]["quarantined"] = count
        for name, value in (("quality.json", quality), ("incidents.json", [incident] * count)):
            body = publication.canonical(value)
            (package / name).write_bytes(body)
            metadata["files"][name] = publication.sha256(body)
        manifest.write_bytes(publication.canonical(metadata))

    rewrite(1)
    publication.validate_canonical(package, "pandascore", now=clock())
    if damage == "duplicate":
        rewrite(2)
    elif damage in ("blank_rule", "control_rule"):
        check["rule"] = incident["rule"] = "   " if damage == "blank_rule" else "a\x7fb"
        incident["incident_id"] = publication.digest(check)[:16]
        rewrite(1)
    else:
        incident["event_count"] = True if damage == "flag" else 1.0
        rewrite(1)
    with pytest.raises(publication.PublicationError):
        publication.validate_canonical(package, "pandascore", now=clock())


def test_successful_snapshot_requires_a_pipeline_run_id_even_with_valid_checksums(tmp_path):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    publication.validate_canonical(package, "pandascore", now=clock())
    manifest = package / "manifest.json"
    metadata = json.loads(manifest.read_bytes())
    quality = json.loads((package / "quality.json").read_bytes())
    original = quality["run_id"]
    for invalid in ("empty", "", original[:-1], original[:-1] + "z"):
        body = publication.canonical({**quality, "run_id": invalid})
        (package / "quality.json").write_bytes(body)
        metadata["files"]["quality.json"] = publication.sha256(body)
        manifest.write_bytes(publication.canonical(metadata))
        with pytest.raises(publication.PublicationError, match="quality"):
            publication.validate_canonical(package, "pandascore", now=clock())


@pytest.mark.parametrize("damage", ["duplicate", "unknown_table", "cycle", "unknown_node", "repeat_edge"])
def test_canonical_metric_and_lineage_references_match_source_evidence(tmp_path, damage):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    manifest = package / "manifest.json"
    metadata = json.loads(manifest.read_bytes())
    name = "metrics.json" if damage in ("duplicate", "unknown_table") else "lineage.json"
    rows = json.loads((package / name).read_bytes())
    if damage == "duplicate":
        rows[1]["name"] = rows[0]["name"]
    elif damage == "unknown_table":
        rows[0]["table"] = "missing"
    elif damage == "cycle":
        rows.append(dict(source="team_stats", target="bronze_events", transformation="fixture"))
    elif damage == "unknown_node":
        rows[0]["source"] = "missing"
    else:
        rows.append(rows[0])
    body = publication.canonical(rows)
    (package / name).write_bytes(body)
    metadata["files"][name] = publication.sha256(body)
    manifest.write_bytes(publication.canonical(metadata))
    with pytest.raises(publication.PublicationError):
        publication.validate_canonical(package, "pandascore", now=clock())


def test_canonical_decoders_consume_the_checked_bytes_once(tmp_path, monkeypatch):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    expected = publication.validate_canonical(package, "pandascore", now=clock())
    read = publication.read_bytes
    seen = []

    def read_once(path, limit):
        name = path.relative_to(package).as_posix()
        seen.append(name)
        return read(path, limit)

    monkeypatch.setattr(publication, "read_bytes", read_once)
    assert publication.validate_canonical(package, "pandascore", now=clock()) == expected
    assert sorted(seen) == sorted(["manifest.json", *expected["manifest"]["files"]])


@pytest.mark.parametrize("role", ["canonical", "calendar"])
@pytest.mark.parametrize("action", ["describe", "validate"])
def test_descriptor_and_decoder_use_the_same_manifest(tmp_path, monkeypatch, role, action):
    import arena_lakehouse.calendar as calendar

    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        selected = selection(worker, clock)
    directory = "snapshots" if role == "canonical" else "calendars"
    package = worker.root / directory / selected[role]["basename"]
    target = package / "manifest.json"
    original = target.read_bytes()
    read = calendar._bounded_file
    reads = []

    def swapped(path, limit):
        if path != target:
            return read(path, limit)
        reads.append(path)
        if len(reads) == 1:
            return original
        if role == "canonical":
            return publication.canonical({**json.loads(original), "producer_version": "other"})
        return original + b"\n"

    monkeypatch.setattr(calendar, "_bounded_file", swapped)
    monkeypatch.setattr(publication, "_bounded_file", swapped)
    if action == "validate":
        candidate = {key: selected[key] for key in publication.Candidate.model_fields}
        payload = publication.validate_candidate(worker.root, candidate, now=clock())
        assert payload[role]["manifest"] == json.loads(original)
    elif role == "canonical":
        assert publication.describe_canonical(package, "pandascore", now=clock()) == selected[role]
    else:
        assert publication.describe_calendar(package, now=clock()) == selected[role]
    assert reads == [target]


def test_canonical_producer_version_is_usable_in_source_evidence(tmp_path):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    path = package / "manifest.json"
    manifest = json.loads(path.read_bytes())
    path.write_bytes(publication.canonical({**manifest, "producer_version": "v" * 50}))
    publication.validate_canonical(package, "pandascore", now=clock())
    for version in ("  ", "dev\n1", "v\x7f", "v" * 51):
        path.write_bytes(publication.canonical({**manifest, "producer_version": version}))
        with pytest.raises(publication.PublicationError, match="canonical manifest"):
            publication.validate_canonical(package, "pandascore", now=clock())


def test_canonical_publication_rejects_resealed_blank_documents(tmp_path):
    clock = Clock()
    with panda_client([RESOLVED], []) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=clock)
        assert worker.poll_once()["status"] == "ready"
        package = worker.snapshots / selection(worker, clock)["canonical"]["basename"]
    path = package / "manifest.json"
    manifest = json.loads(path.read_bytes())
    document = next((package / "docs").glob("*.md"))
    document.write_bytes(b" \t\n")
    manifest["files"][document.relative_to(package).as_posix()] = publication.sha256(document.read_bytes())
    path.write_bytes(publication.canonical(manifest))
    with pytest.raises(publication.PublicationError, match="document"):
        publication.validate_canonical(package, "pandascore", now=clock())
