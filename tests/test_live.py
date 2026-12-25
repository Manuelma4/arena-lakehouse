import json
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from arena_lakehouse.live import LiveConfig, LiveFailure, LiveWorker, _writer_lock
from arena_lakehouse.provider_publication import SELECTOR, current_publication

NOW = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
TOKEN = "test-only-credential-never-real"
FOOTBALL = dict(id=100, status="FINISHED", utcDate="2026-10-05T18:00:00Z",
                competition={"name": "Example League"}, homeTeam={"id": 1, "name": "Club One"},
                awayTeam={"id": 2, "name": "Club Two"}, score={"fullTime": {"home": 2, "away": 1}})
VALORANT = dict(id=200, status="finished", begin_at="2026-10-05T18:00:00Z", end_at="2026-10-05T21:00:00Z",
                tournament={"name": "Example VALORANT Circuit"}, number_of_games=3,
                opponents=[{"opponent": {"id": 1, "name": "Team One"}}, {"opponent": {"id": 2, "name": "Team Two"}}],
                results=[{"team_id": 1, "score": 2}, {"team_id": 2, "score": 1}])


class Clock:
    def __init__(self):
        self.value = NOW

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


@pytest.fixture(autouse=True)
def credentials(monkeypatch):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", TOKEN)
    monkeypatch.setenv("PANDASCORE_TOKEN", TOKEN)
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _seconds: None)


def client_for(payload):
    return httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload)))


def status_file(worker):
    return json.loads((worker.snapshots / "LIVE_STATUS.json").read_text(encoding="utf-8"))


def requests_made(worker):
    with worker.ledger.connect() as db:
        return db.execute("SELECT COUNT(*) FROM requests").fetchone()[0]


def test_poll_summary_uses_one_read_snapshot_across_a_concurrent_restart(tmp_path, monkeypatch):
    from contextlib import closing

    with client_for({}) as client:
        ledger = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock()).ledger
        now = "2026-10-06T12:00:00.000000Z"
        first = ledger.begin(now)
        connect = ledger.connect
        writer = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock()).ledger
        with closing(connect()) as reader:
            reader.execute("PRAGMA journal_mode=WAL")
            restarted = []

            def restart(sql):
                if not restarted and sql.startswith("SELECT * FROM polls ORDER BY"):
                    restarted.append(writer.begin(now))

            reader.set_trace_callback(restart)
            with monkeypatch.context() as patch:
                patch.setattr(ledger, "connect", lambda: reader)
                snapshot = ledger.summary()
        assert restarted == [first + 1]
        assert snapshot["poll_counts"]["attempted"] == 1
        assert snapshot["last"]["id"] == first
        current = ledger.summary()
        assert current["poll_counts"]["interrupted"] == 1
        assert current["last"]["id"] == restarted[0]


def test_only_the_active_poll_can_spend_the_request_budget(tmp_path):
    with client_for({}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", request_limit=1), client=client, clock=Clock())
        ledger = worker.ledger
        now = "2026-10-06T12:00:00.000000Z"
        stale = ledger.begin(now)
        active = ledger.begin(now)
        with pytest.raises(ValueError, match="active poll"):
            ledger.reserve(stale, now)
        assert requests_made(worker) == 0
        ledger.reserve(active, now)
        assert ledger.summary()["requests"] == 1


def test_missing_credentials_is_explicit_without_requests_or_snapshot(tmp_path, monkeypatch):
    monkeypatch.delenv("FOOTBALL_DATA_TOKEN")
    clock = Clock()
    with client_for({"matches": [FOOTBALL]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        status = worker.poll_once()
    assert status_file(worker) == status
    assert status["schema_version"] == "arena-live-status-1.0"
    assert status["provider"] == "football-data" and status["data_kind"] == "api"
    assert status["status"] == status["last_error_code"] == "awaiting_credentials"
    assert status["latest_snapshot"] is status["last_success_at"] is status["last_change_at"] is None
    assert status["poll_counts"]["awaiting_credentials"] == 1
    assert status["last_poll"]["requests"] == status["request_budget"]["used"] == 0
    assert not worker.cursor.exists() and worker.pipeline.events() == []


def test_success_and_unchanged_check_preserve_snapshot_and_availability(tmp_path):
    clock = Clock()
    with client_for({"matches": [FOOTBALL]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        events, cursor = worker.pipeline.events(), worker.cursor.read_bytes()
        snapshot = worker.snapshots / first["latest_snapshot"]
        assert json.loads((snapshot / "model_report.json").read_text()) == {"status": "not_run"}
        assert json.loads((snapshot / "predictions.json").read_text()) == []
        manifest = (snapshot / "manifest.json").read_bytes()
        clock.advance(60)
        second = worker.poll_once()
    assert first["status"] == second["status"] == "ready"
    assert first["latest_snapshot"] == second["latest_snapshot"]
    assert second["last_success_at"] > first["last_success_at"]
    assert first["last_change_at"] == second["last_change_at"]
    assert second["last_poll"] == dict(source_rows=1, changed_rows=0, unsupported_rows=0, requests=1)
    assert second["poll_counts"]["succeeded"] == 2
    assert worker.pipeline.events() == events and worker.cursor.read_bytes() == cursor
    assert (snapshot / "manifest.json").read_bytes() == manifest
    assert len(list(worker.snapshots.glob("snapshot-*"))) == 1
    assert events[0]["observed_at"] == first["last_success_at"]


def test_changed_score_versions_history_and_atomically_changes_pointer(tmp_path):
    clock, scores = Clock(), [2]
    def respond(_request):
        payload = dict(FOOTBALL, score={"fullTime": {"home": scores[0], "away": 1}})
        return httpx.Response(200, json={"matches": [payload]})
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        scores[0] = 3
        clock.advance(60)
        second = worker.poll_once()
    assert second["latest_snapshot"] != first["latest_snapshot"]
    assert second["last_change_at"] > first["last_change_at"]
    assert second["last_poll"]["changed_rows"] == 1
    assert [e["revision"] for e in worker.pipeline.events()] == [1, 2]
    assert [e["score_a"] for e in worker.pipeline.events()] == [2, 3]
    assert status_file(worker)["latest_snapshot"] == second["latest_snapshot"]
    assert (worker.snapshots / first["latest_snapshot"] / "manifest.json").is_file()


def test_publication_failure_after_ingest_recovers_without_cursor_or_revision_inflation(tmp_path, monkeypatch):
    import arena_lakehouse.live as module
    original, clock = module.export_snapshot, Clock()
    def crash(*_args, **_kwargs):
        raise RuntimeError(TOKEN)
    with client_for({"matches": [FOOTBALL]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        monkeypatch.setattr(module, "export_snapshot", crash)
        failed = worker.poll_once()
        first_observation = worker.pipeline.events()[0]["observed_at"]
        assert failed["status"] == "degraded" and failed["last_error_code"] == "publication_failed"
        assert not worker.cursor.exists() and failed["latest_snapshot"] is None
        assert TOKEN not in json.dumps(failed)
        monkeypatch.setattr(module, "export_snapshot", original)
        clock.advance(60)
        restarted = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        success = restarted.poll_once()
    assert success["status"] == "ready" and success["last_poll"]["changed_rows"] == 0
    assert restarted.cursor.exists() and len(restarted.pipeline.events()) == 1
    assert restarted.pipeline.events()[0]["observed_at"] == first_observation
    assert success["poll_counts"]["failed"] == success["poll_counts"]["succeeded"] == 1


def test_interruption_after_ingest_replays_durably_on_new_worker(tmp_path, monkeypatch):
    clock = Clock()
    with client_for({"matches": [FOOTBALL]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        original = worker.pipeline.ingest
        def stop_after_commit(records):
            original(records)
            raise KeyboardInterrupt("simulated process interruption after committed ingest")
        monkeypatch.setattr(worker.pipeline, "ingest", stop_after_commit)
        with pytest.raises(KeyboardInterrupt):
            worker.poll_once()
        observation = worker.pipeline.events()[0]["observed_at"]
        assert not worker.cursor.exists()
        clock.advance(60)
        restarted = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        status = restarted.poll_once()
    assert status["status"] == "ready"
    assert status["poll_counts"]["interrupted"] == status["poll_counts"]["succeeded"] == 1
    assert len(restarted.pipeline.events()) == 1
    assert restarted.pipeline.events()[0]["observed_at"] == observation
    assert status["last_poll"]["changed_rows"] == 0


def test_cursor_commit_failure_reuses_immutable_candidate_and_preserves_last_good(tmp_path, monkeypatch):
    import arena_lakehouse.live as module
    original, clock, scores = module.commit_state, Clock(), [2]
    def respond(_request):
        return httpx.Response(200, json={"matches": [dict(FOOTBALL, score={"fullTime": {"home": scores[0], "away": 1}})]})
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        cursor = worker.cursor.read_bytes()
        scores[0] = 4
        clock.advance(60)
        monkeypatch.setattr(module, "commit_state", lambda *_args: (_ for _ in ()).throw(OSError(TOKEN)))
        failed = worker.poll_once()
        assert failed["latest_snapshot"] == first["latest_snapshot"]
        assert failed["last_success_at"] == first["last_success_at"]
        assert failed["last_error_code"] == "cursor_commit_failed" and worker.cursor.read_bytes() == cursor
        assert len(list(worker.snapshots.glob("snapshot-*"))) == 2
        pending = worker.ledger.prepared()
        intended = pending["intent"]["candidate"]
        request_count = requests_made(worker)
        monkeypatch.setattr(module, "commit_state", original)
        clock.advance(60)
        recovered = worker.poll_once()
    assert recovered["latest_snapshot"] != first["latest_snapshot"]
    assert len(list(worker.snapshots.glob("snapshot-*"))) == 2
    assert len(worker.pipeline.events()) == 2
    assert recovered["last_poll"]["changed_rows"] == 1
    selected = current_publication(worker.root, now=clock())
    assert selected["poll_id"] == pending["poll_id"] == worker.ledger.summary()["last"]["id"]
    assert all(selected[key] == value for key, value in intended.items())
    assert requests_made(worker) == request_count


def test_retries_consume_durable_request_budget_and_denied_requests_never_send(tmp_path):
    clock, attempts = Clock(), []
    def unavailable(request):
        attempts.append(request)
        return httpx.Response(503, json={"error": TOKEN})
    with httpx.Client(transport=httpx.MockTransport(unavailable)) as client:
        config = LiveConfig("football-data", request_limit=2)
        worker = LiveWorker(tmp_path, config, client=client, clock=clock)
        first = worker.poll_once()
        assert first["status"] == "quota_limited" and first["last_error_code"] == "quota_exhausted"
        assert len(attempts) == first["last_poll"]["requests"] == first["request_budget"]["used"] == 2
        restarted = LiveWorker(tmp_path, config, client=client, clock=clock)
        second = restarted.poll_once()
        assert second["last_poll"]["requests"] == 0 and len(attempts) == 2
        clock.advance(61)
        third = restarted.poll_once()
        assert third["last_poll"]["requests"] == 2 and len(attempts) == 4
    assert TOKEN not in json.dumps(first)


def test_lower_limit_on_restart_keeps_requests_until_the_window_expires(tmp_path):
    clock, attempts = Clock(), []

    def unavailable(request):
        attempts.append(request)
        return httpx.Response(503)

    with httpx.Client(transport=httpx.MockTransport(unavailable)) as client:
        original = LiveWorker(tmp_path, LiveConfig("football-data", request_limit=2), client=client, clock=clock)
        assert original.poll_once()["last_poll"]["requests"] == 2
        restarted = LiveWorker(tmp_path, LiveConfig("football-data", request_limit=1), client=client, clock=clock)
        clock.advance(59)
        blocked = restarted.poll_once()
        assert blocked["status"] == "quota_limited"
        assert blocked["request_budget"] == dict(limit=1, window_seconds=60, used=2, remaining=0)
        assert blocked["last_poll"]["requests"] == 0 and len(attempts) == 2
        clock.advance(1)
        resumed = restarted.poll_once()
        assert resumed["last_poll"]["requests"] == 1 and len(attempts) == 3
        assert resumed["request_budget"] == dict(limit=1, window_seconds=60, used=1, remaining=0)


@pytest.mark.parametrize(("provider", "window"), [("football-data", 60), ("pandascore", 3600)])
def test_staggered_requests_expire_individually_after_restart(tmp_path, provider, window):
    clock, attempts = Clock(), []

    def unavailable(request):
        attempts.append(clock())
        if len(attempts) == 1:
            clock.advance(10)
        return httpx.Response(503)

    with httpx.Client(transport=httpx.MockTransport(unavailable)) as client:
        original = LiveWorker(tmp_path, LiveConfig(provider, request_limit=2), client=client, clock=clock)
        original.poll_once()
        assert attempts == [NOW, NOW + timedelta(seconds=10)]
        restarted = LiveWorker(tmp_path, LiveConfig(provider, request_limit=1), client=client, clock=clock)
        clock.advance(window - 10)
        # Only the first request has expired. The second still exhausts the new limit.
        for elapsed in (0, 9):
            clock.advance(elapsed)
            blocked = restarted.poll_once()
            assert blocked["request_budget"] == dict(limit=1, window_seconds=window, used=1, remaining=0)
            assert blocked["last_poll"]["requests"] == 0 and len(attempts) == 2
        clock.advance(1)
        assert restarted.poll_once()["last_poll"]["requests"] == 1
        assert attempts[2:] == [NOW + timedelta(seconds=window + 10)]


def test_server_retry_then_success_counts_both_requests(tmp_path):
    attempts = []
    def respond(request):
        attempts.append(request)
        return httpx.Response(429, headers={"Retry-After": "0"}) if len(attempts) == 1 else httpx.Response(200, json={"matches": []})
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert status["status"] == "empty" and status["last_error_code"] is None
    assert status["last_poll"]["requests"] == status["request_budget"]["used"] == 2


@pytest.mark.parametrize("response_code,error_code", [(401, "authentication_denied"), (403, "authentication_denied"),
                                                       (404, "provider_http_error"), (500, "provider_unavailable")])
def test_http_errors_are_typed_redacted_and_keep_cursor_unchanged(tmp_path, response_code, error_code):
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(response_code, json={"error": TOKEN}))) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert status["status"] == "degraded" and status["last_error_code"] == error_code
    assert status["last_poll"]["requests"] == (3 if response_code == 500 else 1)
    assert not worker.cursor.exists() and worker.pipeline.events() == []
    assert TOKEN not in json.dumps(status)


def test_network_retry_errors_never_persist_exception_or_credentials(tmp_path):
    def timeout(request):
        raise httpx.ReadTimeout(TOKEN, request=request)
    with httpx.Client(transport=httpx.MockTransport(timeout)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert status["last_error_code"] == "network_timeout" and status["last_poll"]["requests"] == 3
    assert TOKEN not in json.dumps(status)
    with worker.ledger.connect() as db:
        assert all(TOKEN not in str(tuple(row)) for row in db.execute("SELECT * FROM requests"))


def test_invalid_payload_is_archived_but_does_not_commit_cursor_or_publish(tmp_path):
    invalid = dict(FOOTBALL, score={"fullTime": {"home": -1, "away": 1}})
    with client_for({"matches": [invalid]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert status["last_error_code"] == "invalid_provider_payload"
    assert not worker.cursor.exists() and status["latest_snapshot"] is None
    assert len(list((worker.root / "provider_raw").rglob("*.json"))) == 1


@pytest.mark.parametrize("invalid", [
    dict(FOOTBALL, id=0),
    dict(FOOTBALL, homeTeam={"id": True, "name": "Invalid club"}),
])
def test_invalid_football_identity_does_not_pollute_next_publication(tmp_path, invalid):
    payloads = iter([FOOTBALL, invalid, dict(FOOTBALL, id=101)])
    clock = Clock()
    with httpx.Client(transport=httpx.MockTransport(
        lambda _: httpx.Response(200, json={"matches": [next(payloads)]}),
    )) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        assert first["status"] == "ready"
        cursor = worker.cursor.read_bytes()
        selector = (worker.snapshots / SELECTOR).read_bytes()
        events = worker.pipeline.events()
        clock.advance(60)

        failed = worker.poll_once()

        assert failed["status"] == "degraded"
        assert failed["last_error_code"] == "invalid_provider_payload"
        assert worker.cursor.read_bytes() == cursor
        assert (worker.snapshots / SELECTOR).read_bytes() == selector
        assert worker.pipeline.events() == events
        assert len(list((worker.root / "provider_raw").rglob("*.json"))) == 2
        clock.advance(60)

        recovered = worker.poll_once()

    assert recovered["status"] == "ready"
    assert recovered["last_error_code"] is None
    assert recovered["latest_snapshot"] != first["latest_snapshot"]
    assert {row["match_id"] for row in worker.pipeline.events()} == {"football-data:100", "football-data:101"}


def test_empty_and_unsupported_sources_have_explicit_success_counts(tmp_path):
    with client_for({"matches": [dict(FOOTBALL, status="UNKNOWN_STATUS")]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert status["status"] == "empty" and status["last_success_at"]
    assert status["latest_snapshot"] is status["last_change_at"] is None
    assert status["last_poll"] == dict(source_rows=1, changed_rows=0, unsupported_rows=1, requests=1)


def test_valorant_counts_every_phase_request_and_separates_provider_workspaces(tmp_path):
    phases = []
    def respond(request):
        phases.append(request.url.path.rsplit("/", 1)[-1])
        return httpx.Response(200, json=[VALORANT] if phases[-1] == "past" else [])
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("pandascore"), client=client, clock=Clock())
        status = worker.poll_once()
    assert phases == ["past", "upcoming", "running"]
    assert status["status"] == "ready" and status["last_poll"]["requests"] == 3
    assert status["request_budget"] == dict(limit=1000, window_seconds=3600, used=3, remaining=997)
    assert status["capabilities"]["in_game_round_feed"] is False
    assert status["capabilities"]["scores_delayed"] is None
    assert worker.root == tmp_path / "pandascore"
    assert not (tmp_path / "football-data").exists()


def test_durable_interrupted_poll_recovers_and_lock_prevents_another_writer(tmp_path):
    clock = Clock()
    with client_for({"matches": []}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        worker.ledger.begin("2026-10-06T11:59:00.000000Z")
        with _writer_lock(worker.root / ".writer.lock"):
            with pytest.raises(LiveFailure, match="worker_error"):
                worker.poll_once()
        status = worker.poll_once()
    assert status["poll_counts"]["interrupted"] == 1
    assert status["poll_counts"]["attempted"] == 2 and status["poll_counts"]["succeeded"] == 1


def test_reused_snapshot_checksum_tamper_is_not_relabelled_successful(tmp_path):
    clock = Clock()
    with client_for({"matches": [FOOTBALL]}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        (worker.snapshots / first["latest_snapshot"] / "predictions.json").write_text("[{}]")
        clock.advance(60)
        failed = worker.poll_once()
    assert failed["status"] == "degraded" and failed["last_error_code"] == "publication_failed"
    assert failed["last_success_at"] == first["last_success_at"]


def test_redirects_never_forward_credentials_or_bypass_request_ledger(tmp_path):
    attempts = []
    def redirect(request):
        attempts.append(request)
        return httpx.Response(302, headers={"Location": "https://untrusted.example/collect"})
    with httpx.Client(transport=httpx.MockTransport(redirect), follow_redirects=True) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        status = worker.poll_once()
    assert len(attempts) == status["last_poll"]["requests"] == 1
    assert attempts[0].url.host == "api.football-data.org"
    assert status["last_error_code"] == "provider_http_error"
    assert not worker.cursor.exists()
    assert not (worker.root / "provider_raw").exists()


@pytest.mark.parametrize(("mode", "results"), [
    ("redirect", [(302, "provider_http_error")]),
    ("malformed", [(302, "provider_http_error")]),
    ("missing-location", [(302, "provider_http_error")]),
    ("recovery", [(None, "network_error"), (200, None)]),
    ("exhaustion", [(None, "network_error")] * 3),
])
def test_owned_provider_client_distinguishes_redirects_and_disconnects(tmp_path, monkeypatch, mode, results):
    attempts = []

    def respond(request):
        attempts.append(request.url.host)
        assert request.headers["X-Auth-Token"] == TOKEN
        if mode == "missing-location":
            return httpx.Response(302)
        if mode in ("redirect", "malformed"):
            target = "https://other.test/data" if mode == "redirect" else "https://other.test:marker/data"
            return httpx.Response(302, headers={"Location": target})
        if mode == "exhaustion" or len(attempts) == 1:
            raise httpx.RemoteProtocolError("synthetic disconnect", request=request)
        return httpx.Response(200, json={"matches": [FOOTBALL]})

    httpx_client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: httpx_client(
        transport=httpx.MockTransport(respond), **kwargs,
    ))
    worker = LiveWorker(tmp_path, LiveConfig("football-data"), clock=Clock())
    status = worker.poll_once()
    assert attempts == ["api.football-data.org"] * len(results)
    assert status["request_budget"]["used"] == len(results)
    with worker.ledger.connect() as db:
        recorded = db.execute("SELECT status_code, error_code FROM requests ORDER BY id").fetchall()
        assert [tuple(row) for row in recorded] == results
    assert "marker" not in json.dumps(status) and TOKEN not in json.dumps(status)
    if mode == "recovery":
        assert worker.cursor.exists() and status["status"] == "ready"
        assert len(list((worker.root / "provider_raw").rglob("*.json"))) == 1
    else:
        assert not worker.cursor.exists()
        assert not (worker.root / "provider_raw").exists()


@pytest.mark.parametrize("injected", [False, True])
def test_redirect_after_success_preserves_last_good_publication(tmp_path, monkeypatch, injected):
    attempts, observed = [], []
    clock = Clock()

    def respond(request):
        attempts.append(request.url.host)
        assert request.headers["X-Auth-Token"] == TOKEN
        if len(attempts) == 1:
            return httpx.Response(200, json={"matches": [FOOTBALL]})
        return httpx.Response(302, headers={"Location": "https://other.test:marker/data"})

    def observe(response):
        observed.append(response.status_code)

    transport = httpx.MockTransport(respond)
    with ExitStack() as stack:
        client = None
        if injected:
            client = stack.enter_context(httpx.Client(
                transport=transport, follow_redirects=True, event_hooks={"response": [observe]},
            ))
        else:
            httpx_client = httpx.Client
            monkeypatch.setattr(httpx, "Client", lambda **kwargs: httpx_client(transport=transport, **kwargs))
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        first = worker.poll_once()
        assert first["status"] == "ready"
        publication = current_publication(worker.root, now=clock())
        assert publication is not None
        events = worker.pipeline.events()
        archive_root = worker.root / "provider_raw"
        snapshot = worker.snapshots / first["latest_snapshot"]
        protected = [worker.snapshots / SELECTOR, worker.snapshots / "LATEST",
                     worker.cursor, snapshot / "manifest.json"]
        before = {path: path.read_bytes() for path in protected}
        archive = {path: path.read_bytes() for path in archive_root.rglob("*.json")}
        assert len(archive) == 1

        clock.advance(60)
        failed = worker.poll_once()

        if injected:
            assert client.follow_redirects and not client.is_closed
            assert client.event_hooks["response"] == [observe]
            assert observed == [200, 302, 302, 302]

    rejected = [(None, "network_error")] * 3 if injected else [(302, "provider_http_error")]
    with worker.ledger.connect() as db:
        records = db.execute("SELECT status_code, error_code FROM requests ORDER BY id").fetchall()
    assert [tuple(row) for row in records] == [(200, None), *rejected]
    assert attempts == ["api.football-data.org"] * (1 + len(rejected))
    assert failed["last_poll"]["requests"] == len(rejected)
    assert first["request_budget"]["used"] == 1
    assert failed["request_budget"]["used"] == len(rejected)
    assert failed["status"] == "degraded"
    assert failed["last_error_code"] == rejected[0][1]
    assert status_file(worker) == failed
    for field in ("last_success_at", "latest_snapshot", "last_change_at"):
        assert failed[field] == first[field]
    assert "marker" not in json.dumps(failed) and TOKEN not in json.dumps(failed)
    assert current_publication(worker.root, now=clock()) == publication
    assert worker.pipeline.events() == events
    assert {path: path.read_bytes() for path in protected} == before
    assert list(worker.snapshots.glob("snapshot-*")) == [snapshot]
    assert {path: path.read_bytes() for path in archive_root.rglob("*.json")} == archive


def test_config_interval_budget_and_scope_are_explicit(tmp_path):
    with pytest.raises(ValueError, match="interval"):
        LiveConfig("football-data", interval=29)
    with pytest.raises(ValueError, match="lower"):
        LiveConfig("football-data", request_limit=11)
    worker = LiveWorker(tmp_path, LiveConfig("football-data"), clock=Clock())
    with pytest.raises(ValueError, match="source scope"):
        LiveWorker(tmp_path, LiveConfig("football-data", competition="PD"), clock=Clock())
    with pytest.raises(ValueError, match="cycles"):
        list(worker.run(0, sleep=lambda _: None))


def test_run_sleeps_only_between_bounded_cycles(tmp_path):
    clock, delays = Clock(), []
    with client_for({"matches": []}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", interval=60), client=client, clock=clock)
        results = list(worker.run(3, sleep=lambda seconds: (delays.append(seconds), clock.advance(seconds))))
    assert delays == [60, 60]
    assert len(results) == results[-1]["poll_counts"]["succeeded"] == 3


CODES = ("PL", "PD", "BL1", "SA", "FL1", "BSA")


def competition_response(request, score=2):
    code = request.url.path.split("/")[-2]
    payload = dict(FOOTBALL, id=100 + CODES.index(code), competition={"name": code},
                   score={"fullTime": {"home": score, "away": 1}})
    return httpx.Response(200, json={"matches": [payload]})


def test_all_six_competitions_are_checked_before_one_ingest_and_publication(tmp_path, monkeypatch):
    import arena_lakehouse.live as module
    original, exports, requested = module.export_snapshot, [], []
    def record_export(*args, **kwargs):
        exports.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(module, "export_snapshot", record_export)
    def respond(request):
        requested.append(request.url.path.split("/")[-2])
        return competition_response(request)
    clock = Clock()
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", competitions=CODES), client=client, clock=clock)
        first = worker.poll_once()
        assert len(worker.pipeline.events()) == 6 and len(exports) == 1
        assert all(cursor.exists() for cursor in worker.cursors.values())
        clock.advance(60)
        second = worker.poll_once()
    assert requested == list(CODES) * 2
    assert first["status"] == second["status"] == "ready"
    assert second["last_poll"] == dict(source_rows=6, changed_rows=0, unsupported_rows=0, requests=6)
    assert second["source_scope"] == dict(kind="competition_list", competition_codes=list(CODES), phases=[], pages=1)
    assert first["latest_snapshot"] == second["latest_snapshot"] and len(exports) == 1
    assert second["request_budget"]["used"] == 6
    with worker.pipeline.connect() as db:
        assert db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1


def test_partial_fetch_failure_keeps_all_cursors_and_previous_snapshot(tmp_path):
    clock, fail, score = Clock(), [False], [2]
    def respond(request):
        code = request.url.path.split("/")[-2]
        if fail[0] and code == "PD":
            return httpx.Response(403, json={"error": TOKEN})
        return competition_response(request, score[0])
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", competitions=CODES), client=client, clock=clock)
        first = worker.poll_once()
        cursor_bytes = {code: path.read_bytes() for code, path in worker.cursors.items()}
        events = worker.pipeline.events()
        fail[0], score[0] = True, 3
        clock.advance(60)
        failed = worker.poll_once()
    assert failed["status"] == "degraded" and failed["last_error_code"] == "authentication_denied"
    assert failed["latest_snapshot"] == first["latest_snapshot"]
    assert failed["last_success_at"] == first["last_success_at"]
    assert failed["last_poll"]["requests"] == 2 and failed["last_poll"]["source_rows"] == 1
    assert worker.pipeline.events() == events
    assert {code: path.read_bytes() for code, path in worker.cursors.items()} == cursor_bytes


def test_partial_cursor_commit_failure_recovers_without_revisions_or_extra_snapshot(tmp_path, monkeypatch):
    import arena_lakehouse.live as module
    original, clock = module.commit_state, Clock()
    def partial_commit(path, state):
        if path.name == "PD-cursor.json":
            raise OSError(TOKEN)
        original(path, state)
    with httpx.Client(transport=httpx.MockTransport(competition_response)) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", competitions=CODES), client=client, clock=clock)
        monkeypatch.setattr(module, "commit_state", partial_commit)
        failed = worker.poll_once()
        original_observations = worker.pipeline.events()
        assert failed["latest_snapshot"] is None and failed["last_error_code"] == "cursor_commit_failed"
        assert worker.cursors["PL"].exists() and not worker.cursors["PD"].exists()
        assert len(original_observations) == 6 and len(list(worker.snapshots.glob("snapshot-*"))) == 1
        pending = worker.ledger.prepared()
        intended = pending["intent"]["candidate"]
        request_count = requests_made(worker)
        monkeypatch.setattr(module, "commit_state", original)
        clock.advance(60)
        restarted = LiveWorker(tmp_path, LiveConfig("football-data", competitions=CODES), client=client, clock=clock)
        recovered = restarted.poll_once()
    assert recovered["status"] == "ready" and recovered["last_poll"]["changed_rows"] == 6
    assert recovered["last_poll"]["requests"] == 6
    assert restarted.pipeline.events() == original_observations
    assert len(list(restarted.snapshots.glob("snapshot-*"))) == 1
    assert all(path.exists() for path in restarted.cursors.values())
    selected = current_publication(restarted.root, now=clock())
    assert selected["poll_id"] == pending["poll_id"] == restarted.ledger.summary()["last"]["id"]
    assert all(selected[key] == value for key, value in intended.items())
    assert requests_made(restarted) == request_count


def test_multiscope_cadence_and_scope_changes_are_rejected_before_poll(tmp_path):
    with pytest.raises(ValueError, match="cadence"):
        LiveConfig("football-data", competitions=CODES, interval=30)
    with pytest.raises(ValueError, match="unique tuple"):
        LiveConfig("football-data", competitions=("PL", "PL"))
    with pytest.raises(ValueError, match="unique tuple"):
        LiveConfig("pandascore", competitions=CODES)
    with pytest.raises(ValueError, match="pagination"):
        LiveConfig("football-data", pages=2)
    LiveWorker(tmp_path, LiveConfig("football-data", competitions=CODES), clock=Clock())
    with pytest.raises(ValueError, match="source scope"):
        LiveWorker(tmp_path, LiveConfig("football-data"), clock=Clock())


def test_foreground_forever_has_bounded_cadence_and_clean_interrupt_status(tmp_path):
    clock = Clock()
    def stop_service(_seconds):
        clock.advance(60)
        raise KeyboardInterrupt
    with client_for({"matches": []}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        service = worker.run(forever=True, sleep=stop_service)
        assert next(service)["status"] == "empty"
        with pytest.raises(KeyboardInterrupt):
            next(service)
        worker.ledger.begin("2026-10-06T12:01:00.000000Z")
        status = worker.stop()
    assert status["status"] == "degraded" and status["last_error_code"] == "worker_interrupted"
    assert status["poll_counts"]["interrupted"] == 1
    assert status["last_success_at"] == "2026-10-06T12:00:00.000000Z"


def test_status_publication_keeps_other_files_and_cleans_failed_staging(tmp_path, monkeypatch):
    clock = Clock()
    monkeypatch.delenv("FOOTBALL_DATA_TOKEN")
    with client_for({"matches": []}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=clock)
        worker.snapshots.mkdir(parents=True, exist_ok=True)
        status = worker.snapshots / "LIVE_STATUS.json"
        legacy_temporary = status.with_suffix(".tmp")
        legacy_temporary.write_bytes(b"unrelated file")

        first = worker.poll_once()
        assert status_file(worker) == first
        saved = status.read_bytes()
        assert legacy_temporary.read_bytes() == b"unrelated file"
        replace = Path.replace

        def fail_status(path, target):
            if target == status:
                raise OSError("status replacement failed")
            return replace(path, target)

        clock.advance(60)
        monkeypatch.setattr(Path, "replace", fail_status)
        with pytest.raises(OSError, match="status replacement failed"):
            worker.poll_once()

        assert status.read_bytes() == saved
        assert legacy_temporary.read_bytes() == b"unrelated file"
        assert not list(worker.snapshots.glob(".LIVE_STATUS.json-*.tmp"))


@pytest.mark.parametrize(("role", "marker"), [
    ("canonical", "LATEST"),
    ("calendar", "CALENDAR_LATEST"),
])
def test_legacy_pointer_preserves_existing_temp_and_cleans_failed_staging(
    tmp_path, monkeypatch, role, marker,
):
    with client_for({"matches": []}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        directory = worker.snapshots if role == "canonical" else worker.root / "calendars"
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / marker
        sentinel = target.with_suffix(".tmp")
        sentinel.write_bytes(b"other writer\n")
        selection = {"calendar": None, "canonical": None}
        selection[role] = {"basename": "new-version"}

        worker._legacy_pointers(selection)

        assert target.read_bytes() == b"new-version\n"
        assert sentinel.read_bytes() == b"other writer\n"
        replace = type(target).replace

        def fail_pointer_replace(path, destination):
            if destination == target:
                raise OSError("replacement blocked")
            return replace(path, destination)

        monkeypatch.setattr(type(target), "replace", fail_pointer_replace)
        selection[role] = {"basename": "unpublished-version"}
        with pytest.raises(OSError, match="replacement blocked"):
            worker._legacy_pointers(selection)

        assert target.read_bytes() == b"new-version\n"
        assert sentinel.read_bytes() == b"other writer\n"
        assert set(directory.glob(f".{marker}-*")) == set()


def test_multi_competition_poll_must_fit_the_custom_request_budget():
    with pytest.raises(ValueError, match="one poll requires 2 requests"):
        LiveConfig("football-data", competitions=("PL", "PD"), request_limit=1)

    config = LiveConfig("football-data", competitions=("PL", "PD"), request_limit=2)
    assert config.source_scope["competition_codes"] == ["PL", "PD"]
    assert LiveConfig("football-data", request_limit=1).source_scope["competition_codes"] == ["PL"]


def test_first_request_cannot_predate_its_poll(tmp_path):
    with client_for({}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data", request_limit=1), client=client, clock=Clock())
        ledger = worker.ledger
        started = "2026-10-06T12:00:00.000000Z"
        active = ledger.begin(started)
        with pytest.raises(LiveFailure, match="clock_regression"):
            ledger.reserve(active, "2026-10-06T11:59:59.999999Z")
        assert requests_made(worker) == 0
        ledger.reserve(active, started)
        assert ledger.summary()["requests"] == 1


@pytest.mark.parametrize(("provider", "scope"), [
    ("football-data", ["--competitions", ""]),
    ("football-data", ["--competition", ""]),
    ("football-data", ["--competitions", "PL,PL"]),
    ("pandascore", ["--competition", "PL"]),
    ("pandascore", ["--competitions", "PL,PD"]),
])
def test_bad_live_scope_stops_before_reading_credentials(tmp_path, monkeypatch, provider, scope):
    from arena_lakehouse import live

    workspace = tmp_path / "workspace"
    monkeypatch.setattr("sys.argv", ["arena-live", "--provider", provider, "--workspace", str(workspace), *scope])
    monkeypatch.setattr(live, "load_dotenv", lambda *a, **kw: pytest.fail("unexpected credential read"))
    with pytest.raises(SystemExit) as exc:
        live.main()
    assert exc.value.code == 2
    assert not workspace.exists()


def test_omitting_football_scope_still_selects_pl(tmp_path, monkeypatch):
    from arena_lakehouse import live

    seen = []
    monkeypatch.setattr("sys.argv", ["arena-live", "--provider", "football-data", "--workspace", str(tmp_path)])
    monkeypatch.setattr(live, "load_dotenv", lambda *a, **kw: None)

    class Worker:
        def __init__(self, workspace, config):
            seen.append(config.source_scope["competition_codes"])

        def run(self, cycles, forever):
            return []

    monkeypatch.setattr(live, "LiveWorker", Worker)
    live.main()
    assert seen == [["PL"]]


@pytest.mark.parametrize("event", ["begin", "request", "finish"])
def test_restart_cannot_backdate_a_poll(tmp_path, event):
    with client_for({}) as client:
        config = LiveConfig("football-data")
        ledger = LiveWorker(tmp_path, config, client=client, clock=Clock()).ledger
        earlier = "2026-10-06T11:59:59.999999Z"
        now = "2026-10-06T12:00:00.000000Z"
        previous = ledger.begin(now if event == "begin" else earlier)
        if event == "request":
            ledger.reserve(previous, now)
        if event == "finish":
            ledger.finish(previous, now, "failed", "network_error")
        restarted = LiveWorker(tmp_path, config, client=client, clock=Clock()).ledger
        before = restarted.summary()
        with pytest.raises(LiveFailure, match="clock_regression"):
            restarted.begin(earlier)
        assert restarted.summary() == before
        assert restarted.begin(now) == previous + 1
        assert restarted.summary()["poll_counts"]["interrupted"] == int(event != "finish")


def test_cli_reports_clock_regression_without_publishing_a_new_attempt(tmp_path, monkeypatch, capsys):
    from arena_lakehouse import live

    with client_for({}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        previous = worker.ledger.begin("2026-10-06T12:00:00.000001Z")
        monkeypatch.setattr("sys.argv", ["arena-live", "--provider", "football-data", "--workspace", str(tmp_path)])
        monkeypatch.setattr(live, "load_dotenv", lambda *a, **kw: None)
        monkeypatch.setattr(live, "LiveWorker", lambda workspace, config: worker)
        with pytest.raises(SystemExit) as exc:
            live.main()
        assert exc.value.code == 1
        assert capsys.readouterr().err == "Live polling stopped: clock_regression\n"
        assert worker.ledger.summary()["last"]["id"] == previous
        assert requests_made(worker) == 0
        assert not (worker.snapshots / "LIVE_STATUS.json").exists()


@pytest.mark.parametrize("authority", [
    "api.football-data.org:8443", "api.football-data.org:abc",
    "@api.football-data.org", "api.football-data.org:", "[broken",
])
def test_invalid_authority_rejected_before_spending_budget(tmp_path, authority):
    from arena_lakehouse.live import BudgetClient

    sent = []
    with httpx.Client(transport=httpx.MockTransport(
            lambda request: sent.append(request.url) or httpx.Response(200))) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        poll = worker.ledger.begin("2026-10-06T12:00:00.000000Z")
        budget = BudgetClient(client, worker.ledger, poll, Clock())
        with pytest.raises(LiveFailure, match="invalid_endpoint"):
            budget.get(f"https://{authority}/v4/competitions/PL/matches")
        assert not sent and requests_made(worker) == 0
        assert budget.get("https://api.football-data.org:443/v4/competitions/PL/matches").status_code == 200
        assert len(sent) == requests_made(worker) == 1


@pytest.mark.parametrize("event", ["stop", "finish", "ctrl_c"])
def test_terminal_clock_cannot_predate_a_request(tmp_path, event, monkeypatch, capsys):
    from arena_lakehouse import live

    with client_for({}) as client:
        worker = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock())
        ledger = worker.ledger
        poll = ledger.begin("2026-10-06T11:59:30.000000Z")
        latest = "2026-10-06T12:00:30.000000Z"
        ledger.reserve(poll, latest)
        before = ledger.summary()
        if event == "ctrl_c":
            def cancel(*args, **kwargs):
                raise KeyboardInterrupt

            monkeypatch.setattr("sys.argv", ["arena-live", "--provider", "football-data", "--workspace", str(tmp_path)])
            monkeypatch.setattr(live, "load_dotenv", lambda *a, **kw: None)
            monkeypatch.setattr(live, "LiveWorker", lambda workspace, config: worker)
            monkeypatch.setattr(worker, "run", cancel)
            with pytest.raises(SystemExit) as exc:
                live.main()
            assert exc.value.code == 1
            assert capsys.readouterr().err == "Live polling stopped: clock_regression\n"
        else:
            with pytest.raises(LiveFailure, match="clock_regression"):
                if event == "stop":
                    worker.stop()
                else:
                    ledger.finish(poll, "2026-10-06T12:00:00.000000Z", "failed", "network_error")
        assert ledger.summary() == before
        assert requests_made(worker) == 1
        assert not (worker.snapshots / "LIVE_STATUS.json").exists()
        ledger.interrupt(latest)
        assert ledger.summary()["last"]["finished_at"] == latest


@pytest.mark.parametrize("first_result", [{"status_code": 200}, {"error": "network_timeout"},
                                          {"status_code": 429, "error": "provider_rate_limited"}])
def test_request_outcome_survives_duplicate_delivery(tmp_path, first_result):
    with client_for({}) as client:
        ledger = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock()).ledger
        now = "2026-10-06T12:00:00.000000Z"
        request = ledger.reserve(ledger.begin(now), now)
        ledger.request_result(request, **first_result)
        with pytest.raises(ValueError, match="pending request"):
            ledger.request_result(request, status_code=503, error="provider_unavailable")
        with ledger.connect() as db:
            row = db.execute("SELECT status_code, error_code FROM requests WHERE id=?", (request,)).fetchone()
        assert tuple(row) == (first_result.get("status_code"), first_result.get("error"))
        assert ledger.budget(now)["used"] == 1


def test_restarted_poll_cannot_complete_an_interrupted_request(tmp_path):
    with client_for({}) as client:
        ledger = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock()).ledger
        now = "2026-10-06T12:00:00.000000Z"
        stale = ledger.reserve(ledger.begin(now), now)
        active = ledger.reserve(ledger.begin(now), now)
        with pytest.raises(ValueError, match="pending request"):
            ledger.request_result(stale, status_code=200)
        ledger.request_result(active, status_code=200)
        with ledger.connect() as db:
            rows = db.execute("SELECT status_code, error_code FROM requests ORDER BY id").fetchall()
        assert [tuple(row) for row in rows] == [(None, None), (200, None)]
        assert ledger.budget(now)["used"] == 2


def test_request_result_needs_an_integer_id_and_an_outcome(tmp_path):
    with client_for({}) as client:
        ledger = LiveWorker(tmp_path, LiveConfig("football-data"), client=client, clock=Clock()).ledger
        now = "2026-10-06T12:00:00.000000Z"
        request = ledger.reserve(ledger.begin(now), now)
        for alias in (True, str(request), float(request), 0, -1, 2**63, -(2**63) - 1):
            with pytest.raises(ValueError):
                ledger.request_result(alias, status_code=200)
        for code in (None, True, 200.0, "200", 99, 1000, 2**63):
            with pytest.raises(ValueError):
                ledger.request_result(request, status_code=code)
        for error in (False, 1, "", "   "):
            with pytest.raises(ValueError):
                ledger.request_result(request, status_code=429, error=error)
        # Invalid attempts must leave the reservation available for its real outcome.
        ledger.request_result(request, status_code=204)


def test_reopening_an_existing_ledger_indexes_request_counts_by_poll(tmp_path):
    from contextlib import closing

    from arena_lakehouse.live import LiveLedger

    path = tmp_path / "live.db"
    config = LiveConfig("pandascore")
    ledger = LiveLedger(path, config)
    now = "2026-10-06T12:00:00.000000Z"
    first = ledger.begin(now)
    ledger.reserve(first, now)
    ledger.reserve(first, now)
    ledger.reserve(ledger.begin(now), now)
    expected = ledger.summary()
    assert expected["requests"] == 1
    with closing(ledger.connect()) as db, db:
        db.execute("DROP INDEX IF EXISTS requests_by_poll")

    reopened = LiveLedger(path, config)
    assert reopened.summary() == expected
    assert reopened.budget(now)["used"] == 3
    with closing(reopened.connect()) as db:
        assert [row["name"] for row in db.execute("PRAGMA index_info(requests_by_poll)")] == ["poll_id"]


@pytest.mark.parametrize("alias", [True, 1.0, "1", 0, -1, 2**63])
def test_ledger_rejects_aliases_and_out_of_range_poll_ids(tmp_path, alias):
    from arena_lakehouse.live import LiveLedger

    ledger = LiveLedger(tmp_path / "live.db", LiveConfig("pandascore"))
    now = "2026-10-06T12:00:00.000000Z"
    poll = ledger.begin(now)
    assert poll == 1
    before = ledger.summary()
    with pytest.raises(ValueError, match="integer poll ID"):
        ledger.finish(alias, now, "failed", "network_error")
    for operation, args in (
        (ledger.reserve, (now,)), (ledger.rejected_row, ()), (ledger.acknowledge_publication, ()),
        (ledger.prepare, ({},)), (ledger.update_selection, ({},)), (ledger.complete_publication, (now, {})),
    ):
        with pytest.raises(ValueError, match="integer poll ID"):
            operation(alias, *args)
    assert ledger.summary() == before
    ledger.finish(poll, now, "failed", "network_error")
    assert ledger.summary()["poll_counts"]["failed"] == 1


def test_status_index_preserves_last_success_and_change_across_reopen(tmp_path):
    from contextlib import closing

    from arena_lakehouse.live import LiveLedger

    path = tmp_path / "live.db"
    config = LiveConfig("pandascore")
    ledger = LiveLedger(path, config)
    for minute, state in enumerate(("succeeded", "succeeded", "failed")):
        now = f"2026-10-06T12:0{minute}:00.000000Z"
        ledger.finish(ledger.begin(now), now, state, snapshot_changed=minute == 0)
    expected = ledger.summary()
    assert expected["last"]["id"] == 3 and expected["success"]["id"] == 2
    assert expected["last_change_at"] == "2026-10-06T12:00:00.000000Z"
    with closing(ledger.connect()) as db, db:
        db.execute("DROP INDEX IF EXISTS polls_by_status")

    reopened = LiveLedger(path, config)
    assert reopened.summary() == expected
    with closing(reopened.connect()) as db:
        assert [row["name"] for row in db.execute("PRAGMA index_info(polls_by_status)")] == ["status"]


def test_reopen_indexes_sparse_changes_without_confusing_success_with_change(tmp_path):
    from contextlib import closing

    from arena_lakehouse.live import LiveLedger

    path = tmp_path / "live.db"
    config = LiveConfig("pandascore")
    ledger = LiveLedger(path, config)
    first = "2026-10-06T12:00:00.000000Z"
    ledger.finish(ledger.begin(first), first, "succeeded", snapshot_changed=True)
    for minute in range(1, 10):
        now = f"2026-10-06T12:{minute:02d}:00.000000Z"
        ledger.finish(ledger.begin(now), now, "succeeded")
    with closing(ledger.connect()) as db, db:
        db.execute("DROP INDEX IF EXISTS changed_polls")

    reopened = LiveLedger(path, config)
    summary = reopened.summary()
    assert summary["success"]["finished_at"] == now
    assert summary["last_change_at"] == first
    with closing(reopened.connect()) as db:
        indexes = {row["name"]: row["partial"] for row in db.execute("PRAGMA index_list(polls)")}
        assert indexes.get("changed_polls") == 1


@pytest.mark.parametrize("outcome", ["polling", "ready", "degraded", "", None])
def test_finish_does_not_store_a_nonterminal_or_display_status(tmp_path, outcome):
    from arena_lakehouse.live import LiveLedger

    ledger = LiveLedger(tmp_path / "live.db", LiveConfig("football-data"))
    now = "2026-10-06T12:00:00.000000Z"
    poll = ledger.begin(now)
    before = ledger.summary()
    with pytest.raises(ValueError, match="terminal"):
        ledger.finish(poll, now, outcome)
    assert ledger.summary() == before
    ledger.finish(poll, now, "failed", "network_error")
    assert ledger.summary()["poll_counts"]["failed"] == 1


@pytest.mark.parametrize("source, changed, unsupported", [
    (2, 1, 2), (2, -1, 1), (2, 0, -1), (True, 1, 0), (2, 0.5, 0), (2, 0, "1"),
])
def test_finish_rejects_impossible_row_counts_before_closing_poll(tmp_path, source, changed, unsupported):
    from arena_lakehouse.live import LiveLedger

    ledger = LiveLedger(tmp_path / "live.db", LiveConfig("football-data"))
    now = "2026-10-06T12:00:00.000000Z"
    poll = ledger.begin(now)
    before = ledger.summary()
    with pytest.raises(ValueError, match="row counts"):
        ledger.finish(poll, now, "failed", "ingest_failed", source_rows=source,
                      changed_rows=changed, unsupported_rows=unsupported)
    assert ledger.summary() == before
    ledger.finish(poll, now, "succeeded", source_rows=2, changed_rows=1, unsupported_rows=1)
    last = ledger.summary()["last"]
    assert (last["source_rows"], last["changed_rows"], last["unsupported_rows"]) == (2, 1, 1)


def test_reopen_indexes_pending_publications_without_hiding_duplicate_intents(tmp_path):
    from contextlib import closing

    from arena_lakehouse.live import LiveLedger, PublicationError

    path = tmp_path / "live.db"
    config = LiveConfig("pandascore")
    ledger = LiveLedger(path, config)
    with closing(ledger.connect()) as db, db:
        db.execute("DROP INDEX IF EXISTS pending_publications")
        db.executemany("INSERT INTO polls(started_at, status) VALUES (?, 'succeeded')",
                       [("2026-10-06T12:00:00.000000Z",)] * 3)
        db.execute("INSERT INTO publication_intents SELECT id, '{}', '', 'completed' FROM polls")

    reopened = LiveLedger(path, config)
    assert reopened.prepared() is None
    with closing(reopened.connect()) as db, db:
        db.execute("UPDATE publication_intents SET phase='prepared' WHERE poll_id IN (1, 3)")
    with pytest.raises(PublicationError, match="Multiple outstanding"):
        reopened.prepared()
    with closing(reopened.connect()) as db:
        indexes = {row["name"]: row["partial"] for row in db.execute("PRAGMA index_list(publication_intents)")}
        assert indexes.get("pending_publications") == 1
        assert [row["name"] for row in db.execute("PRAGMA index_info(pending_publications)")] == ["phase"]


def test_snapshot_change_flag_must_be_boolean_before_recording_success(tmp_path):
    from arena_lakehouse.live import LiveLedger

    ledger = LiveLedger(tmp_path / "live.db", LiveConfig("football-data"))
    now = "2026-10-06T12:00:00.000000Z"
    poll = ledger.begin(now)
    before = ledger.summary()
    for flag in ("1", 1, 0, 0.5, 2, None):
        with pytest.raises(ValueError, match="snapshot change"):
            ledger.finish(poll, now, "succeeded", snapshot_changed=flag)
        assert ledger.summary() == before
    ledger.finish(poll, now, "succeeded", snapshot_changed=True)
    assert ledger.summary()["last_change_at"] == now
