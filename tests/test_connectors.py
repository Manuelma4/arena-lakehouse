from datetime import datetime, timezone
import json

import httpx
import pytest

from arena_lakehouse import cli
from arena_lakehouse.connectors import ProviderError, collect, normalize_football, normalize_valorant, request_json
from arena_lakehouse.schema import MatchEvent

NOW = datetime(2026, 10, 6, 12, tzinfo=timezone.utc)
FOOTBALL = dict(id=100, status="FINISHED", utcDate="2026-10-05T18:00:00Z",
                competition={"name": "Premier League"}, homeTeam={"id": 1, "name": "Club One"},
                awayTeam={"id": 2, "name": "Club Two"}, score={"fullTime": {"home": 2, "away": 1}})
VALORANT = dict(id=200, status="finished", begin_at="2026-10-05T18:00:00Z", end_at="2026-10-05T21:00:00Z",
                tournament={"name": "VCT"}, number_of_games=3,
                opponents=[{"opponent": {"id": 1, "name": "Team One"}}, {"opponent": {"id": 2, "name": "Team Two"}}],
                results=[{"team_id": 1, "score": 2}, {"team_id": 2, "score": 1}])


@pytest.mark.parametrize("normalizer,payload", [(normalize_football, FOOTBALL), (normalize_valorant, VALORANT)])
def test_normalization_has_provider_scoped_ids_and_actual_availability(normalizer, payload):
    row = normalizer(payload, NOW)
    model = MatchEvent.model_validate(dict(row, revision=1, event_id="test"))
    assert model.observed_at == NOW
    assert model.team_a_id.startswith(model.provider + ":")
    assert model.completed_at <= NOW


def test_missing_token_is_actionable(tmp_path, monkeypatch):
    monkeypatch.delenv("FOOTBALL_DATA_TOKEN", raising=False)
    with pytest.raises(ProviderError, match="FOOTBALL_DATA_TOKEN"):
        collect("football-data", tmp_path / "cursor.json")


@pytest.mark.parametrize("attempts", [True, 1.5, "3", 0, 6])
def test_retry_attempt_count_rejects_non_integer_or_out_of_range(attempts):
    def response(_):
        pytest.fail("invalid attempt budget reached the transport")

    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        with pytest.raises(ValueError, match=r"attempts must be 1\.\.5"):
            request_json(client, "https://example.test", {}, {}, attempts=attempts)


def test_403_never_retries_or_exposes_token():
    attempts = []
    def response(request):
        attempts.append(request)
        return httpx.Response(403, json={"message": "restricted"})
    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        with pytest.raises(ProviderError, match="access denied"):
            request_json(client, "https://example.test", {"Authorization": "private"}, {})
    assert len(attempts) == 1


@pytest.mark.parametrize(("location", "error"), [
    ("https://other.test/data", "redirect refused"),
    ("https://other.test:private-location/data", "network outage"),
])
def test_provider_redirect_never_forwards_custom_auth_header(location, error, monkeypatch):
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _: None)
    requests = []

    def response(request):
        requests.append(request)
        if request.url.host == "provider.test":
            return httpx.Response(302, headers={"Location": location})
        return httpx.Response(200, json={"matches": []})

    with httpx.Client(follow_redirects=True, transport=httpx.MockTransport(response)) as client:
        with pytest.raises(ProviderError, match=error) as failure:
            request_json(client, "https://provider.test/data", {"X-Auth-Token": "test-only"}, {})
    expected = 3 if error == "network outage" else 1
    assert [request.url.host for request in requests] == ["provider.test"] * expected
    assert requests[0].headers["X-Auth-Token"] == "test-only"
    assert "private-location" not in str(failure.value)
    assert "test-only" not in str(failure.value)


@pytest.mark.parametrize(("location", "count", "error"), [
    ("https://other.test/data", 1, "redirect refused"),
    ("https://other.test:marker/data", 3, "network outage"),
])
def test_injected_client_keeps_hooks_and_does_not_follow_redirects(monkeypatch, location, count, error):
    hosts, statuses = [], []

    def respond(request):
        hosts.append(request.url.host)
        if request.url.host == "provider.test":
            return httpx.Response(302, headers={"Location": location})
        return httpx.Response(200, json={"matches": []})

    def observe(response):
        statuses.append(response.status_code)

    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _: None)
    with httpx.Client(transport=httpx.MockTransport(respond), follow_redirects=True,
                      event_hooks={"response": [observe]}) as client:
        with pytest.raises(ProviderError, match=error) as failure:
            request_json(client, "https://provider.test/data", {"X-Auth-Token": "test-only"}, {})
        assert client.event_hooks["response"] == [observe]
        assert client.follow_redirects and not client.is_closed
    assert hosts == ["provider.test"] * count
    assert statuses == [302] * count
    assert "marker" not in str(failure.value)


def test_poll_emits_only_changed_observations_and_does_not_commit_cursor(tmp_path, monkeypatch):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    cursor = tmp_path / "cursor.json"
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"matches": [FOOTBALL]}))) as client:
        rows, meta = collect("football-data", cursor, client=client)
    assert len(rows) == 1 and not cursor.exists()
    from arena_lakehouse.connectors import commit_state
    commit_state(cursor, meta["state"])
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"matches": [FOOTBALL]}))) as client:
        rows, _ = collect("football-data", cursor, client=client)
    assert rows == []


def test_crash_after_data_commit_before_cursor_does_not_quarantine_valid_result(tmp_path, monkeypatch):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    from arena_lakehouse.engine import Pipeline
    pipeline = Pipeline(tmp_path / "pipeline")
    cursor = tmp_path / "cursor.json"
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"matches": [FOOTBALL]}))) as client:
        first, _ = collect("football-data", cursor, client=client)
        pipeline.ingest(first)
        # Cursor remains absent: simulate a crash before its separate atomic write.
        retry, _ = collect("football-data", cursor, client=client)
        result = pipeline.ingest(retry)
    assert result["duplicates"] == 1 and result["quarantined"] == 0
    assert len(pipeline.events()) == 1


def test_unnormalized_provider_response_is_preserved_before_schema_failure(tmp_path, monkeypatch):
    import json
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    invalid = dict(FOOTBALL, score={"fullTime": {"home": -1, "away": 1}}, new_provider_field="retained")
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"matches": [invalid]}))) as client:
        with pytest.raises(ValueError):
            collect("football-data", tmp_path / "cursor.json", client=client)
    archived = list((tmp_path / "provider_raw").rglob("*.json"))
    assert len(archived) == 1
    body = json.loads(archived[0].read_text(encoding="utf-8"))
    assert body["payload"]["matches"][0] == invalid
    assert "test-only-not-a-real-token" not in archived[0].read_text(encoding="utf-8")
    assert not (tmp_path / "cursor.json").exists()


@pytest.mark.parametrize("failure", [httpx.ConnectError, httpx.RemoteProtocolError])
def test_network_failure_retries_within_budget_and_never_exposes_headers(monkeypatch, failure):
    calls = []
    def unavailable(request):
        calls.append(request)
        raise failure("temporary outage", request=request)
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _: None)
    with httpx.Client(transport=httpx.MockTransport(unavailable)) as client:
        with pytest.raises(ProviderError, match="network outage") as error:
            request_json(client, "https://example.test", {"Authorization": "test-secret"}, {})
    assert len(calls) == 3
    assert "test-secret" not in str(error.value)


@pytest.mark.parametrize(("header", "delay"), [
    ("0.5", 0.5),
    ("NaN", 1),
    ("-Infinity", 1),
    ("unavailable", 1),
    ("Thu, 12 Nov 2026 08:00:07 GMT", 7),
    ("Thu, 12 Nov 2026 08:01:00 GMT", 30),
    ("Thu, 12 Nov 2026 07:59:59 GMT", 0),
    ("Thu Nov 12 08:00:07 2026", 7),
])
def test_retry_after_header_preserves_the_bounded_retry(monkeypatch, header, delay):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 12, 8, tzinfo=timezone.utc).astimezone(tz)

    calls, delays = [], []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": header})
        return httpx.Response(200, json={"matches": []})

    monkeypatch.setattr("arena_lakehouse.http_retry.datetime", Clock)
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", delays.append)
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        assert request_json(client, "https://example.test", {}, {}) == {"matches": []}
    assert len(calls) == 2
    assert delays == [delay]


def test_remote_disconnect_can_recover_on_the_next_attempt(monkeypatch):
    calls, delays = [], []

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            raise httpx.RemoteProtocolError("Server disconnected without sending a response", request=request)
        return httpx.Response(200, json={"matches": []})

    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", delays.append)
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        assert request_json(client, "https://example.test", {}, {}) == {"matches": []}
    assert len(calls) == 2
    assert delays == [1]


def test_valorant_polls_running_as_well_as_past_and_upcoming(tmp_path, monkeypatch):
    monkeypatch.setenv("PANDASCORE_TOKEN", "test-only-not-a-real-token")
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _: None)
    requested = []
    def respond(request):
        phase = request.url.path.rsplit("/", 1)[-1]
        requested.append(phase)
        payload = dict(VALORANT)
        if phase != "past":
            payload.update(id=201 if phase == "upcoming" else 202,
                status="not_started" if phase == "upcoming" else "running", end_at=None, results=[])
        return httpx.Response(200, json=[payload])
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        rows, meta = collect("pandascore", tmp_path / "cursor.json", client=client)
    assert requested == ["past", "upcoming", "running"]
    assert {r["status"] for r in rows} == {"finished", "scheduled", "running"}
    assert len(meta["raw_archives"]) == 3


def test_result_finishing_during_request_is_observed_after_response(tmp_path, monkeypatch):
    import json
    from datetime import timedelta

    monkeypatch.setenv("PANDASCORE_TOKEN", "test-only-not-a-real-token")
    monkeypatch.setattr("arena_lakehouse.connectors.time.sleep", lambda _: None)
    clock = [NOW]
    payload = dict(VALORANT, begin_at=(NOW - timedelta(hours=3)).isoformat(),
                   end_at=(NOW + timedelta(seconds=1)).isoformat())

    def response(request):
        clock[0] = NOW + timedelta(seconds=2)
        return httpx.Response(200, json=[payload] if request.url.path.endswith("/past") else [])

    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        rows, meta = collect("pandascore", tmp_path / "cursor.json", client=client, clock=lambda: clock[0])
    assert len(rows) == 1
    assert MatchEvent.model_validate(rows[0]).observed_at == NOW + timedelta(seconds=2)
    archive = json.loads(open(meta["raw_archives"][0], encoding="utf-8").read())
    assert datetime.fromisoformat(archive["requested_at"]) == NOW
    assert datetime.fromisoformat(archive["observed_at"]) == NOW + timedelta(seconds=2)


@pytest.mark.parametrize(
    ("command", "options", "diagnostic"),
    [
        ("collect", ["--pages", "0"], "pages"),
        ("poll", ["--pages", "11"], "pages"),
        ("poll", ["--cycles", "0"], "cycles"),
        ("poll", ["--cycles", "101"], "cycles"),
        ("poll", ["--interval", "29"], "interval"),
    ],
)
def test_invalid_provider_budgets_are_rejected_before_opening_workspace(
    tmp_path, monkeypatch, capsys, command, options, diagnostic
):
    workspace = tmp_path / "provider"
    monkeypatch.setattr("sys.argv", [
        "arena-lakehouse", "--workspace", str(workspace), command, "--provider", "pandascore", *options,
    ])

    def unexpected_pipeline(*args):
        pytest.fail("Invalid provider budget opened the workspace")

    monkeypatch.setattr(cli, "Pipeline", unexpected_pipeline)
    with pytest.raises(SystemExit) as error:
        cli.main()

    assert error.value.code == 2
    assert diagnostic in capsys.readouterr().err
    assert not workspace.exists()


def test_reference_cli_polls_with_valid_budgets_without_network(tmp_path, monkeypatch, capsys):
    workspace = tmp_path / "provider"
    cursor = workspace / "pandascore-cursor.json"
    collection_calls = []
    sleeps = []

    def collect_empty(provider, state_path, competition, pages):
        assert (provider, state_path, competition, pages) == ("pandascore", cursor, "PL", 10)
        collection_calls.append(state_path.exists())
        return [], {"state": {"polls": len(collection_calls)}, "returned": 0, "unsupported": 0}

    monkeypatch.setattr(cli, "collect", collect_empty)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    monkeypatch.setattr("sys.argv", [
        "arena-lakehouse", "--workspace", str(workspace), "poll", "--provider", "pandascore",
        "--pages", "10", "--cycles", "2", "--interval", "30",
    ])

    cli.main()

    assert collection_calls == [False, True]
    assert sleeps == [30]
    assert json.loads(cursor.read_text(encoding="utf-8")) == {"polls": 2}
    assert [json.loads(line)["source_records"] for line in capsys.readouterr().out.splitlines()] == [0, 0]


@pytest.mark.parametrize("contents", [b"{}", b"[]", b"null", b"{bad"])
def test_cursor_must_be_a_json_object_before_collection(tmp_path, monkeypatch, contents):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    cursor = tmp_path / "cursor.json"
    cursor.write_bytes(contents)
    requests = []

    def response(request):
        requests.append(request)
        return httpx.Response(200, json={"matches": []})

    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        if contents == b"{}":
            rows, _ = collect("football-data", cursor, client=client)
            assert rows == [] and len(requests) == 1
        else:
            with pytest.raises(ProviderError, match="cursor must be a JSON object"):
                collect("football-data", cursor, client=client)
            assert requests == []
            assert not (tmp_path / "provider_raw").exists()
    assert cursor.read_bytes() == contents


def test_commit_state_preserves_an_unrelated_temporary_file(tmp_path):
    import json
    from arena_lakehouse.connectors import commit_state

    cursor = tmp_path / "cursor.json"
    previous = tmp_path / "cursor.tmp"
    previous.write_text("other process data", encoding="utf-8")
    commit_state(cursor, {"fixture": {"hash": "example", "revision": 1}})
    assert previous.read_text(encoding="utf-8") == "other process data"
    assert json.loads(cursor.read_text()) == {"fixture": {"hash": "example", "revision": 1}}
    assert set(tmp_path.iterdir()) == {cursor, previous}


def test_invalid_provider_json_reports_an_unavailable_collection_and_keeps_cursor(tmp_path, monkeypatch):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    cursor = tmp_path / "cursor.json"
    cursor.write_text("{}")
    attempts = []

    def response(request):
        attempts.append(request)
        return httpx.Response(200, content=b"fixture response arrived incomplete")

    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        with pytest.raises(ProviderError, match="invalid JSON") as error:
            collect("football-data", cursor, client=client)
    assert "fixture response" not in str(error.value)
    assert len(attempts) == 1
    assert cursor.read_text() == "{}"
    assert not (tmp_path / "provider_raw").exists()


@pytest.mark.parametrize("score", [None, {"fullTime": None}, {"fullTime": {"home": 2, "away": None}}])
def test_missing_final_football_scores_do_not_abort_a_valid_batch(tmp_path, monkeypatch, score):
    import json
    from pathlib import Path

    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    incomplete = dict(FOOTBALL, id=900, score=score)
    with httpx.Client(transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"matches": [incomplete, FOOTBALL]}))) as client:
        rows, evidence = collect("football-data", tmp_path / "cursor.json", client=client)
    assert [row["match_id"] for row in rows] == ["football-data:100"]
    assert evidence["returned"] == 2 and evidence["unsupported"] == 1
    assert "football-data:900" not in evidence["state"]
    source = json.loads(Path(evidence["raw_archives"][0]).read_text())
    assert source["payload"]["matches"][0] == incomplete


@pytest.mark.parametrize(("which", "requests"), [("requested_at", 0), ("received_at", 1)])
def test_invalid_collection_clock_stops_before_writing_archive(tmp_path, monkeypatch, which, requests):
    monkeypatch.setenv("FOOTBALL_DATA_TOKEN", "test-only-not-a-real-token")
    cursor = tmp_path / "cursor.json"
    attempts = []
    values = iter([NOW.replace(tzinfo=None), NOW] if which == "requested_at"
                  else [NOW, NOW.replace(tzinfo=None), NOW])

    def respond(request):
        attempts.append(request)
        return httpx.Response(200, json={"matches": [FOOTBALL]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError, match="Collection requires an aware clock"):
            collect("football-data", cursor, client=client, clock=lambda: next(values))
    assert len(attempts) == requests
    assert not (tmp_path / "provider_raw").exists()
    assert not cursor.exists()
