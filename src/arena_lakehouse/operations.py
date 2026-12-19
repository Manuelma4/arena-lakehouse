"""Local stage orchestration. Delta commits are separate; publication is gated.

An OS-held writer lock disappears on process death. SQLite records immutable job
inputs and every stage attempt, allowing a failed or interrupted stage to retry.
No cross-table atomicity is claimed: only a succeeded, verified run is readable.
"""

import json
import math
import os
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .schema import MatchEvent, canonical, parse_precise_time

STAGES = ("bronze", "silver", "gold", "verify")


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def validated_new_events(existing, records):
    """Reject ambiguous revisions before any Delta stage is committed.

    The reference engine supports per-record quarantine. This strict publication
    engine rejects the entire candidate batch; the raw candidate is preserved in
    quarantine. It never silently picks a conflicting version as the winner.
    """
    by_version, by_id, grouped = {}, {}, {}
    for raw in existing:
        event = MatchEvent.model_validate(raw).row()
        if event["event_id"] in by_id:
            raise ValueError("Repeated event ID in persisted history")
        key = event["match_id"], event["revision"]
        if key in by_version:
            raise ValueError("Repeated match revision in persisted history")
        by_version[key] = event
        by_id[event["event_id"]] = event
        grouped.setdefault(event["match_id"], []).append(event)
    accepted = []
    for raw in records:
        event = MatchEvent.model_validate(raw).row()
        key = event["match_id"], event["revision"]
        old = by_id.get(event["event_id"]) or by_version.get(key)
        if old:
            ignored = {"observed_at", "completed_at"} if event["provider"] != "synthetic" else set()
            if {k: v for k, v in old.items() if k not in ignored} != {
                k: v for k, v in event.items() if k not in ignored
            }:
                raise ValueError("Conflicting event ID or match revision")
            continue
        by_id[event["event_id"]] = by_version[key] = event
        grouped.setdefault(event["match_id"], []).append(event)
        accepted.append(event)
    for versions in grouped.values():
        versions.sort(key=lambda e: e["revision"])
        identity = ("provider", "sport", "team_a_id", "team_b_id")
        if any(any(e[k] != versions[0][k] for k in identity) for e in versions):
            raise ValueError("A match revision changed its immutable identity")
        if any(a["observed_at"] >= b["observed_at"] for a, b in zip(versions, versions[1:])):
            raise ValueError("Revision observation times must increase strictly")
    return sorted(accepted, key=lambda e: (e["match_id"], e["revision"]))


def bounded_window(records, start, end, max_events=100_000):
    """Select observed events in [from,to); UTC bounds and a 31-day ceiling."""
    from datetime import timedelta
    begin, finish = (parse_precise_time(x) for x in (start, end))
    if begin.tzinfo is None or finish.tzinfo is None:
        raise ValueError("Backfill bounds must include a timezone")
    try:
        begin, finish = begin.astimezone(timezone.utc), finish.astimezone(timezone.utc)
    except OverflowError as error:
        raise ValueError("Backfill bounds are outside the supported UTC range") from error
    if not timedelta(0) < finish - begin <= timedelta(days=31):
        raise ValueError("Backfill must cover more than zero and at most 31 days")
    if type(max_events) is not int or not 1 <= max_events <= 100_000:
        raise ValueError("max_events must be 1..100000")
    selected = []
    for record in records:
        if begin <= MatchEvent.model_validate(record).observed_at < finish:
            if len(selected) == max_events:
                raise ValueError("Backfill exceeds its event budget; split the window")
            selected.append(record)
    return selected


def _decode_payload(saved):
    if not isinstance(saved, str):
        raise ValueError("Expected text in saved stage payload")

    def unique_fields(pairs):
        fields = {}
        for key, value in pairs:
            if key in fields:
                raise ValueError("Duplicate key in saved stage payload")
            fields[key] = value
        return fields

    def finite_number(token):
        # Both explicit constants and valid JSON exponents can decode to infinity.
        value = float(token)
        if not math.isfinite(value):
            raise ValueError("Non-finite number in saved stage payload")
        return value

    return json.loads(saved, object_pairs_hook=unique_fields, parse_float=finite_number, parse_constant=finite_number)


class StageLedger:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        with self._transaction() as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS jobs(run_id TEXT PRIMARY KEY, created_at TEXT,
                status TEXT, payload TEXT, error TEXT);
              CREATE TABLE IF NOT EXISTS attempts(run_id TEXT, stage TEXT, attempt INTEGER,
                started_at TEXT, finished_at TEXT, status TEXT, duration_seconds REAL,
                error TEXT, PRIMARY KEY(run_id,stage,attempt));
            """)

    def connect(self):
        db = sqlite3.connect(self.root / "stages.db", timeout=30)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def _transaction(self):
        with closing(self.connect()) as db, db:
            yield db

    @contextmanager
    def writer(self):
        path = self.root / ".writer.lock"
        with path.open("a+b") as handle:
            try:
                if path.stat().st_size == 0:
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                raise RuntimeError("Another stage runner holds the writer lock") from error
            try:
                yield
            finally:
                if os.name == "nt":
                    import msvcrt
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def pending(self):
        with self._transaction() as db:
            row = db.execute("SELECT run_id FROM jobs WHERE status IS NOT 'succeeded' ORDER BY rowid LIMIT 1").fetchone()
        return row[0] if row else None

    def latest_success(self):
        with self._transaction() as db:
            row = db.execute("SELECT * FROM jobs WHERE status='succeeded' ORDER BY rowid DESC LIMIT 1").fetchone()
        if row is None:
            return None
        return self._decode_job(dict(row))

    def create(self, payload):
        run_id = uuid.uuid4().hex
        with self._transaction() as db:
            inserted = db.execute(
                """INSERT INTO jobs
                   SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE status IS NOT 'succeeded')""",
                (run_id, utc_now(), "pending", canonical(payload, allow_nan=False), None),
            ).rowcount
            if inserted != 1:
                raise ValueError("Resume the unfinished run before submitting another batch")
        return run_id

    def _job_row(self, run_id):
        with self._transaction() as db:
            row = db.execute("SELECT * FROM jobs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown run ID")
        return dict(row)

    def job(self, run_id):
        return self._decode_job(self._job_row(run_id))

    @staticmethod
    def _decode_job(result):
        result["payload"] = _decode_payload(result["payload"])
        return result

    def attempts(self, run_id):
        with self._transaction() as db:
            return [dict(r) for r in db.execute("SELECT * FROM attempts WHERE run_id=? ORDER BY rowid", (run_id,))]

    def execute(self, run_id, callbacks, fail_after=None, max_attempts=2):
        if fail_after is not None and fail_after not in STAGES:
            raise ValueError("Unknown injected failure stage")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 3:
            raise ValueError("Stage retries must be 1..3")
        job = self._job_row(run_id)
        if job["status"] not in ("pending", "running", "failed", "succeeded"):
            raise ValueError("Unknown job status in stage ledger")
        saved = job["payload"]
        # Validate before updating the ledger. Reuse this decode for the first callback.
        payload = _decode_payload(saved)
        first_attempt = True
        # Only a contiguous prefix of committed stages is safe to skip on restart.
        attempt_counts = dict.fromkeys(STAGES, 0)
        completed = set()
        history = self.attempts(run_id)
        for index, attempt in enumerate(history):
            status = attempt["status"]
            if status not in ("failed", "interrupted", "succeeded", "running"):
                raise ValueError("Unknown attempt status in stage history")
            if status == "running" and index != len(history) - 1:
                raise ValueError("Open attempt before end of stage history")
            stage = attempt["stage"]
            if len(completed) == len(STAGES) or stage != STAGES[len(completed)]:
                raise ValueError("Inconsistent stage history")
            attempt_counts[stage] += 1
            if attempt["attempt"] != attempt_counts[stage]:
                raise ValueError("Inconsistent attempt numbering in stage history")
            if status == "succeeded":
                completed.add(stage)
        if job["status"] == "succeeded":
            if len(completed) != len(STAGES):
                raise ValueError("Incomplete stage history for succeeded run")
            return {**job, "payload": payload}
        missing = [stage for stage in STAGES if stage not in completed and not callable(callbacks.get(stage))]
        if missing:
            raise ValueError(f"Missing stage callbacks: {', '.join(missing)}")
        with self._transaction() as db:
            # Process death leaves a running attempt. Its Delta commit may have
            # succeeded, so mark interrupted and run that idempotent stage again.
            db.execute("UPDATE attempts SET status='interrupted',finished_at=? WHERE run_id=? AND status='running'",
                       (utc_now(), run_id))
            db.execute("UPDATE jobs SET status='running',error=NULL WHERE run_id=?", (run_id,))
        try:
            for stage in STAGES:
                if stage in completed:
                    continue
                for retry in range(max_attempts):
                    attempt = attempt_counts[stage] + retry + 1
                    start = time.perf_counter()
                    with self._transaction() as db:
                        db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)",
                                   (run_id, stage, attempt, utc_now(), None, "running", None, None,))
                    try:
                        # A callback may consume nested lists before failing. A retry must see the saved batch.
                        if not first_attempt:
                            payload = _decode_payload(saved)
                        first_attempt = False
                        callbacks[stage](payload)
                    except Exception as error:
                        with self._transaction() as db:
                            db.execute("UPDATE attempts SET status='failed',finished_at=?,duration_seconds=?,error=? "
                                       "WHERE run_id=? AND stage=? AND attempt=?", (utc_now(), time.perf_counter() - start,
                                       type(error).__name__, run_id, stage, attempt))
                        if isinstance(error, (TimeoutError, ConnectionError)) and retry + 1 < max_attempts:
                            time.sleep(0.25 * (retry + 1))
                            continue
                        raise
                    with self._transaction() as db:
                        db.execute("UPDATE attempts SET status='succeeded',finished_at=?,duration_seconds=? "
                                   "WHERE run_id=? AND stage=? AND attempt=?", (utc_now(), time.perf_counter() - start,
                                   run_id, stage, attempt))
                    break
                if fail_after == stage:
                    raise RuntimeError(f"Injected failure after {stage} commit")
            with self._transaction() as db:
                db.execute("UPDATE jobs SET status='succeeded',error=NULL WHERE run_id=?", (run_id,))
        except Exception as error:
            with self._transaction() as db:
                db.execute("UPDATE jobs SET status='failed',error=? WHERE run_id=?", (type(error).__name__, run_id))
            raise
        return self.job(run_id)
