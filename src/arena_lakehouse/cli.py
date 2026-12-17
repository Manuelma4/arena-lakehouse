import argparse
import json
import time
from contextlib import closing
from pathlib import Path

from dotenv import load_dotenv
from pydantic import ValidationError

from .connectors import collect, commit_state
from .engine import Pipeline
from .snapshot import export_snapshot
from .synthetic import MAX_MATCHES, MIN_MATCHES, generate


def _demo_match_count(value: str) -> int:
    count = int(value)
    if not MIN_MATCHES <= count <= MAX_MATCHES:
        raise argparse.ArgumentTypeError(f"matches must be between {MIN_MATCHES} and {MAX_MATCHES}")
    return count


def _observations(path, parser):
    try:
        with path.open(encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, start=1):
                if line.strip():
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        parser.error(f"Invalid JSON on line {line_number} of the observations file")
    except (OSError, UnicodeDecodeError):
        parser.error("Cannot read the observations file as UTF-8")


def main():
    load_dotenv()
    parser = argparse.ArgumentParser(description="Arena football + VALORANT data lab")
    parser.add_argument("--workspace", type=Path, default=Path("data/demo"))
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo")
    demo.add_argument("--matches", type=_demo_match_count, default=600,
                      help=f"Synthetic matches ({MIN_MATCHES:,}–{MAX_MATCHES:,})")
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--showcase", action="store_true", help="Three original competitions per sport")
    replay = sub.add_parser("replay")
    replay.add_argument("file", type=Path)
    backfill = sub.add_parser("backfill")
    backfill.add_argument("file", type=Path)
    backfill.add_argument("--from", dest="begin", required=True)
    backfill.add_argument("--to", dest="end", required=True)
    backfill.add_argument("--max-events", type=int, default=100_000)
    benchmark = sub.add_parser("benchmark", help="Actual Spark file-layout experiment; requires Linux Spark")
    benchmark.add_argument("--snapshot", type=Path, required=True)
    sub.add_parser("export")
    for command in ("collect", "poll"):
        api = sub.add_parser(command)
        api.add_argument("--provider", choices=["football-data", "pandascore"], required=True)
        api.add_argument("--competition", default="PL")
        api.add_argument("--pages", type=int, default=1)
        if command == "poll":
            api.add_argument("--cycles", type=int, default=3)
            api.add_argument("--interval", type=int, default=300)
    args = parser.parse_args()
    if args.command in ("collect", "poll") and not 1 <= args.pages <= 10:
        parser.error("Use 1..10 pages")
    if args.command == "poll" and (not 1 <= args.cycles <= 100 or args.interval < 30):
        parser.error("Use 1..100 cycles and an interval of at least 30 seconds")
    if args.command == "benchmark":
        from .incremental import benchmark as run_benchmark
        run_benchmark(args.snapshot, args.workspace)
        return
    if args.command in ("replay", "backfill"):
        with closing(_observations(args.file, parser)) as observations:
            if args.command == "backfill":
                from .operations import bounded_window
                try:
                    records = bounded_window(observations, args.begin, args.end, args.max_events)
                except ValidationError:
                    parser.error("Backfill contains an observation that does not match the event schema")
                except ValueError as error:
                    parser.error(str(error))
            else:
                records = list(observations)
        print(json.dumps(Pipeline(args.workspace).ingest(records), indent=2))
        return
    if args.command == "demo":
        config_path = args.workspace / "demo-config.json"
        config = dict(matches=args.matches, seed=args.seed)
        if args.showcase:
            config["showcase"] = True
        try:
            saved_config = json.loads(config_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            config_exists = False
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            parser.error("Cannot read demo-config.json as UTF-8 JSON; use a fresh --workspace")
        else:
            config_exists = True
            if saved_config != config:
                parser.error("This demo workspace has another seed/match configuration; use a fresh --workspace")
        pipeline = Pipeline(args.workspace)
        if not config_exists and pipeline.events():
            candidate = generate(args.matches, args.seed, showcase=args.showcase)
            from .operations import validated_new_events
            try:
                validated_new_events(pipeline.events(), [r for r in candidate if r.get("event_id", "").startswith("synthetic:")])
            except ValueError:
                parser.error("Existing observations conflict with this demo configuration; use a fresh --workspace")
        result = pipeline.ingest(generate(args.matches, args.seed, showcase=args.showcase))
        config_path.write_text(json.dumps(config), encoding="utf-8")
        snapshot = export_snapshot(pipeline, args.workspace / "snapshots")
        print(json.dumps(dict(**result, snapshot_dir=str(snapshot.resolve())), indent=2))
        return
    if args.command == "export" and not (args.workspace / Pipeline.DB_FILENAME).is_file():
        parser.error("Export requires an existing reference workspace with a successful ingest")
    pipeline = Pipeline(args.workspace)
    if args.command == "export":
        try:
            snapshot = export_snapshot(pipeline, args.workspace / "snapshots")
        except ValueError as error:
            parser.error(str(error))
        print(snapshot.resolve())
    else:
        cycles = args.cycles if args.command == "poll" else 1
        for cycle in range(cycles):
            state_path = args.workspace / f"{args.provider}-cursor.json"
            events, meta = collect(args.provider, state_path, args.competition, args.pages)
            result = pipeline.ingest(events)
            snapshot = export_snapshot(pipeline, args.workspace / "snapshots") if events else None
            commit_state(state_path, meta["state"])
            print(json.dumps(dict(**result, source_records=meta["returned"], unsupported=meta["unsupported"])))
            if snapshot is not None:
                print(snapshot.resolve())
            if cycle + 1 < cycles:
                time.sleep(args.interval)


if __name__ == "__main__":
    main()
