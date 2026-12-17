"""Validate bundle shapes against `databricks bundle schema`, without auth.

This does not resolve workspace substitutions, permissions or runtime support.
Run authenticated `databricks bundle validate` before any optional deployment.
"""

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import jsonschema
import yaml


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", type=Path, required=True)
    parser.add_argument("--cli-version", default="unrecorded")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if args.report is not None and (
        args.report.resolve() == args.schema.resolve()
        or (args.report.exists() and args.schema.exists() and args.report.samefile(args.schema))
    ):
        parser.error("--report must not overwrite --schema")
    root = Path(__file__).resolve().parents[1]
    main_file = root / "databricks.yml"
    bundle = yaml.safe_load(main_file.read_text(encoding="utf-8"))
    yaml_files = [main_file.name]
    for pattern in bundle.get("include", []):
        for path in root.glob(pattern):
            content = yaml.safe_load(path.read_text(encoding="utf-8"))
            yaml_files.append(path.relative_to(root).as_posix())
            for kind, resources in content.get("resources", {}).items():
                bundle.setdefault("resources", {}).setdefault(kind, {}).update(resources)
    schema_bytes = args.schema.read_bytes()
    official = json.loads(schema_bytes.decode("utf-8-sig"))
    jsonschema.validators.validator_for(official)(official).validate(bundle)
    for job in bundle["resources"]["jobs"].values():
        if "schedule" in job or "trigger" in job:
            raise AssertionError("Optional portfolio jobs must not run automatically")
    report = dict(status="schema_verified_locally", validated_at=datetime.now(timezone.utc).isoformat(),
        cli_version=args.cli_version, schema_sha256=hashlib.sha256(schema_bytes).hexdigest(),
        yaml_files=yaml_files, managed_runtime_status="pending_workspace_verification",
        authentication_attempted=False, deployed=False, schedule_or_trigger_defined=False,
        limitations="Offline official JSON Schema validation only; workspace substitutions, access, availability and behavior remain unverified")
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
