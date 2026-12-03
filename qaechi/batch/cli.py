"""Command line. More commands arrive with the coordinator (see the README):

  qaechi-batch validate <manifest> [--spec spec.yaml]   check a manifest without publishing
  qaechi-batch serve                                    the coordinator (extra `server`)
  qaechi-batch submit <manifest> [--wait]               start a run
  qaechi-batch status|wait|cancel|retry-failed <runId>
  qaechi-batch report <runId>
"""

from __future__ import annotations

import argparse
import json
import sys

from . import __version__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qaechi-batch",
                                     description="Run qaechi extraction over many documents.")
    parser.add_argument("--version", action="version", version=f"qaechi-batch {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    v = sub.add_parser("validate", help="check a manifest without publishing",
                       description="Read the whole manifest: rows, invalid rows, duplicate documentIds, "
                                   "and whether a sample of sources exists. Exit 1 on any problem.")
    v.add_argument("manifest", help="file (.jsonl, .csv, optionally .gz; local or s3://) "
                                    "or folder (s3://bucket/prefix/ or dir:/path)")
    v.add_argument("--spec", help="run spec, YAML or JSON (defaults and folder rules)")
    v.add_argument("--source-root", help="the worker's source root (default: QAECHI_BATCH_SOURCE_ROOT)")
    v.add_argument("--sample", type=int, default=20, help="sources to check for existence (0: none)")
    v.add_argument("--json", action="store_true", help="print the result as JSON")

    args = parser.parse_args(argv)
    if args.command == "validate":
        return _validate(args)
    parser.print_help()
    return 0


def _validate(args: argparse.Namespace) -> int:
    from pydantic import ValidationError

    from .manifest import Manifest
    from .models import load_spec
    from .validate import format_text, validate

    try:
        spec = load_spec(args.spec)
    except (OSError, ValueError) as exc:  # missing file, YAML/JSON syntax, ValidationError
        detail = f"{exc.error_count()} error(s): {exc.errors()[0]['loc']} {exc.errors()[0]['msg']}" \
            if isinstance(exc, ValidationError) else str(exc)
        print(f"spec {args.spec}: {detail}", file=sys.stderr)
        return 2
    report = validate(Manifest(args.manifest, spec, args.source_root), sample=max(0, args.sample))
    print(json.dumps(report.to_json(), ensure_ascii=False, indent=2) if args.json else format_text(report))
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
