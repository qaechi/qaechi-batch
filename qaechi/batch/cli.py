"""Command line.

  qaechi-batch validate <manifest> [--spec spec.yaml]      check a manifest without publishing
  qaechi-batch crawl --spec crawl.yaml --out <dir|s3://> --manifest <file>   fetch a site
  qaechi-batch import-crawl <file.warc[.gz]> --out ... --manifest ...       from another crawler
  qaechi-batch serve [--host] [--port]                     the coordinator (extra `server`)
  qaechi-batch submit <manifest> [--spec] [--wait]         start a run
  qaechi-batch status|wait|pause|resume|cancel|retry-failed <runId>
  qaechi-batch runs [--status]                             list runs
  qaechi-batch items <runId> [--status failed]             list a run's documents

The client commands talk to the coordinator at QAECHI_BATCH_URL (default http://127.0.0.1:3200)
with QAECHI_INTERNAL_TOKEN. Exit codes: 0 done, 1 the run did not succeed (or a check failed),
2 a usage or connection error.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from typing import Any

from . import __version__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qaechi-batch",
                                     description="Run qaechi extraction over many documents.")
    parser.add_argument("--version", action="version", version=f"qaechi-batch {__version__}")
    parser.add_argument("--url", help="coordinator URL (default: QAECHI_BATCH_URL or http://127.0.0.1:3200)")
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

    cr = sub.add_parser("crawl", help="fetch a site into the source store and write a manifest",
                        description="Fetch pages and their attachments within the spec's scope, save them "
                                    "under --out and write a JSONL manifest for submit. Respects "
                                    "robots.txt and paces requests per host. Exit 1 when nothing was "
                                    "saved.")
    cr.add_argument("--spec", required=True, help="crawl spec, YAML or JSON")
    _crawl_out(cr)
    ic = sub.add_parser("import-crawl", help="turn a WARC file into snapshots and a manifest",
                        description="Read response records (status 200) from a WARC file and save them "
                                    "like crawl does. Without --spec every host is kept.")
    ic.add_argument("warc", help="a .warc or .warc.gz file")
    ic.add_argument("--spec", help="crawl spec for scope, attachments, rules and defaults")
    _crawl_out(ic)

    s = sub.add_parser("serve", help="run the coordinator: HTTP API, publishing, results, timeouts")
    s.add_argument("--host", default="127.0.0.1", help="address to listen on (default 127.0.0.1)")
    s.add_argument("--port", type=int, default=3200)

    sm = sub.add_parser("submit", help="start a run",
                        description="Start a run. The coordinator reads the manifest, so give a path or "
                                    "s3:// URI it can reach. With the same --run-id again, returns that run.")
    sm.add_argument("manifest")
    sm.add_argument("--spec", help="run spec, YAML or JSON")
    sm.add_argument("--name")
    sm.add_argument("--run-id", help="your own id, for an idempotent submit (e.g. from a scheduler)")
    _wait_args(sm, with_flag=True)

    for name, text in (("status", "show a run"), ("pause", "stop publishing a run"),
                       ("resume", "publish a paused run again"),
                       ("cancel", "cancel a run's remaining documents"),
                       ("retry-failed", "send a run's failed documents again")):
        c = sub.add_parser(name, help=text)
        c.add_argument("run_id", metavar="runId")
        c.add_argument("--json", action="store_true")
    w = sub.add_parser("wait", help="wait for a run to finish; exit 1 unless it succeeded")
    w.add_argument("run_id", metavar="runId")
    _wait_args(w)

    r = sub.add_parser("runs", help="list runs, newest first")
    r.add_argument("--status")
    r.add_argument("--limit", type=int, default=20)
    r.add_argument("--json", action="store_true")
    it = sub.add_parser("items", help="list a run's documents")
    it.add_argument("run_id", metavar="runId")
    it.add_argument("--status", help="e.g. failed")
    it.add_argument("--limit", type=int, default=100)
    it.add_argument("--offset", type=int, default=0)
    it.add_argument("--json", action="store_true")

    rp = sub.add_parser("report", help="show or save a run's report",
                        description="Without --format, print a summary. json: the summary; csv: every "
                                    "document; html: a page to read. Saved to -o, else printed.")
    rp.add_argument("run_id", metavar="runId")
    rp.add_argument("--format", choices=("json", "csv", "html"))
    rp.add_argument("-o", "--output", help="file to save to")

    args = parser.parse_args(argv)
    from . import logs

    # QAECHI_LOG_FORMAT=json|text and QAECHI_LOG_LEVEL (logs.py). stderr: stdout is for output.
    logs.setup(logging.INFO if args.command == "serve" else logging.WARNING)
    if args.command == "validate":
        return _validate(args)
    if args.command in ("crawl", "import-crawl"):
        return _crawl(args)
    if args.command == "serve":
        from .service import serve

        serve(args.host, args.port)
        return 0
    if args.command is None:
        parser.print_help()
        return 0
    from .client import BatchError

    if args.command == "submit":
        from .models import load_spec

        try:  # before connecting: a broken spec is for the caller to fix, not a server error
            args.spec_loaded = load_spec(args.spec)
        except (OSError, ValueError) as exc:
            print(f"spec {args.spec}: {spec_error_text(exc)}", file=sys.stderr)
            return 2
    try:
        return _client_command(args)
    except BatchError as exc:
        print(f"qaechi-batch: {exc}", file=sys.stderr)
        return 1 if exc.status in (404, 409) else 2
    except Exception as exc:  # noqa: BLE001 - connection refused, timeouts
        import httpx

        if isinstance(exc, (httpx.HTTPError, TimeoutError)):
            print(f"qaechi-batch: {exc}", file=sys.stderr)
            return 2
        raise


def _crawl_out(p: argparse.ArgumentParser) -> None:
    p.add_argument("--out", required=True, help="where snapshots go: a folder or s3://bucket/prefix/")
    p.add_argument("--manifest", required=True, help="the JSONL manifest to write (local or s3://)")
    p.add_argument("--source-root", help="write sources relative to the worker's source root "
                                         "(default: QAECHI_BATCH_SOURCE_ROOT; unset = absolute)")
    p.add_argument("--changes", help="write what is new, changed and gone since the last crawl over "
                                     "the same --out as JSONL (local or s3://)")
    p.add_argument("--json", action="store_true", help="print the counts as JSON")


def _crawl(args: argparse.Namespace) -> int:

    from . import config
    from .crawl import CrawlSpec, crawl, import_warc, load_crawl_spec, stats_json, stats_text

    try:
        spec = load_crawl_spec(args.spec) if args.spec else CrawlSpec()
    except (OSError, ValueError) as exc:
        print(f"spec {args.spec}: {spec_error_text(exc)}", file=sys.stderr)
        return 2
    root = args.source_root or config.source_root()
    try:
        if args.command == "crawl":
            stats = crawl(spec, args.out, args.manifest, source_root=root, changes=args.changes)
        else:
            stats = import_warc(args.warc, spec, args.out, args.manifest, source_root=root,
                                changes=args.changes)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"qaechi-batch {args.command}: {exc}", file=sys.stderr)
        return 2
    print(stats_json(stats) if args.json else stats_text(stats))
    print(f"manifest: {args.manifest}", file=sys.stderr)
    if args.changes:
        print(f"changes: {args.changes}", file=sys.stderr)
    return 0 if stats.pages + stats.attachments else 1


def _wait_args(p: argparse.ArgumentParser, with_flag: bool = False) -> None:
    if with_flag:
        p.add_argument("--wait", action="store_true", help="wait until the run finishes; exit 1 unless it succeeded")
    p.add_argument("--poll", type=float, default=10.0, help="seconds between checks (default 10)")
    p.add_argument("--timeout", type=float, help="give up waiting after this many seconds")
    p.add_argument("--json", action="store_true")


def spec_error_text(exc: Exception) -> str:
    """One line for a spec that could not be read: a missing file, bad syntax or a bad value."""
    from pydantic import ValidationError

    if isinstance(exc, ValidationError):
        first = exc.errors()[0]
        where = ".".join(str(part) for part in first["loc"]) or "spec"
        more = f" (and {exc.error_count() - 1} more)" if exc.error_count() > 1 else ""
        return f"{where}: {first['msg']}{more}"
    if isinstance(exc, FileNotFoundError):
        return "file not found"
    return str(exc)


def make_client(args: argparse.Namespace) -> Any:
    from .client import BatchClient

    return BatchClient(args.url)


def _client_command(args: argparse.Namespace) -> int:
    with make_client(args) as client:
        cmd = args.command
        if cmd == "submit":
            run = client.submit(args.manifest, args.spec_loaded, run_id=args.run_id, name=args.name)
            if not args.wait:
                _show(run, args.json)
                return 0
            return _follow(client, run.run_id, args)
        if cmd == "wait":
            return _follow(client, args.run_id, args)
        if cmd == "status":
            _show(client.get(args.run_id), args.json)
            return 0
        if cmd in ("pause", "resume", "cancel"):
            _show(getattr(client, cmd)(args.run_id), args.json)
            return 0
        if cmd == "retry-failed":
            n, run = client.retry_failed(args.run_id)
            if args.json:
                print(json.dumps({"retried": n, "run": _dump(run)}, indent=2))
            else:
                print(f"{n} failed document(s) sent again")
                _show(run, False)
            return 0
        if cmd == "runs":
            runs = client.runs(status=args.status, limit=args.limit)
            if args.json:
                print(json.dumps([_dump(r) for r in runs], indent=2))
            for r in [] if args.json else runs:
                print(f"{r.run_id}  {r.status:<24} {r.progress.done}/{r.total}  {r.name or ''}")
            return 0
        if cmd == "items":
            items = client.items(args.run_id, status=args.status, limit=args.limit, offset=args.offset)
            if args.json:
                print(json.dumps([i.model_dump(mode="json", by_alias=True) for i in items], indent=2,
                                 ensure_ascii=False))
            for i in [] if args.json else items:
                why = f"  {i.error_code or ''} {i.error or ''}".rstrip() if i.status == "failed" else ""
                print(f"{i.seq:>7}  {i.status:<10} a{i.attempt}  {i.document_id}{why}")
            return 0
        if cmd == "report":
            return _report(client, args)
    raise AssertionError(cmd)


def _report(client: Any, args: argparse.Namespace) -> int:
    from .report import format_text

    if args.format is None:
        text = format_text(client.report(args.run_id))
        if args.output:
            with open(args.output, "w", encoding="utf-8") as f:
                print(text, file=f)
        else:
            print(text)
    else:
        sys.stdout.flush()
        client.download_report(args.run_id, args.output or sys.stdout.buffer, format=args.format)
    if args.output:
        print(f"saved {args.output}", file=sys.stderr)
    return 0


def _follow(client: Any, run_id: str, args: argparse.Namespace) -> int:
    last: list[str] = []

    def progress(run: Any) -> None:
        line = _line(run)
        if not args.json and line != (last[-1] if last else None):
            print(line, file=sys.stderr, flush=True)
            last.append(line)

    run = client.wait(run_id, poll=args.poll, timeout=args.timeout, on_progress=progress)
    _show(run, args.json)
    return 0 if client.ok(run) else 1


def _dump(run: Any) -> dict[str, Any]:
    return run.model_dump(mode="json", by_alias=True)


def _line(run: Any) -> str:
    p = run.progress
    rate = f", {p.rate_per_minute:g}/min" if p.rate_per_minute else ""
    eta = f", about {_duration(p.eta_seconds)} left" if p.eta_seconds else ""
    return f"{run.run_id}: {run.status}, {p.done}/{run.total} done{rate}{eta}"


def _duration(seconds: int) -> str:
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 5400:
        return f"{round(seconds / 60)} min"
    return f"{seconds / 3600:.1f} h"


def _show(run: Any, as_json: bool) -> None:
    if as_json:
        print(json.dumps(_dump(run), indent=2, ensure_ascii=False))
        return
    print(_line(run))
    counts = ", ".join(f"{k} {v}" for k, v in sorted(run.counts.items()))
    if counts:
        print(f"  {counts}")
    if run.invalid or run.duplicates:
        print(f"  manifest: {run.invalid} invalid row(s), {run.duplicates} duplicate(s) left out")
    if run.error:
        print(f"  error: {run.error}")


def _validate(args: argparse.Namespace) -> int:
    from .manifest import Manifest
    from .models import load_spec
    from .validate import format_text, validate

    try:
        spec = load_spec(args.spec)
    except (OSError, ValueError) as exc:  # missing file, YAML/JSON syntax, ValidationError
        print(f"spec {args.spec}: {spec_error_text(exc)}", file=sys.stderr)
        return 2
    report = validate(Manifest(args.manifest, spec, args.source_root), sample=max(0, args.sample))
    print(json.dumps(report.to_json(), ensure_ascii=False, indent=2) if args.json else format_text(report))
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
