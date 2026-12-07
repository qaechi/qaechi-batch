"""Run reports: a summary (JSON), every document (CSV) and a page to read (HTML).

    GET /runs/{runId}/report?format=json|csv|html     built from the database at any time
    QAECHI_BATCH_REPORT_URI=s3://bucket/reports       also written when a run finishes:
        {uri}/{runId}/report.json, items.csv, report.html   (the run's reportUri)

The summary holds the run, its counts, failures grouped by errorCode, counts per docType and the
failed documents (the first MAX_FAILURES). The CSV has one row per document, read from the
database in batches, so a run of millions of documents fits in flat memory.

format_text() and render_html() work on the summary alone: the client CLI uses them without the
server extra.
"""

from __future__ import annotations

import csv
import html
import io
import json
import logging
import os
import tempfile
import time
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from typing import Any

from . import telemetry

log = logging.getLogger("qaechi.batch.report")

REPORT_VERSION = "1"
FORMATS = ("json", "csv", "html")
MAX_FAILURES = 10_000          # in report.json; items.csv has all of them
HTML_FAILURES = 500
CSV_COLUMNS = ("seq", "documentId", "source", "docType", "status", "attempt", "jobId", "resultId",
               "groundedness", "errorCode", "error", "publishedAt", "finishedAt", "sourceUrl")
FILES = {"json": "report.json", "csv": "items.csv", "html": "report.html"}
MEDIA_TYPES = {"json": "application/json", "csv": "text/csv; charset=utf-8",
               "html": "text/html; charset=utf-8"}


# -- building ------------------------------------------------------------------------------------

def summary(store: Any, run_id: str, *, now: datetime | None = None) -> dict[str, Any] | None:
    """The report as a JSON-ready dict, None for an unknown run."""
    run = store.get_run(run_id)
    if run is None:
        return None
    with store.tx() as conn:
        errors = conn.execute(
            "SELECT error_code, count(*) AS n, min(error) AS example FROM qaechi_batch_items "
            "WHERE run_id = %s AND status = 'failed' GROUP BY error_code ORDER BY n DESC, error_code",
            (run_id,)).fetchall()
        doc_types = conn.execute(
            "SELECT request->>'docType' AS doc_type, status, count(*) AS n FROM qaechi_batch_items "
            "WHERE run_id = %s GROUP BY 1, 2", (run_id,)).fetchall()
        retried = conn.execute(
            "SELECT count(*) AS n FROM qaechi_batch_items WHERE run_id = %s AND attempt > 1",
            (run_id,)).fetchone()["n"]
        failures = conn.execute(
            "SELECT seq, document_id, request->>'source' AS source, request->>'docType' AS doc_type, "
            "request->>'sourceUrl' AS source_url, "
            "error_code, error, attempt FROM qaechi_batch_items WHERE run_id = %s AND status = 'failed' "
            "ORDER BY seq LIMIT %s", (run_id, MAX_FAILURES + 1)).fetchall()

    by_type: dict[str, dict[str, int]] = {}
    for r in doc_types:
        row = by_type.setdefault(r["doc_type"] or "", {"total": 0})
        row["total"] += r["n"]
        row[r["status"]] = row.get(r["status"], 0) + r["n"]
    failed = run.counts.get("failed", 0)
    duration = None
    if run.started_at is not None:
        end = run.finished_at or now or datetime.now(timezone.utc)
        duration = round((end - run.started_at).total_seconds())
    return {
        "reportVersion": REPORT_VERSION,
        "generatedAt": (now or datetime.now(timezone.utc)).isoformat(),
        "run": run.model_dump(mode="json", by_alias=True),
        "durationSeconds": duration,
        "failedShare": round(failed / run.total, 6) if run.total else 0.0,
        "retried": retried,
        "errors": [{"errorCode": e["error_code"], "count": e["n"], "example": _clip(e["example"])}
                   for e in errors],
        "docTypes": [{"docType": k or None, **v} for k, v in sorted(by_type.items())],
        "failures": [{"seq": f["seq"], "documentId": f["document_id"], "source": f["source"],
                      "sourceUrl": f["source_url"], "docType": f["doc_type"], "errorCode": f["error_code"], "error": _clip(f["error"]),
                      "attempt": f["attempt"]} for f in failures[:MAX_FAILURES]],
        "failuresTruncated": len(failures) > MAX_FAILURES,
    }


def csv_chunks(store: Any, run_id: str, *, batch: int = 2000) -> Iterator[str]:
    """items.csv as text chunks, in manifest order, with a server-side cursor."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(CSV_COLUMNS)
    with store.tx() as conn:
        cur = conn.cursor(name="qaechi_batch_report")
        cur.itersize = batch
        cur.execute(
            "SELECT seq, document_id, request->>'source' AS source, request->>'docType' AS doc_type, "
            "status, attempt, job_id, result_id, groundedness, error_code, error, published_at, finished_at, "
            "request->>'sourceUrl' AS source_url "
            "FROM qaechi_batch_items WHERE run_id = %s ORDER BY seq", (run_id,))
        for n, r in enumerate(cur, 1):
            writer.writerow([r["seq"], r["document_id"], r["source"], r["doc_type"], r["status"],
                             r["attempt"], r["job_id"], r["result_id"], r["groundedness"], r["error_code"],
                             r["error"], _iso(r["published_at"]), _iso(r["finished_at"]), r["source_url"]])
            if n % batch == 0:
                yield out.getvalue()
                out.seek(0)
                out.truncate()
        cur.close()
    if out.tell():
        yield out.getvalue()


def _iso(value: datetime | None) -> str:
    return value.isoformat() if value else ""


def _clip(text: str | None, n: int = 500) -> str | None:
    return text if text is None or len(text) <= n else text[: n - 1] + "…"


# -- text and HTML -------------------------------------------------------------------------------

def format_text(report: dict[str, Any]) -> str:
    run = report["run"]
    lines = [f"run       {run['runId']}{'  ' + run['name'] if run.get('name') else ''}",
             f"status    {run['status']}",
             f"manifest  {run['manifest']}"]
    done = run["progress"]["done"]
    lines.append(f"documents {done}/{run['total']} done" + (
        f" in {_duration(report['durationSeconds'])}" if report.get("durationSeconds") is not None else ""))
    if run["counts"]:
        lines.append("          " + ", ".join(f"{k} {v}" for k, v in sorted(run["counts"].items())))
    if run["invalid"] or run["duplicates"]:
        lines.append(f"manifest  {run['invalid']} invalid row(s), {run['duplicates']} duplicate(s) left out")
    if report["retried"]:
        lines.append(f"retried   {report['retried']} document(s) needed more than one attempt")
    threshold = run["spec"].get("failThreshold", 0.02)
    lines.append(f"failed    {report['failedShare']:.2%} (threshold {threshold:.2%})")
    for e in report["errors"]:
        lines.append(f"  {e['count']:>7}  {e['errorCode'] or '(no code)'}  {e['example'] or ''}".rstrip())
    if run.get("error"):
        lines.append(f"error     {run['error']}")
    if run.get("reportUri"):
        lines.append(f"report    {run['reportUri']}")
    return "\n".join(lines)


def _duration(seconds: int) -> str:
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 5400:
        return f"{round(seconds / 60)} min"
    return f"{seconds / 3600:.1f} h"


_CSS = """
body{font:14px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;margin:2rem auto;max-width:72rem;
padding:0 1rem;color:#1f2328}
h1{font-size:1.4rem;margin:0 0 .25rem}h2{font-size:1.05rem;margin:2rem 0 .5rem}
.muted{color:#656d76}.status{display:inline-block;padding:.1rem .6rem;border-radius:1rem;
font-weight:600;background:#eaeef2}
.succeeded{background:#dafbe1;color:#116329}.completed_with_failures,.failed{background:#ffebe9;color:#a40e26}
.cancelled{background:#fff8c5;color:#7d4e00}
.cards{display:flex;flex-wrap:wrap;gap:.75rem;margin:1rem 0}
.card{border:1px solid #d0d7de;border-radius:.5rem;padding:.6rem 1rem;min-width:8rem}
.card b{display:block;font-size:1.3rem}
table{border-collapse:collapse;width:100%}th,td{text-align:left;padding:.3rem .6rem;
border-bottom:1px solid #d0d7de;vertical-align:top}th{background:#f6f8fa}
td.n,th.n{text-align:right}code{font-size:.9em}
"""


def render_html(report: dict[str, Any]) -> str:
    e = html.escape
    run = report["run"]
    counts = run["counts"]
    title = f"qaechi-batch run {run['runId']}"
    out = [f"<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>{e(title)}</title>",
           f"<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><style>{_CSS}</style>"
           "</head><body>",
           f"<h1>{e(run.get('name') or run['runId'])}</h1>",
           f"<p><span class=\"status {e(run['status'])}\">{e(run['status'])}</span> "
           f"<span class=\"muted\">run <code>{e(run['runId'])}</code>, manifest <code>{e(run['manifest'])}"
           f"</code></span></p>"]
    duration = report.get("durationSeconds")
    cards = [("documents", run["total"]), ("succeeded", counts.get("succeeded", 0)),
             ("failed", counts.get("failed", 0)), ("skipped", counts.get("skipped", 0)),
             ("retried", report["retried"]), ("failed share", f"{report['failedShare']:.2%}"),
             ("duration", _duration(duration) if duration is not None else "-")]
    if counts.get("cancelled"):
        cards.insert(4, ("cancelled", counts["cancelled"]))
    out.append("<div class=\"cards\">" + "".join(
        f"<div class=\"card\"><b>{e(str(v))}</b><span class=\"muted\">{e(k)}</span></div>" for k, v in cards)
        + "</div>")
    meta = [("created", run["createdAt"]), ("started", run.get("startedAt")),
            ("finished", run.get("finishedAt")),
            ("fail threshold", f"{run['spec'].get('failThreshold', 0.02):.2%}"),
            ("incremental", "yes" if run["spec"].get("incremental") else "no"),
            ("manifest rows left out", f"{run['invalid']} invalid, {run['duplicates']} duplicate"),
            ("report generated", report["generatedAt"])]
    if run.get("error"):
        meta.insert(0, ("error", run["error"]))
    out.append("<table>" + "".join(f"<tr><th>{e(k)}</th><td>{e(str(v or '-'))}</td></tr>" for k, v in meta)
               + "</table>")

    if report["errors"]:
        out.append("<h2>Failures by error code</h2><table><tr><th>errorCode</th><th class=\"n\">documents"
                   "</th><th>example</th></tr>")
        out += [f"<tr><td><code>{e(x['errorCode'] or '(none)')}</code></td><td class=\"n\">{x['count']}</td>"
                f"<td>{e(x['example'] or '')}</td></tr>" for x in report["errors"]]
        out.append("</table>")
    if report["docTypes"]:
        statuses = ("succeeded", "failed", "skipped", "cancelled", "pending", "published")
        shown = [s for s in statuses if any(t.get(s) for t in report["docTypes"])]
        out.append("<h2>By document type</h2><table><tr><th>docType</th><th class=\"n\">total</th>"
                   + "".join(f"<th class=\"n\">{s}</th>" for s in shown) + "</tr>")
        out += [f"<tr><td>{e(t['docType'] or '-')}</td><td class=\"n\">{t['total']}</td>"
                + "".join(f"<td class=\"n\">{t.get(s, 0)}</td>" for s in shown) + "</tr>"
                for t in report["docTypes"]]
        out.append("</table>")
    failures = report["failures"]
    if failures:
        more = len(failures) > HTML_FAILURES or report["failuresTruncated"]
        out.append("<h2>Failed documents</h2>"
                   + (f"<p class=\"muted\">The first {min(len(failures), HTML_FAILURES)}; items.csv has all."
                      "</p>" if more else ""))
        out.append("<table><tr><th class=\"n\">row</th><th>documentId</th><th>source</th><th>errorCode</th>"
                   "<th class=\"n\">attempts</th><th>error</th></tr>")
        out += [f"<tr><td class=\"n\">{f['seq']}</td><td>{e(f['documentId'])}</td><td>{_source_cell(f)}"
                f"</td><td><code>{e(f['errorCode'] or '')}</code></td><td class=\"n\">{f['attempt']}</td>"
                f"<td>{e(f['error'] or '')}</td></tr>" for f in failures[:HTML_FAILURES]]
        out.append("</table>")
    if run["problems"]:
        out.append("<h2>Manifest rows left out</h2><table><tr><th class=\"n\">row</th><th>why</th></tr>")
        out += [f"<tr><td class=\"n\">{p.get('seq')}</td><td>{e(str(p.get('message')))}</td></tr>"
                for p in run["problems"]]
        out.append("</table>")
    out.append("<p class=\"muted\">qaechi-batch report " + e(REPORT_VERSION) + "</p></body></html>")
    return "\n".join(out)


def _source_cell(failure: dict[str, Any]) -> str:
    """The source, linked to the page it came from when the row has an http(s) sourceUrl."""
    source = html.escape(failure.get("source") or "")
    url = failure.get("sourceUrl") or ""
    if not url.lower().startswith(("http://", "https://")):
        return source
    return (f"<a href=\"{html.escape(url, quote=True)}\" rel=\"noopener noreferrer\">"
            f"{source or html.escape(url)}</a>")


# -- writing -------------------------------------------------------------------------------------

def write_report(store: Any, run_id: str, base_uri: str) -> str:
    """Write report.json, items.csv and report.html under {base_uri}/{run_id}/ and set the run's
    reportUri to that folder. Writing again replaces the files."""
    report = summary(store, run_id)
    if report is None:
        raise KeyError(run_id)
    folder = base_uri.rstrip("/") + f"/{run_id}/"
    with tempfile.TemporaryDirectory(prefix="qb-report-") as tmp:
        paths = {fmt: os.path.join(tmp, name) for fmt, name in FILES.items()}
        report["run"]["reportUri"] = folder
        with open(paths["json"], "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)
        with open(paths["csv"], "w", encoding="utf-8", newline="") as f:
            for chunk in csv_chunks(store, run_id):
                f.write(chunk)
        with open(paths["html"], "w", encoding="utf-8") as f:
            f.write(render_html(report))
        # The CSV and HTML first: report.json last marks a complete report.
        for fmt in ("csv", "html", "json"):
            _put(paths[fmt], folder + FILES[fmt], MEDIA_TYPES[fmt])
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_runs SET report_uri = %s WHERE run_id = %s", (folder, run_id))
    log.info("run %s: report written to %s", run_id, folder)
    return folder


def _put(path: str, uri: str, media_type: str) -> None:
    if uri.startswith("s3://"):
        from .manifest import _split_s3, s3_client

        bucket, key = _split_s3(uri)
        s3_client().upload_file(path, bucket, key, ExtraArgs={"ContentType": media_type})
        return
    target = uri.removeprefix("file://")
    os.makedirs(os.path.dirname(target), exist_ok=True)
    tmp = f"{target}.{os.getpid()}.tmp"
    with open(path, "rb") as src, open(tmp, "wb") as dst:
        while block := src.read(1 << 20):
            dst.write(block)
    os.replace(tmp, target)


def pending_reports(store: Any, limit: int = 10) -> list[str]:
    """Finished runs without a report, oldest first."""
    with store.tx() as conn:
        rows = conn.execute(
            "SELECT run_id FROM qaechi_batch_runs WHERE report_uri IS NULL AND finished_at IS NOT NULL "
            "AND status IN ('succeeded', 'completed_with_failures', 'cancelled', 'failed') "
            "ORDER BY finished_at LIMIT %s", (limit,)).fetchall()
    return [r["run_id"] for r in rows]


def report_once(store: Any, base_uri: str, *, held: dict[str, float] | None = None,
                retry_after: float = 600.0, clock: Callable[[], float] = time.monotonic) -> list[str]:
    """Write the reports of finished runs. A run whose report could not be written is tried again
    after `retry_after` seconds (`held` remembers when). Returns the runs written."""
    held = {} if held is None else held
    written = []
    for run_id in pending_reports(store):
        if held.get(run_id, 0) > clock():
            continue
        try:
            write_report(store, run_id, base_uri)
            held.pop(run_id, None)
            written.append(run_id)
            telemetry.report("written")
        except Exception:  # noqa: BLE001 - S3 away, permissions: logged and tried again later
            log.exception("run %s: report not written, trying again in %.0fs", run_id, retry_after)
            held[run_id] = clock() + retry_after
            telemetry.report("failed")
    return written


def report_loop(store: Any, base_uri: str, stop: Callable[[], bool], *, interval: float = 15.0) -> None:
    held: dict[str, float] = {}
    while not stop():
        report_once(store, base_uri, held=held)
        deadline = time.monotonic() + interval
        while not stop() and time.monotonic() < deadline:
            time.sleep(min(1.0, interval))
