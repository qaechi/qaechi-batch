# qaechi-batch

Run [qaechi](https://qaechi.github.io/) document extraction over thousands of files as one **run**:
a manifest in, one parser job per document out, with progress, retries, timeouts and a report at
the end. Built on the same Kafka topics as the parser's queue mode, so the workers you already run
do the work.

[한국어](README.ko.md) | [How the modules fit together](https://qaechi.github.io/modules/)

> **Status: 0.x.** The HTTP API, the run spec and the report format may still change before 1.0.

```text
manifest ──▶ qaechi-batch serve ──jobs──▶ qaechi.parse.jobs ──▶ qaechi-parser worker × N
 (S3, file)        │   ▲                                               │
                   │   └───────────── qaechi.parse.results ◀───────────┘
                   └──▶ PostgreSQL (runs, items) ──▶ report (JSON, CSV, HTML)
```

## Install

```bash
pip install qaechi-batch              # client and CLI: submit, status, wait
pip install "qaechi-batch[server]"    # the coordinator: qaechi-batch serve
pip install "qaechi-batch[s3]"        # manifests and reports in S3 or MinIO
pip install "qaechi-batch[crawl]"     # sitemaps for crawl, WARC files for import-crawl
```

The default install has no Kafka or database drivers, so callers such as Airflow workers stay light.

## Commands

| Command | |
|---|---|
| `qaechi-batch serve [--host] [--port]` | the coordinator: HTTP API (port 3200), publishing, result tracking, timeouts |
| `qaechi-batch validate <manifest>` | check a manifest without publishing (see below) |
| `qaechi-batch crawl --spec --out --manifest`, `import-crawl <warc>` | web pages into a manifest (see [Web pages](#web-pages)) |
| `qaechi-batch submit <manifest> [--spec] [--run-id] [--wait]` | start a run; with `--wait`, exit 1 unless it succeeded |
| `qaechi-batch status`, `wait`, `pause`, `resume`, `cancel`, `retry-failed` `<runId>` | follow and control a run |
| `qaechi-batch runs`, `items <runId> [--status failed]` | list runs, list a run's documents |
| `qaechi-batch report <runId> [--format json\|csv\|html] [-o file]` | the run's report: a summary, or a file (see [Reports](#reports)) |

The client commands talk to `QAECHI_BATCH_URL` (default `http://127.0.0.1:3200`) with
`QAECHI_INTERNAL_TOKEN`, and `--json` prints machine-readable output. The coordinator reads the
manifest, so give a path or `s3://` URI it can reach. Submitting again with the same `--run-id`
returns that run, so a scheduler can retry its task safely.

```console
$ qaechi-batch submit s3://docs/runs/2019.jsonl.gz --spec spec.yaml --run-id archive-2019 --wait
archive-2019: running, 1200/48210 done, 410/min, about 1.9 h left
...
archive-2019: succeeded, 48210/48210 done, 402/min
  failed 37, succeeded 48173
```

From Python (default install):

```python
from qaechi.batch.client import BatchClient

with BatchClient() as batch:
    run = batch.submit("s3://docs/runs/2019.jsonl.gz", {"defaults": {"docType": "contract"}},
                       run_id="archive-2019")
    run = batch.wait(run.run_id)
    if not batch.ok(run):
        raise SystemExit(f"{run.run_id}: {run.status}")
```

### HTTP API

Every route but `/health` needs the header `X-Internal-Token`. Keep the API on an internal network.

| Method | Path | |
|---|---|---|
| POST | `/runs` | `{manifest, spec, runId?, name?}`: 202 and the run (`ingesting`), 200 if that runId exists, 409 if it exists with another manifest or spec |
| GET | `/runs`, `/runs/{runId}` | status, counts by item status, progress (rate per minute, estimated time left) |
| GET | `/runs/{runId}/items?status=failed&limit&offset` | documents in manifest order |
| GET | `/runs/{runId}/report?format=json\|csv\|html` | the report, built now (a running run gives the report so far) |
| POST | `/runs/{runId}/pause`, `/resume`, `/cancel`, `/retry-failed` | control; 409 if the run's state does not allow it |
| GET | `/health` | database and background loops; 503 when one is down |

## Manifests

A manifest lists the documents of a run. Rows are read as a stream, so millions of rows are fine.

```jsonl
{"documentId": "contract-2019-0001", "source": "archive/2019/0001.pdf", "docType": "contract"}
{"documentId": "inv-77", "source": "archive/inv/77.pdf", "docType": "invoice", "period": "2019-03", "etag": "9b2c..."}
```

| Form | |
|---|---|
| `.jsonl` (recommended) | one parser job request per line, camelCase |
| `.csv` | a header row with `documentId`, `source`, `docType`, `lines`, `period`, `sourceKind`, `requestedBy`, `sourceUrl`, `etag`, `sha256`; `fields` come from the spec |
| `.jsonl.gz`, `.csv.gz` | gzip |
| `s3://bucket/prefix/`, `dir:/path` | a folder: every file is a row, `documentId` is its path, the spec's `rules` fill the rest |

Manifests can be local files or `s3://` (extra `s3`; MinIO or R2 with `QAECHI_S3_ENDPOINT_URL`).
`etag` or `sha256` is optional and lets incremental runs skip unchanged documents.

`source` is relative to the parser worker's source root, as in the job contract. Set
`QAECHI_BATCH_SOURCE_ROOT` to the same root (`s3://docs/archive` or `/data/docs`) and absolute
sources such as `s3://docs/archive/2019/1.pdf` are made relative to it; rows outside it are rejected.

A run spec holds what every document shares (YAML or JSON):

```yaml
name: archive-2019
defaults:                 # filled in where a row has nothing
  docType: contract
  fields: [{name: party_a}, {name: signed_on, kind: date}]
rules:                    # folders: the first matching glob wins
  - match: "invoices/**/*.pdf"
    docType: invoice
    lines: true
  - match: "**/*.tmp"
    skip: true
retry: {maxAttempts: 3, onTimeout: true}
maxInFlight: 500
timeoutSeconds: 2100
failThreshold: 0.02
```

Check a manifest before running it:

```console
$ qaechi-batch validate s3://docs/runs/2019.jsonl.gz --spec spec.yaml
manifest  s3://docs/runs/2019.jsonl.gz (jsonl)
rows      48210
docTypes  contract 41877, invoice 6333
sources   20/20 sampled sources exist
OK
```

It reads every row, reports invalid rows with their line numbers and duplicate `documentId`s, and
checks that a sample of sources exists (`--sample`, default 20). Exit code 1 on any problem;
`--json` for scripts.

## Web pages

The parser reads only stored files and never fetches a URL. `crawl` is the step before a run: it
saves pages and their linked attachments to the source store and writes a manifest.

```bash
qaechi-batch crawl --spec crawl.yaml --out s3://docs/crawl/ --manifest s3://docs/runs/site.jsonl \
  --changes s3://docs/runs/site-changes.jsonl
qaechi-batch submit s3://docs/runs/site.jsonl --spec run.yaml --wait
```

```yaml
seeds: [https://intranet.example.com/notice/list]
sitemaps: [https://intranet.example.com/sitemap.xml]   # extra `crawl`
scope:
  hosts: [intranet.example.com]     # never leaves these hosts (default: the seeds' hosts)
  include: ["^/notice/"]            # regular expressions on path?query
  exclude: ["/print/"]
  maxDepth: 3
  maxPages: 5000
attachments: [.pdf, .xlsx, .pptx, .docx, .hwpx]   # the default; .hwpx needs qaechi-parser 2.10.0+
downloads: ["(?i)file_?down", "(?i)download\\.(do|php|jsp|aspx?)"]   # the default
links:                              # links written as script calls; the script is never run
  - match: "fn_view\\('(\\d+)'\\)"     # found in href="javascript:..." and onclick
    url: "/notice/view?id={1}"      # {1}, {2} or {name}: the groups of match
defaults: {docType: page}
rules:                              # the first match on path?query wins; skip: true leaves it out
  - match: "^/notice/view"
    docType: notice
fetch:
  perHostRps: 1                     # at most 10
  timeoutSeconds: 30
  userAgent: "qaechi-batch/{version} (+https://intranet.example.com/contact)"
  respectRobots: true
  allowPrivateNetworks: false       # true for an intranet; only then may respectRobots be false
```

- Each document is saved as `{out}/{host}/{sha1 of the URL}.html` (or the attachment's extension)
  with a `.meta.json` holding the URL, final URL, status, ETag, Last-Modified and Content-Type.
- Manifest rows carry `documentId` (the URL hash), `source`, `sourceUrl`, `sourceKind` (the host),
  `docType` from the rules, and `sha256`: the hash of the page's visible text, so a page whose only
  change is a timestamp or token in a script does not run again in an incremental run.
- Files are recognised even when the URL does not name them. A link whose path?query matches
  `downloads` (eGovFramework `FileDown.do?atchFileId=...` and the like) is fetched as a file from
  any path of the scope's hosts, and a page link that answers with a file is kept too. The kind
  comes from the URL, then the Content-Disposition file name, then a specific Content-Type, then
  the first bytes (PDF; HWPX, DOCX, XLSX and PPTX by the parts inside the ZIP). Only kinds listed
  in `attachments` are kept.
- `links` turns script links into URLs: where `match` is found in an `href="javascript:..."` or an
  `onclick` (on any element, a table row included), `url` with the groups filled in is followed.
  Values are percent-encoded. Links with `rel="nofollow"` are not followed.
- A crawl over the same `--out` asks with If-None-Match / If-Modified-Since and keeps the stored copy
  on 304. Results link back to the page: `Extraction.sourceUrl`, and `provenance.locator` per value.
- Polite by default: robots.txt with Crawl-delay, one request per second per host, Retry-After on
  429 and 503, a host is given up after five failures in a row, `noindex` and `nofollow` are honoured.
- Safe by default: http and https only; loopback, private, link-local and cloud metadata addresses
  are refused, checked again on every redirect, and the connection goes to the checked address.
  Redirects never leave the scope's hosts. Logs carry URLs, status codes and sizes, never content.
- `--source-root` (or `QAECHI_BATCH_SOURCE_ROOT`) writes sources relative to the worker's root.

What changed since the last crawl: every crawl compares its documents with the previous crawl over
the same `--out` (kept in `{out}/_crawl/state.json`) and prints the counts. `--changes <file>`
writes one JSONL row per difference:

```json
{"change": "changed", "sourceUrl": "https://intranet.example.com/notice/view?id=7",
 "documentId": "…", "docType": "notice", "source": "…", "sha256": "…", "previousSha256": "…"}
```

| `change` | When |
|---|---|
| `new` | not in the previous crawl (the first crawl reports every document as new) |
| `changed` | its `sha256` differs: the visible text of a page, the bytes of a file |
| `gone` | the site answered 404 or 410 (`reason: status_404`), or a complete crawl no longer reached it (`reason: not_in_crawl`: unlinked, now noindex, or left out by a rule) |

A crawl that stopped early (`maxPages` reached, a host given up, network errors, 429 or 5xx
answers) prints a warning and reports `"complete": false`: documents it did not reach stay in the
state and are compared again next time instead of being reported as gone. Use one `--out` per crawl
spec. `import-crawl` takes `--changes` too.

From another crawler: `qaechi-batch import-crawl crawl.warc.gz --out ... --manifest ...` keeps the
status-200 responses of a WARC file (extra `crawl`), with the same scope, downloads, links, rules
and defaults when `--spec` is given. A folder of saved pages plus a URL list works as an ordinary CSV manifest with a
`sourceUrl` column.

Before crawling a site, check that you may: its terms of use, robots.txt, copyright and the
personal data the pages hold. Crawl intranets, wikis, public notices and pages you have rights to;
pages behind a login and pages that need JavaScript to draw are not read.

## Retries and control

| When | What happens |
|---|---|
| A job fails with a retryable `errorCode` (`timeout`, `rate_limited`, `upstream_error`, `internal`, or one not known yet) | Sent again with a new job ID after 30 s, 2 min, then 8 min, up to `retry.maxAttempts` |
| A job fails for good (`source_not_found`, `source_too_large`, `unsupported_format`, `invalid_request`, `max_attempts`) | Failed at once |
| No result within `timeoutSeconds` | Retried if `retry.onTimeout`, else failed with `timeout` |
| An earlier attempt succeeds after all | Counted: the document is done |

Parsers before 2.6 send no `errorCode`; the error text is used instead, and anything unclear is
retried. A run ends when nothing is pending or on the topic: `succeeded` while the failed share
stays within `failThreshold`, otherwise `completed_with_failures`.

**Pause** stops publishing; jobs already on the topic still finish. **Cancel** drops pending
documents and waits for the jobs on the topic (`cancelling`, then `cancelled`): Kafka messages
cannot be taken back. **Retry failed** sends the failed documents again with fresh attempts and
reopens a finished run.

## Reports

Every run has a report, from `qaechi-batch report <runId>`, `BatchClient.report()` or
`GET /runs/{runId}/report`:

| Format | |
|---|---|
| `json` | the summary: the run and its counts, failed share against `failThreshold`, failures grouped by `errorCode` with an example, counts per `docType`, the failed documents (the first 10,000) |
| `csv` | every document in manifest order: `seq`, `documentId`, `source`, `docType`, `status`, `attempt`, `jobId`, `resultId`, `groundedness`, `errorCode`, `error`, times |
| `html` | one page to read or attach: the summary, failures by code and type, the first 500 failed documents |

```console
$ qaechi-batch report archive-2019
run       archive-2019
status    completed_with_failures
documents 48210/48210 done in 2.0 h
          failed 1197, skipped 1000, succeeded 46013
failed    2.48% (threshold 2.00%)
     1100  source_not_found  SourceError: source not found: 2019/0012.pdf
       97  unsupported_format  ValueError: unsupported format: .xyz
report    s3://reports/batch/archive-2019/
$ qaechi-batch report archive-2019 --format csv -o failed.csv
```

With `QAECHI_BATCH_REPORT_URI` set (`s3://bucket/prefix` or a folder), the coordinator also writes
`report.json`, `items.csv` and `report.html` to `{uri}/{runId}/` when a run finishes, and sets the
run's `reportUri`. A report that cannot be written is tried again ten minutes later. Retry failed
reopens a run, and its report is written again when it ends again.

## Incremental runs

With `incremental: true` in the spec, a document that has not changed since its last successful
extraction is not sent again. It is `skipped` and keeps that extraction's `resultId`:

```yaml
incremental: true
```

A document counts as unchanged when its `documentId`, its `etag` or `sha256`, and its job request
(`docType`, `fields`, `lines`, `source`, ...) are all the same as at that success. Rows without
`etag` or `sha256` always run, and so does every document after a change to the fields asked for.
Folder manifests on S3 carry each object's ETag, so a nightly run over a bucket only sends new
and changed files. Successes of every run, incremental or not, are remembered
(`qaechi_batch_documents`), so the first incremental run can already skip.

## Metrics

With the `otel` extra and `OTEL_EXPORTER_OTLP_ENDPOINT` set, `serve` sends OpenTelemetry metrics
over OTLP/HTTP, like qaechi-parser (`QAECHI_OTEL=off` turns them off, `on` uses the SDK defaults).
No metric carries a runId, so the number of series stays small; per-run numbers are in the API
and the reports.

| Metric (Prometheus name) | |
|---|---|
| `qaechi_batch_jobs_published_total` | jobs sent to the job topic |
| `qaechi_batch_results_total{outcome}` | result events: `succeeded`, `retry`, `failed`, `stale`, `late`, `unknown` |
| `qaechi_batch_timeouts_total{outcome}` | jobs without a result in time: `retry` or `failed` |
| `qaechi_batch_runs_finished_total{status}` | runs that ended, by final status |
| `qaechi_batch_run_duration_seconds{status}` | histogram, start to end of a run |
| `qaechi_batch_reports_total{outcome}` | reports `written` or `failed` |
| `qaechi_batch_loop_restarts_total{loop}` | a background loop crashed and was restarted |
| `qaechi_batch_runs{status}` | gauge: runs not finished yet |
| `qaechi_batch_items_open{status}` | gauge: `pending` and `published` documents of those runs |

## Container image

```bash
docker run -p 127.0.0.1:3200:3200 --env-file .env ghcr.io/qaechi/batch:0.2
```

Built from the PyPI release of the same version with every extra (`all`), for linux/amd64 and
linux/arm64, running as a non-root user (uid 10001). Tags: `0.2.x` and `0.2` point to the newest
build. `0.2.x-r1` never changes; a rebuild on a newer base image gets the next revision
(`-r2`). There is no `latest`.

Every image is signed with cosign (keyless) and carries build provenance and an SBOM:

```bash
cosign verify ghcr.io/qaechi/batch:0.2 \
  --certificate-identity https://github.com/qaechi/qaechi-batch/.github/workflows/image.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/qaechi/batch:0.2 --repo qaechi/qaechi-batch
```

To build from this checkout: `docker build -t qaechi-batch .` (`--build-arg EXTRAS=...` to choose the
extras). For the whole stack (Kafka, PostgreSQL, parser workers, sink, batch, Grafana) use
[qaechi-stack](https://github.com/qaechi/qaechi-stack).

## Logs

`serve` logs every status change of a run (`ingesting -> running`, `running -> paused`, ... finished)
with its run ID, so one run can be followed from start to end. Plain text by default; with
`QAECHI_LOG_FORMAT=json` every line is one JSON object with
[ECS](https://www.elastic.co/docs/reference/ecs) field names, and the HTTP access lines use the same
format:

```json
{"@timestamp": "2026-12-05T08:10:00.004Z", "log.level": "info", "log.logger": "qaechi.batch.results",
 "message": "run nightly: running -> paused", "service.name": "qaechi-batch", "service.version": "0.3.0",
 "process.pid": 9, "run.id": "nightly", "run.status": "paused"}
```

Lines about one document also carry `job.id` and `document.id`. Logs go to stderr (stdout is for
command output) and never contain document text or extracted values.

## Settings

| Variable | Default | |
|---|---|---|
| `QAECHI_BATCH_DATABASE_URL` | `QAECHI_DATABASE_URL` | PostgreSQL for runs and items (tables `qaechi_batch_*`, created on start) |
| `QAECHI_KAFKA_BOOTSTRAP_SERVERS` | | brokers, the same as the parser's |
| `QAECHI_KAFKA_TOPIC_JOBS` | `qaechi.parse.jobs` | where jobs are published |
| `QAECHI_KAFKA_TOPIC_RESULTS` | `qaechi.parse.results` | where results are read |
| `QAECHI_BATCH_MAX_IN_FLIGHT` | `1000` | jobs on the topic at once over all runs; each run also has `maxInFlight` |
| `QAECHI_BATCH_SOURCE_ROOT` | | the worker's source root, for absolute sources, folders and `validate` |
| `QAECHI_S3_ENDPOINT_URL` | | MinIO, R2 or another S3-compatible store |
| `QAECHI_KAFKA_CONF_*` | | any librdkafka setting, e.g. SASL |
| `QAECHI_BATCH_GROUP_ID` | `qaechi-batch` | consumer group for result events |
| `QAECHI_INTERNAL_TOKEN` | | required by `serve`; the client sends it |
| `QAECHI_BATCH_URL` | `http://127.0.0.1:3200` | where the client and CLI find the coordinator |
| `QAECHI_BATCH_REPORT_URI` | | where reports of finished runs are written: `s3://bucket/prefix` or a folder |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP/HTTP collector for metrics (extra `otel`); `OTEL_SERVICE_NAME` defaults to `qaechi-batch` |
| `QAECHI_LOG_FORMAT` | `text` | `json`: one JSON object per line ([logs](#logs)) |
| `QAECHI_LOG_LEVEL` | `info` for `serve`, `warning` for the client commands | `debug`, `info`, `warning` or `error` |

Jobs go out a window at a time, never the whole manifest at once: pause and cancel act at once and
a large run does not hold back other work. Each job is `qb-{runId}-{seq}-a{attempt}` and carries
the `runId`, so results find their run.

## Requirements

Python 3.11 or later. The coordinator needs Kafka, PostgreSQL and qaechi-parser in queue mode;
2.6 or later sends the `errorCode` used for retries.

## License

Apache-2.0. See [LICENSE](LICENSE).
