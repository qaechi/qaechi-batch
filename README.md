# qaechi-batch

Run [qaechi](https://qaechi.github.io/) document extraction over thousands of files as one **run**:
a manifest in, one parser job per document out, with progress, retries, timeouts and a report at
the end. Built on the same Kafka topics as the parser's queue mode, so the workers you already run
do the work.

[한국어](README.ko.md) | [How the modules fit together](https://qaechi.github.io/modules/)

> **Status: in development.** Not on PyPI yet. Reports and metrics are still to come.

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
```

The default install has no Kafka or database drivers, so callers such as Airflow workers stay light.

## Commands

| Command | |
|---|---|
| `qaechi-batch serve [--host] [--port]` | the coordinator: HTTP API (port 3200), publishing, result tracking, timeouts |
| `qaechi-batch validate <manifest>` | check a manifest without publishing (see below) |
| `qaechi-batch submit <manifest> [--spec] [--run-id] [--wait]` | start a run; with `--wait`, exit 1 unless it succeeded |
| `qaechi-batch status`, `wait`, `pause`, `resume`, `cancel`, `retry-failed` `<runId>` | follow and control a run |
| `qaechi-batch runs`, `items <runId> [--status failed]` | list runs, list a run's documents |
| `qaechi-batch report <runId>` | download the report (coming next) |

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
| `.csv` | a header row with `documentId`, `source`, `docType`, `lines`, `period`, `sourceKind`, `requestedBy`, `etag`, `sha256`; `fields` come from the spec |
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

Jobs go out a window at a time, never the whole manifest at once: pause and cancel act at once and
a large run does not hold back other work. Each job is `qb-{runId}-{seq}-a{attempt}` and carries
the `runId`, so results find their run.

## Requirements

Python 3.11 or later. The coordinator needs Kafka, PostgreSQL and qaechi-parser in queue mode;
2.6 or later sends the `errorCode` used for retries.

## License

Apache-2.0. See [LICENSE](LICENSE).
