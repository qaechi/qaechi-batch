# qaechi-batch

Run [qaechi](https://qaechi.github.io/) document extraction over thousands of files as one **run**:
a manifest in, one parser job per document out, with progress, retries, timeouts and a report at
the end. Built on the same Kafka topics as the parser's queue mode, so the workers you already run
do the work.

[한국어](README.ko.md) | [How the modules fit together](https://qaechi.github.io/modules/)

> **Status: in development.** Nothing is released yet; the first release will be 0.1.0. The
> commands below are the planned interface.

```text
manifest ──▶ qaechi-batch serve ──jobs──▶ qaechi.parse.jobs ──▶ qaechi-parser worker × N
 (S3, file)        │   ▲                                               │
                   │   └───────────── qaechi.parse.results ◀───────────┘
                   └──▶ PostgreSQL (runs, items) ──▶ report (JSON, CSV, HTML)
```

## Install

```bash
pip install qaechi-batch              # client and CLI: submit, status, wait, report
pip install "qaechi-batch[server]"    # the coordinator: qaechi-batch serve
pip install "qaechi-batch[s3]"        # manifests and reports in S3 or MinIO
```

The default install has no Kafka or database drivers, so callers such as Airflow workers stay light.

## Commands (planned)

| Command | |
|---|---|
| `qaechi-batch serve` | the coordinator: HTTP API, publishing, result tracking, timeouts |
| `qaechi-batch validate <manifest>` | check a manifest without publishing |
| `qaechi-batch submit <manifest> [--wait]` | start a run; with `--wait`, exit 1 if too many documents failed |
| `qaechi-batch status`, `wait`, `cancel`, `retry-failed` `<runId>` | follow and control a run |
| `qaechi-batch report <runId>` | download the report |

## Requirements

Python 3.11 or later. The coordinator needs Kafka, PostgreSQL and qaechi-parser 2.5 or later in
queue mode.

## License

Apache-2.0. See [LICENSE](LICENSE).
