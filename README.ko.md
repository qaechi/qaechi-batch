# qaechi-batch

[qaechi](https://qaechi.github.io/) 문서 추출을 파일 수천 개에 대해 하나의 **실행(run)**으로 돌립니다.
manifest를 넣으면 문서마다 parser 작업을 하나씩 만들고, 진행률, 재시도, 타임아웃을 관리하고, 끝나면
리포트를 남깁니다. parser 큐 모드와 같은 Kafka 토픽을 쓰므로 이미 운영 중인 worker가 그대로 일합니다.

[English](README.md) | [모듈 구성](https://qaechi.github.io/ko/modules/)

> **상태: 0.x.** 1.0 전까지 HTTP API, 실행 사양, 리포트 형식이 바뀔 수 있습니다.

```text
manifest ──▶ qaechi-batch serve ──jobs──▶ qaechi.parse.jobs ──▶ qaechi-parser worker × N
 (S3, file)        │   ▲                                               │
                   │   └───────────── qaechi.parse.results ◀───────────┘
                   └──▶ PostgreSQL (runs, items) ──▶ report (JSON, CSV, HTML)
```

## 설치

```bash
pip install qaechi-batch              # 클라이언트와 CLI: submit, status, wait
pip install "qaechi-batch[server]"    # coordinator: qaechi-batch serve
pip install "qaechi-batch[s3]"        # S3나 MinIO의 manifest와 리포트
pip install "qaechi-batch[crawl]"     # crawl의 sitemap, import-crawl의 WARC 파일
```

기본 설치에는 Kafka와 DB 드라이버가 없어서, Airflow worker처럼 호출만 하는 쪽은 가볍게 유지됩니다.

## 명령

| 명령 | |
|---|---|
| `qaechi-batch serve [--host] [--port]` | coordinator: HTTP API(포트 3200), 발행, 결과 추적, 타임아웃 |
| `qaechi-batch validate <manifest>` | 발행 없이 manifest 검사(아래 참고) |
| `qaechi-batch crawl --spec --out --manifest`, `import-crawl <warc>` | 웹 페이지를 manifest로([웹 페이지](#웹-페이지) 참고) |
| `qaechi-batch submit <manifest> [--spec] [--run-id] [--wait]` | 실행 시작. `--wait`이면 성공하지 못했을 때 종료 코드 1 |
| `qaechi-batch status`, `wait`, `pause`, `resume`, `cancel`, `retry-failed` `<runId>` | 실행 조회와 제어 |
| `qaechi-batch runs`, `items <runId> [--status failed]` | 실행 목록, 실행의 문서 목록 |
| `qaechi-batch report <runId> [--format json\|csv\|html] [-o file]` | 실행 리포트. 요약을 보거나 파일로 저장([리포트](#리포트) 참고) |

클라이언트 명령은 `QAECHI_BATCH_URL`(기본 `http://127.0.0.1:3200`)에 `QAECHI_INTERNAL_TOKEN`으로 접속하고,
`--json`을 주면 기계가 읽는 형식으로 출력합니다. manifest는 coordinator가 읽으므로 coordinator에서 닿는 경로나
`s3://` URI를 주세요. 같은 `--run-id`로 다시 제출하면 그 실행을 돌려주므로, 스케줄러가 작업을 안전하게 재시도할 수 있습니다.

```console
$ qaechi-batch submit s3://docs/runs/2019.jsonl.gz --spec spec.yaml --run-id archive-2019 --wait
archive-2019: running, 1200/48210 done, 410/min, about 1.9 h left
...
archive-2019: succeeded, 48210/48210 done, 402/min
  failed 37, succeeded 48173
```

Python에서(기본 설치):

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

`/health`를 뺀 모든 경로에 `X-Internal-Token` 헤더가 필요합니다. API는 내부망에만 두세요.

| 메서드 | 경로 | |
|---|---|---|
| POST | `/runs` | `{manifest, spec, runId?, name?}`: 202와 실행(`ingesting`). 같은 runId가 있으면 200, 다른 manifest나 spec이면 409 |
| GET | `/runs`, `/runs/{runId}` | 상태, 항목 상태별 개수, 진행률(분당 처리량, 남은 시간 추정) |
| GET | `/runs/{runId}/items?status=failed&limit&offset` | manifest 순서의 문서 목록 |
| GET | `/runs/{runId}/report?format=json\|csv\|html` | 지금 시점의 리포트. 실행 중이면 그때까지의 리포트 |
| POST | `/runs/{runId}/pause`, `/resume`, `/cancel`, `/retry-failed` | 제어. 실행 상태가 허용하지 않으면 409 |
| GET | `/health` | DB와 백그라운드 루프 상태. 하나라도 멈추면 503 |

## Manifest

manifest는 한 실행에서 처리할 문서 목록입니다. 행을 스트림으로 읽으므로 수백만 행도 괜찮습니다.

```jsonl
{"documentId": "contract-2019-0001", "source": "archive/2019/0001.pdf", "docType": "contract"}
{"documentId": "inv-77", "source": "archive/inv/77.pdf", "docType": "invoice", "period": "2019-03", "etag": "9b2c..."}
```

| 형식 | |
|---|---|
| `.jsonl`(권장) | 한 줄에 parser 작업 요청 하나, camelCase |
| `.csv` | 헤더에 `documentId`, `source`, `docType`, `lines`, `period`, `sourceKind`, `requestedBy`, `sourceUrl`, `etag`, `sha256`. `fields`는 spec에서만 |
| `.jsonl.gz`, `.csv.gz` | gzip |
| `s3://bucket/prefix/`, `dir:/path` | 폴더: 파일 하나가 한 행이고 `documentId`는 경로, 나머지는 spec의 `rules`로 채움 |

manifest는 로컬 파일이나 `s3://`(extra `s3`. MinIO, R2는 `QAECHI_S3_ENDPOINT_URL`)에 둡니다.
`etag`나 `sha256`은 선택이며, 증분 실행에서 바뀌지 않은 문서를 건너뛰는 데 씁니다.

`source`는 작업 계약대로 parser worker의 소스 루트 기준 상대 경로입니다. `QAECHI_BATCH_SOURCE_ROOT`에
같은 루트(`s3://docs/archive`나 `/data/docs`)를 주면 `s3://docs/archive/2019/1.pdf` 같은 절대 경로를
상대 경로로 바꾸고, 루트 밖의 행은 거부합니다.

모든 문서에 공통인 설정은 실행 사양(spec)에 둡니다(YAML 또는 JSON).

```yaml
name: archive-2019
defaults:                 # 행에 값이 없으면 채움
  docType: contract
  fields: [{name: party_a}, {name: signed_on, kind: date}]
rules:                    # 폴더: 처음 맞는 glob이 적용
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

실행 전에 manifest를 검사하세요.

```console
$ qaechi-batch validate s3://docs/runs/2019.jsonl.gz --spec spec.yaml
manifest  s3://docs/runs/2019.jsonl.gz (jsonl)
rows      48210
docTypes  contract 41877, invoice 6333
sources   20/20 sampled sources exist
OK
```

모든 행을 읽어 잘못된 행(줄 번호와 함께)과 중복 `documentId`를 알려 주고, 소스 일부가 실제로 있는지
표본으로 확인합니다(`--sample`, 기본 20). 문제가 있으면 종료 코드 1이고, 스크립트용으로 `--json`이 있습니다.

## 웹 페이지

parser는 저장된 파일만 읽고 URL을 직접 가져오지 않습니다. `crawl`은 실행 전 단계로, 페이지와 링크된 첨부를 소스
저장소에 저장하고 manifest를 만듭니다.

```bash
qaechi-batch crawl --spec crawl.yaml --out s3://docs/crawl/ --manifest s3://docs/runs/site.jsonl \
  --changes s3://docs/runs/site-changes.jsonl
qaechi-batch submit s3://docs/runs/site.jsonl --spec run.yaml --wait
```

```yaml
seeds: [https://intranet.example.com/notice/list]
sitemaps: [https://intranet.example.com/sitemap.xml]   # extra `crawl`
scope:
  hosts: [intranet.example.com]     # 이 호스트 밖으로 나가지 않음(기본: seed의 호스트)
  include: ["^/notice/"]            # path?query에 대한 정규식
  exclude: ["/print/"]
  maxDepth: 3
  maxPages: 5000
attachments: [.pdf, .xlsx, .pptx, .docx, .hwpx]   # 기본값. .hwpx는 qaechi-parser 2.10.0 이상 필요
downloads: ["(?i)file_?down", "(?i)download\\.(do|php|jsp|aspx?)"]   # 기본값
links:                              # 스크립트 호출로 쓴 링크. 스크립트는 실행하지 않음
  - match: "fn_view\\('(\\d+)'\\)"     # href="javascript:..."와 onclick에서 찾음
    url: "/notice/view?id={1}"      # {1}, {2}, {이름}: match의 그룹
defaults: {docType: page}
rules:                              # path?query에 처음 맞는 규칙, skip: true면 manifest에서 뺌
  - match: "^/notice/view"
    docType: notice
fetch:
  perHostRps: 1                     # 최대 10
  timeoutSeconds: 30
  userAgent: "qaechi-batch/{version} (+https://intranet.example.com/contact)"
  respectRobots: true
  allowPrivateNetworks: false       # 사내망이면 true, 이때만 respectRobots를 끌 수 있음
```

- 문서는 `{out}/{host}/{URL의 sha1}.html`(첨부는 그 확장자)로 저장하고, 옆의 `.meta.json`에 URL, 최종 URL,
  상태, ETag, Last-Modified, Content-Type을 남깁니다.
- manifest 행에는 `documentId`(URL 해시), `source`, `sourceUrl`, `sourceKind`(호스트), rules의 `docType`,
  `sha256`이 들어갑니다. `sha256`은 페이지에 보이는 글자의 해시라서, 스크립트 안의 시각이나 토큰만 바뀐 페이지는
  증분 실행에서 다시 처리하지 않습니다.
- URL에 확장자가 없는 파일도 알아봅니다. path?query가 `downloads`에 맞는 링크(전자정부 프레임워크의
  `FileDown.do?atchFileId=...` 같은 주소)는 scope 호스트의 어느 경로든 파일로 가져오고, 페이지 링크가 파일로
  응답해도 저장합니다. 형식은 URL, Content-Disposition 파일 이름, 구체적인 Content-Type, 파일 앞부분(PDF,
  ZIP 안의 구성으로 HWPX·DOCX·XLSX·PPTX) 순서로 정합니다. `attachments`에 있는 형식만 저장합니다.
- `links`는 스크립트 링크를 URL로 바꿉니다. `href="javascript:..."`나 `onclick`(표의 행을 포함해 어느 요소든)에서
  `match`를 찾으면 그룹을 채운 `url`을 따라갑니다. 값은 퍼센트 인코딩합니다. `rel="nofollow"` 링크는 따라가지
  않습니다.
- 같은 `--out`으로 다시 크롤링하면 If-None-Match / If-Modified-Since로 요청하고 304면 저장된 사본을 씁니다.
  결과에는 원문 링크(`Extraction.sourceUrl`)와 값별 위치(`provenance.locator`)가 남습니다.
- 기본으로 대상 사이트를 배려합니다: robots.txt와 Crawl-delay, 호스트당 초당 1회, 429·503의 Retry-After,
  연속 5회 실패한 호스트는 중단, `noindex`·`nofollow` 존중.
- 기본으로 안전하게 동작합니다: http·https만, 루프백·사설·링크 로컬·클라우드 메타데이터 주소는 거부하고
  리다이렉트마다 다시 확인하며, 확인한 주소로만 연결합니다. 리다이렉트도 scope의 호스트를 벗어나지 않습니다.
  로그에는 URL, 상태 코드, 크기만 남기고 본문은 남기지 않습니다.
- `--source-root`(또는 `QAECHI_BATCH_SOURCE_ROOT`)를 주면 source를 worker 루트 기준 상대 경로로 씁니다.

지난 크롤 이후 바뀐 것: 크롤링할 때마다 같은 `--out`의 이전 크롤(`{out}/_crawl/state.json`)과 문서를 비교하고
개수를 출력합니다. `--changes <파일>`을 주면 차이마다 JSONL 한 행을 씁니다.

```json
{"change": "changed", "sourceUrl": "https://intranet.example.com/notice/view?id=7",
 "documentId": "…", "docType": "notice", "source": "…", "sha256": "…", "previousSha256": "…"}
```

| `change` | 조건 |
|---|---|
| `new` | 이전 크롤에 없던 문서(첫 크롤은 모든 문서가 new) |
| `changed` | `sha256`이 다름: 페이지는 보이는 글자, 파일은 바이트 |
| `gone` | 사이트가 404나 410으로 응답했거나(`reason: status_404`), 끝까지 돈 크롤에서 더 이상 닿지 않음(`reason: not_in_crawl`: 링크가 빠짐, noindex로 바뀜, 규칙으로 제외됨) |

중간에 멈춘 크롤(`maxPages` 도달, 호스트 중단, 네트워크 오류, 429·5xx 응답)은 경고를 출력하고
`"complete": false`를 보고합니다. 이때 닿지 못한 문서는 gone으로 보고하지 않고 상태에 남겨 다음 크롤에서 다시
비교합니다. 크롤 spec마다 `--out`을 따로 씁니다. `import-crawl`도 `--changes`를 받습니다.

다른 크롤러 결과: `qaechi-batch import-crawl crawl.warc.gz --out ... --manifest ...`는 WARC 파일에서 상태
200 응답만 가져옵니다(extra `crawl`). `--spec`을 주면 같은 scope, downloads, links, rules, defaults를
적용합니다. 저장해 둔 페이지
폴더와 URL 목록은 `sourceUrl` 열이 있는 일반 CSV manifest로 쓰면 됩니다.

크롤링 전에 확인하세요: 대상 사이트의 이용 약관, robots.txt, 저작권, 페이지에 담긴 개인정보. 사내망·위키,
공공 공지·공시, 권한이 있는 페이지를 대상으로 하며, 로그인이 필요한 페이지와 JavaScript로 그리는 페이지는
읽지 않습니다.

## 재시도와 제어

| 경우 | 처리 |
|---|---|
| 재시도할 수 있는 `errorCode`로 실패(`timeout`, `rate_limited`, `upstream_error`, `internal`, 아직 모르는 코드) | 30초, 2분, 8분 뒤 새 작업 ID로 다시 보냄. `retry.maxAttempts`까지 |
| 다시 해도 안 되는 실패(`source_not_found`, `source_too_large`, `unsupported_format`, `invalid_request`, `max_attempts`) | 바로 실패 |
| `timeoutSeconds` 안에 결과가 오지 않음 | `retry.onTimeout`이면 재시도, 아니면 `timeout`으로 실패 |
| 이전 시도가 뒤늦게 성공 | 성공으로 인정 |

parser 2.6 전 버전은 `errorCode`를 보내지 않으므로 오류 문장으로 판단하고, 애매하면 재시도합니다.
대기 중이거나 토픽에 올라간 문서가 없으면 실행이 끝납니다. 실패 비율이 `failThreshold` 이하이면
`succeeded`, 넘으면 `completed_with_failures`입니다.

**일시정지**는 발행만 멈추고, 이미 토픽에 있는 작업은 끝까지 처리합니다. **취소**는 대기 중인 문서를 빼고
토픽에 있는 작업을 기다린 뒤(`cancelling` → `cancelled`) 끝냅니다. Kafka 메시지는 되돌릴 수 없기 때문입니다.
**실패 재시도**는 실패한 문서를 시도 횟수를 새로 세어 다시 보내고, 끝난 실행을 다시 엽니다.

## 리포트

모든 실행에는 리포트가 있습니다. `qaechi-batch report <runId>`, `BatchClient.report()`,
`GET /runs/{runId}/report`로 봅니다.

| 형식 | |
|---|---|
| `json` | 요약. 실행과 상태별 개수, `failThreshold` 대비 실패 비율, `errorCode`별 실패 수와 예시, `docType`별 개수, 실패한 문서(앞의 10,000건) |
| `csv` | manifest 순서의 모든 문서. `seq`, `documentId`, `source`, `docType`, `status`, `attempt`, `jobId`, `resultId`, `groundedness`, `errorCode`, `error`, 시각 |
| `html` | 읽거나 첨부하기 좋은 한 페이지. 요약, 코드별·유형별 실패, 실패한 문서 앞의 500건 |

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

`QAECHI_BATCH_REPORT_URI`(`s3://bucket/prefix`나 폴더)를 설정하면 coordinator가 실행이 끝날 때
`{uri}/{runId}/`에 `report.json`, `items.csv`, `report.html`을 쓰고 실행의 `reportUri`에 그 위치를 남깁니다.
쓰지 못한 리포트는 10분 뒤에 다시 씁니다. 실패 재시도로 실행이 다시 열리면, 다시 끝날 때 리포트도 새로 씁니다.

## 증분 실행

spec에 `incremental: true`를 주면 마지막으로 성공한 추출 이후 바뀌지 않은 문서는 다시 보내지 않습니다.
그 문서는 `skipped`가 되고 그때 추출의 `resultId`를 그대로 가집니다.

```yaml
incremental: true
```

`documentId`, `etag`나 `sha256`, 작업 요청(`docType`, `fields`, `lines`, `source` 등)이 모두 그 성공 때와
같아야 바뀌지 않은 문서로 봅니다. `etag`나 `sha256`이 없는 행은 항상 실행하고, 추출할 필드를 바꾸면 모든
문서를 다시 실행합니다. S3 폴더 manifest는 객체마다 ETag를 가지고 있으므로, 버킷을 도는 야간 실행은 새로
생기거나 바뀐 파일만 보냅니다. 증분 여부와 상관없이 모든 실행의 성공을 기억하므로(`qaechi_batch_documents`)
첫 증분 실행부터 건너뛸 수 있습니다.

## 지표

`otel` extra를 설치하고 `OTEL_EXPORTER_OTLP_ENDPOINT`를 설정하면 `serve`가 qaechi-parser처럼
OTLP/HTTP로 OpenTelemetry 지표를 보냅니다(`QAECHI_OTEL=off`로 끄고, `on`이면 SDK 기본값을 씀).
runId를 레이블로 쓰지 않아 시계열 수가 늘지 않습니다. 실행별 숫자는 API와 리포트에서 봅니다.

| 지표(Prometheus 이름) | |
|---|---|
| `qaechi_batch_jobs_published_total` | 작업 토픽으로 보낸 작업 |
| `qaechi_batch_results_total{outcome}` | 결과 이벤트: `succeeded`, `retry`, `failed`, `stale`, `late`, `unknown` |
| `qaechi_batch_timeouts_total{outcome}` | 시간 안에 결과가 없던 작업: `retry`나 `failed` |
| `qaechi_batch_runs_finished_total{status}` | 끝난 실행, 최종 상태별 |
| `qaechi_batch_run_duration_seconds{status}` | 실행 시작부터 끝까지 걸린 시간(히스토그램) |
| `qaechi_batch_reports_total{outcome}` | 리포트 `written` 또는 `failed` |
| `qaechi_batch_loop_restarts_total{loop}` | 백그라운드 루프가 죽어서 다시 띄운 횟수 |
| `qaechi_batch_runs{status}` | 게이지: 아직 끝나지 않은 실행 |
| `qaechi_batch_items_open{status}` | 게이지: 그 실행들의 `pending`, `published` 문서 |

## 컨테이너 이미지

```bash
docker run -p 127.0.0.1:3200:3200 --env-file .env ghcr.io/qaechi/batch:0.2
```

같은 버전의 PyPI 릴리스를 모든 extra(`all`)와 함께 설치해 linux/amd64, linux/arm64용으로 빌드하며,
non-root 사용자(uid 10001)로 실행됩니다. 태그 `0.2.x`, `0.2`는 가장 최근 빌드를 가리킵니다.
`0.2.x-r1`은 바뀌지 않고, 새 베이스 이미지로 다시 빌드하면 다음 리비전(`-r2`)이 붙습니다. `latest`는 없습니다.

모든 이미지는 cosign(keyless)으로 서명되고 빌드 출처 증명과 SBOM이 함께 올라갑니다.

```bash
cosign verify ghcr.io/qaechi/batch:0.2 \
  --certificate-identity https://github.com/qaechi/qaechi-batch/.github/workflows/image.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/qaechi/batch:0.2 --repo qaechi/qaechi-batch
```

이 저장소에서 직접 빌드하려면 `docker build -t qaechi-batch .`을 실행합니다(`--build-arg EXTRAS=...`로
extra 선택). Kafka, PostgreSQL, parser worker, sink, batch, Grafana까지 한 번에 기동하려면
[qaechi-stack](https://github.com/qaechi/qaechi-stack)을 사용합니다.

## 로그

`serve`는 실행의 상태가 바뀔 때마다(`ingesting -> running`, `running -> paused`, ... 종료) 실행 ID와 함께
로그를 남겨, 실행 하나를 처음부터 끝까지 따라갈 수 있습니다. 기본은 일반 텍스트이고,
`QAECHI_LOG_FORMAT=json`이면 한 줄에 JSON 객체 하나를 [ECS](https://www.elastic.co/docs/reference/ecs) 필드
이름으로 남깁니다. HTTP 접속 로그도 같은 형식입니다.

```json
{"@timestamp": "2026-12-05T08:10:00.004Z", "log.level": "info", "log.logger": "qaechi.batch.results",
 "message": "run nightly: running -> paused", "service.name": "qaechi-batch", "service.version": "0.3.0",
 "process.pid": 9, "run.id": "nightly", "run.status": "paused"}
```

문서 하나에 관한 줄에는 `job.id`, `document.id`도 들어갑니다. 로그는 stderr로 나가고(stdout은 명령 출력용)
문서 본문이나 추출 값은 남기지 않습니다.

## 설정

| 변수 | 기본값 | |
|---|---|---|
| `QAECHI_BATCH_DATABASE_URL` | `QAECHI_DATABASE_URL` | 실행과 항목을 저장할 PostgreSQL(`qaechi_batch_*` 테이블, 시작할 때 생성) |
| `QAECHI_KAFKA_BOOTSTRAP_SERVERS` | | 브로커. parser와 같음 |
| `QAECHI_KAFKA_TOPIC_JOBS` | `qaechi.parse.jobs` | 작업을 발행할 토픽 |
| `QAECHI_KAFKA_TOPIC_RESULTS` | `qaechi.parse.results` | 결과를 읽을 토픽 |
| `QAECHI_BATCH_MAX_IN_FLIGHT` | `1000` | 모든 실행을 합쳐 토픽에 동시에 올라가는 작업 수. 실행마다 `maxInFlight`도 있음 |
| `QAECHI_BATCH_SOURCE_ROOT` | | worker의 소스 루트. 절대 경로, 폴더 목록, `validate`에 씀 |
| `QAECHI_S3_ENDPOINT_URL` | | MinIO, R2 같은 S3 호환 저장소 |
| `QAECHI_KAFKA_CONF_*` | | librdkafka 설정. 예: SASL |
| `QAECHI_BATCH_GROUP_ID` | `qaechi-batch` | 결과 이벤트를 읽는 consumer group |
| `QAECHI_INTERNAL_TOKEN` | | `serve`에 필수. 클라이언트도 이 값을 보냄 |
| `QAECHI_BATCH_URL` | `http://127.0.0.1:3200` | 클라이언트와 CLI가 접속할 coordinator 주소 |
| `QAECHI_BATCH_REPORT_URI` | | 끝난 실행의 리포트를 쓸 위치. `s3://bucket/prefix`나 폴더 |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | 지표를 받을 OTLP/HTTP 수집기(extra `otel`). `OTEL_SERVICE_NAME` 기본값은 `qaechi-batch` |
| `QAECHI_LOG_FORMAT` | `text` | `json`이면 한 줄에 JSON 객체 하나([로그](#로그)) |
| `QAECHI_LOG_LEVEL` | `serve`는 `info`, 클라이언트 명령은 `warning` | `debug`, `info`, `warning`, `error` |

작업은 manifest 전체를 한꺼번에 보내지 않고 창(window) 크기만큼만 내보냅니다. 그래서 일시정지와 취소가 바로
듣고, 큰 실행이 다른 작업을 밀어내지 않습니다. 작업 ID는 `qb-{runId}-{seq}-a{attempt}`이고 `runId`를 함께
보내므로 결과가 자기 실행을 찾아갑니다.

## 요구 사항

Python 3.11 이상. coordinator에는 Kafka, PostgreSQL, 큐 모드로 동작하는 qaechi-parser가 필요합니다. 재시도 판단에 쓰는
`errorCode`는 parser 2.6 이상이 보냅니다.

## 라이선스

Apache-2.0. [LICENSE](LICENSE)를 참고하세요.
