# qaechi-batch

[qaechi](https://qaechi.github.io/) 문서 추출을 파일 수천 개에 대해 하나의 **실행(run)**으로 돌립니다.
manifest를 넣으면 문서마다 parser 작업을 하나씩 만들고, 진행률, 재시도, 타임아웃을 관리하고, 끝나면
리포트를 남깁니다. parser 큐 모드와 같은 Kafka 토픽을 쓰므로 이미 운영 중인 worker가 그대로 일합니다.

[English](README.md) | [모듈 구성](https://qaechi.github.io/ko/modules/)

> **상태: 개발 중.** 아직 배포된 버전이 없고, 첫 배포는 0.1.0입니다. 아래 명령은 계획된 형태입니다.

```text
manifest ──▶ qaechi-batch serve ──jobs──▶ qaechi.parse.jobs ──▶ qaechi-parser worker × N
 (S3, file)        │   ▲                                               │
                   │   └───────────── qaechi.parse.results ◀───────────┘
                   └──▶ PostgreSQL (runs, items) ──▶ report (JSON, CSV, HTML)
```

## 설치

```bash
pip install qaechi-batch              # 클라이언트와 CLI: submit, status, wait, report
pip install "qaechi-batch[server]"    # coordinator: qaechi-batch serve
pip install "qaechi-batch[s3]"        # S3나 MinIO의 manifest와 리포트
```

기본 설치에는 Kafka와 DB 드라이버가 없어서, Airflow worker처럼 호출만 하는 쪽은 가볍게 유지됩니다.

## 명령 (계획)

| 명령 | |
|---|---|
| `qaechi-batch serve` | coordinator: HTTP API, 발행, 결과 추적, 타임아웃 |
| `qaechi-batch validate <manifest>` | 발행 없이 manifest 검사(**사용 가능**, 아래 참고) |
| `qaechi-batch submit <manifest> [--wait]` | 실행 시작. `--wait`이면 실패가 너무 많을 때 종료 코드 1 |
| `qaechi-batch status`, `wait`, `cancel`, `retry-failed` `<runId>` | 실행 조회와 제어 |
| `qaechi-batch report <runId>` | 리포트 내려받기 |

## Manifest

manifest는 한 실행에서 처리할 문서 목록입니다. 행을 스트림으로 읽으므로 수백만 행도 괜찮습니다.

```jsonl
{"documentId": "contract-2019-0001", "source": "archive/2019/0001.pdf", "docType": "contract"}
{"documentId": "inv-77", "source": "archive/inv/77.pdf", "docType": "invoice", "period": "2019-03", "etag": "9b2c..."}
```

| 형식 | |
|---|---|
| `.jsonl`(권장) | 한 줄에 parser 작업 요청 하나, camelCase |
| `.csv` | 헤더에 `documentId`, `source`, `docType`, `lines`, `period`, `sourceKind`, `requestedBy`, `etag`, `sha256`. `fields`는 spec에서만 |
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

작업은 manifest 전체를 한꺼번에 보내지 않고 창(window) 크기만큼만 내보냅니다. 그래서 일시정지와 취소가 바로
듣고, 큰 실행이 다른 작업을 밀어내지 않습니다. 작업 ID는 `qb-{runId}-{seq}-a{attempt}`이고 `runId`를 함께
보내므로 결과가 자기 실행을 찾아갑니다.

## 요구 사항

Python 3.11 이상. coordinator에는 Kafka, PostgreSQL, 큐 모드로 동작하는 qaechi-parser 2.5 이상이 필요합니다.

## 라이선스

Apache-2.0. [LICENSE](LICENSE)를 참고하세요.
