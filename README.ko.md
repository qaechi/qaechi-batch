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
| `qaechi-batch validate <manifest>` | 발행 없이 manifest 검사 |
| `qaechi-batch submit <manifest> [--wait]` | 실행 시작. `--wait`이면 실패가 너무 많을 때 종료 코드 1 |
| `qaechi-batch status`, `wait`, `cancel`, `retry-failed` `<runId>` | 실행 조회와 제어 |
| `qaechi-batch report <runId>` | 리포트 내려받기 |

## 요구 사항

Python 3.11 이상. coordinator에는 Kafka, PostgreSQL, 큐 모드로 동작하는 qaechi-parser 2.5 이상이 필요합니다.

## 라이선스

Apache-2.0. [LICENSE](LICENSE)를 참고하세요.
