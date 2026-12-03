"""PostgreSQL: runs and their items (extra `server`).

Tables are prefixed `qaechi_batch_`, so the parser's database can hold them. They are created on
start under an advisory lock, so several coordinator replicas can start at once.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from .models import Run, RunSpec

SCHEMA = """
CREATE TABLE IF NOT EXISTS qaechi_batch_runs (
    run_id          text PRIMARY KEY,
    name            text,
    status          text NOT NULL,
    manifest_uri    text NOT NULL,
    manifest_sha256 text,
    spec            jsonb NOT NULL,
    total           integer NOT NULL DEFAULT 0,
    invalid         integer NOT NULL DEFAULT 0,   -- manifest rows that are not valid requests
    duplicates      integer NOT NULL DEFAULT 0,   -- rows repeating an earlier documentId
    problems        jsonb NOT NULL DEFAULT '[]',  -- the first of those, [{seq, message}]
    error           text,                         -- why the run failed as a whole
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz,
    report_uri      text
);
CREATE TABLE IF NOT EXISTS qaechi_batch_items (
    run_id          text NOT NULL REFERENCES qaechi_batch_runs ON DELETE CASCADE,
    seq             integer NOT NULL,
    document_id     text NOT NULL,
    request         jsonb NOT NULL,
    fingerprint     text,
    status          text NOT NULL,
    attempt         integer NOT NULL DEFAULT 0,   -- jobs sent so far; part of the jobId
    attempt_base    integer NOT NULL DEFAULT 0,   -- attempt when retry-failed restarted the count
    job_id          text,
    result_id       text,
    groundedness    text,
    error           text,
    error_code      text,
    next_attempt_at timestamptz,                  -- retry backoff: not published before
    published_at    timestamptz,
    finished_at     timestamptz,
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, document_id)
);
CREATE INDEX IF NOT EXISTS qaechi_batch_items_job_idx ON qaechi_batch_items (job_id);
CREATE INDEX IF NOT EXISTS qaechi_batch_items_status_idx ON qaechi_batch_items (run_id, status);
CREATE TABLE IF NOT EXISTS qaechi_batch_documents (
    document_id     text PRIMARY KEY,
    fingerprint     text NOT NULL,
    last_run_id     text NOT NULL,
    last_result_id  text,
    updated_at      timestamptz NOT NULL DEFAULT now()
);
"""

RUN_COLUMNS = ("run_id, name, status, manifest_uri, manifest_sha256, spec, total, invalid, duplicates, "
               "problems, error, created_at, started_at, finished_at, report_uri")


class Store:
    def __init__(self, url: str, *, min_size: int = 1, max_size: int = 10) -> None:
        try:
            from psycopg.rows import dict_row
            from psycopg_pool import ConnectionPool
        except ImportError as exc:
            raise RuntimeError("the coordinator needs: pip install 'qaechi-batch[server]'") from exc
        self.pool = ConnectionPool(url, min_size=min_size, max_size=max_size, open=True,
                                   kwargs={"row_factory": dict_row, "autocommit": False})

    def close(self) -> None:
        self.pool.close()

    @contextmanager
    def tx(self) -> Iterator[Any]:
        """A connection in one transaction: committed on success, rolled back on an exception."""
        with self.pool.connection() as conn:
            yield conn

    def migrate(self) -> None:
        with self.tx() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(hashtext('qaechi_batch_schema'))")
            conn.execute(SCHEMA)

    # -- runs ------------------------------------------------------------------------------------
    def get_run(self, run_id: str, conn: Any = None) -> Run | None:
        sql = f"SELECT {RUN_COLUMNS} FROM qaechi_batch_runs WHERE run_id = %s"
        if conn is not None:
            row = conn.execute(sql, (run_id,)).fetchone()
        else:
            with self.tx() as c:
                row = c.execute(sql, (run_id,)).fetchone()
        if row is None:
            return None
        run = _run(row)
        run.counts = self.counts(run_id, conn)
        return run

    def counts(self, run_id: str, conn: Any = None) -> dict[str, int]:
        sql = "SELECT status, count(*) AS n FROM qaechi_batch_items WHERE run_id = %s GROUP BY status"
        if conn is not None:
            rows = conn.execute(sql, (run_id,)).fetchall()
        else:
            with self.tx() as c:
                rows = c.execute(sql, (run_id,)).fetchall()
        return {r["status"]: r["n"] for r in rows}


def _run(row: dict[str, Any]) -> Run:
    return Run(run_id=row["run_id"], name=row["name"], status=row["status"],
               manifest=row["manifest_uri"], manifest_sha256=row["manifest_sha256"],
               spec=RunSpec.model_validate(row["spec"]), total=row["total"], invalid=row["invalid"],
               duplicates=row["duplicates"], problems=row["problems"], error=row["error"],
               created_at=row["created_at"], started_at=row["started_at"],
               finished_at=row["finished_at"], report_uri=row["report_uri"])


def spec_json(spec: RunSpec) -> str:
    return json.dumps(spec.model_dump(mode="json", by_alias=True), sort_keys=True)
