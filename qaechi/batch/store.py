"""PostgreSQL: runs and their items (extra `server`).

Tables are prefixed `qaechi_batch_`, so the parser's database can hold them. They are created on
start under an advisory lock, so several coordinator replicas can start at once.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

from .models import Progress, Run, RunItem, RunSpec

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
-- The last successful extraction of each document, for incremental runs: a row whose fingerprint
-- (etag or sha256) and request are unchanged is `skipped` and keeps this result.
CREATE TABLE IF NOT EXISTS qaechi_batch_documents (
    document_id     text PRIMARY KEY,
    fingerprint     text NOT NULL,
    request_md5     text NOT NULL,                -- md5 of the job request: docType, fields, source...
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
        run.progress = progress(run)
        return run

    def list_runs(self, *, status: str | None = None, limit: int = 50, offset: int = 0) -> list[Run]:
        """Newest first."""
        with self.tx() as conn:
            rows = conn.execute(
                f"SELECT {RUN_COLUMNS} FROM qaechi_batch_runs WHERE (%s::text IS NULL OR status = %s) "
                "ORDER BY created_at DESC, run_id LIMIT %s OFFSET %s",
                (status, status, limit, offset)).fetchall()
            counts: dict[str, dict[str, int]] = {}
            if rows:
                for r in conn.execute(
                        "SELECT run_id, status, count(*) AS n FROM qaechi_batch_items WHERE run_id = ANY(%s) "
                        "GROUP BY run_id, status", ([r["run_id"] for r in rows],)).fetchall():
                    counts.setdefault(r["run_id"], {})[r["status"]] = r["n"]
        runs = []
        for row in rows:
            run = _run(row)
            run.counts = counts.get(run.run_id, {})
            run.progress = progress(run)
            runs.append(run)
        return runs

    def list_items(self, run_id: str, *, status: str | None = None, limit: int = 100,
                   offset: int = 0) -> list[RunItem]:
        """In manifest order."""
        with self.tx() as conn:
            rows = conn.execute(
                "SELECT run_id, seq, document_id, request->>'source' AS source, status, attempt, job_id, "
                "result_id, groundedness, error, error_code, published_at, finished_at "
                "FROM qaechi_batch_items WHERE run_id = %s AND (%s::text IS NULL OR status = %s) "
                "ORDER BY seq LIMIT %s OFFSET %s", (run_id, status, status, limit, offset)).fetchall()
        return [RunItem.model_validate(r) for r in rows]

    def ping(self) -> bool:
        try:
            with self.tx() as conn:
                conn.execute("SELECT 1")
            return True
        except Exception:  # noqa: BLE001 - reported by /health
            return False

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


FINISHED_ITEMS = ("succeeded", "failed", "cancelled", "skipped")


def progress(run: Run, now: datetime | None = None) -> Progress:
    done = sum(run.counts.get(s, 0) for s in FINISHED_ITEMS)
    open_items = run.counts.get("pending", 0) + run.counts.get("published", 0)
    if run.started_at is None or not done:
        return Progress(done=done)
    end = run.finished_at or now or datetime.now(timezone.utc)
    minutes = max((end - run.started_at).total_seconds() / 60, 1 / 60)
    rate = done / minutes
    eta = None if run.finished_at or run.status != "running" else round(open_items / rate * 60)
    return Progress(done=done, rate_per_minute=round(rate, 2), eta_seconds=eta)


def spec_json(spec: RunSpec) -> str:
    return json.dumps(spec.model_dump(mode="json", by_alias=True), sort_keys=True)
