"""Creating a run: the manifest is streamed into qaechi_batch_items, CHUNK rows per COPY.

Memory stays flat for any manifest size. Each chunk is its own transaction and inserts with
ON CONFLICT DO NOTHING, so an ingest that stopped halfway (a restart) is resumed by reading the
manifest again from the top: the rows already stored are left as they are.

Creating a run is idempotent on its runId:
- a new runId creates the run;
- the same runId with the same manifest URI, spec and manifest content returns the existing run;
- anything else is a RunConflict (HTTP 409). A run whose manifest could not be read (`failed`,
  no items) can be created again under the same runId.

Incremental runs (spec `incremental: true`): a row whose fingerprint (etag or sha256) and request
match the last successful extraction of its documentId (qaechi_batch_documents) is stored as
`skipped`, with that result's resultId, and is not sent. Rows without a fingerprint always run.

Invalid rows and repeated documentIds do not become items. They are counted on the run
(`invalid`, `duplicates`) with the first few in `problems`; `qaechi-batch validate` finds them
before a run.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any

from . import logs, telemetry
from .manifest import Manifest, ManifestError, Row, RowError
from .models import Run, RunRequest, new_run_id
from .results import finish_if_done
from .store import Store, spec_json

log = logging.getLogger("qaechi.batch.ingest")

CHUNK = 10_000
MAX_PROBLEMS = 20


class RunConflict(Exception):
    """The runId exists with a different manifest or spec."""


def create_run(store: Store, req: RunRequest, *, manifest: Manifest | None = None) -> tuple[Run, bool]:
    """Create and ingest a run, or return the existing one. Returns (run, created). Blocks until
    the manifest is stored; the API uses open_run() and ingests in the background instead."""
    run, created, work = open_run(store, req, manifest=manifest)
    if work is not None:
        work()
        run = store.get_run(run.run_id) or run
    return run, created


def open_run(store: Store, req: RunRequest, *,
             manifest: Manifest | None = None) -> tuple[Run, bool, Callable[[], None] | None]:
    """Register the run (status `ingesting`) or find the existing one.

    Returns (run, created, work): `work()` stores the manifest's items and is None when there is
    nothing to do. Raises RunConflict, and ManifestError for a manifest of an unknown format.
    """
    run_id = req.run_id or new_run_id()
    manifest = manifest or Manifest(req.manifest, req.spec)
    manifest.format  # noqa: B018 - an unknown format fails here, before anything is stored
    spec = spec_json(req.spec)

    with store.tx() as conn:
        existing = conn.execute(
            "SELECT status, manifest_uri, manifest_sha256, spec::text AS spec, total "
            "FROM qaechi_batch_runs WHERE run_id = %s FOR UPDATE", (run_id,)).fetchone()
        if existing is not None:
            same = existing["manifest_uri"] == req.manifest and _same_spec(existing["spec"], spec)
            if not same:
                raise RunConflict(f"run {run_id} exists with a different manifest or spec")
            if existing["status"] == "failed" and existing["total"] == 0:
                conn.execute("DELETE FROM qaechi_batch_runs WHERE run_id = %s", (run_id,))
                existing = None
        if existing is None:
            conn.execute(
                "INSERT INTO qaechi_batch_runs (run_id, name, status, manifest_uri, spec) "
                "VALUES (%s, %s, 'ingesting', %s, %s)",
                (run_id, req.name, req.manifest, spec))

    if existing is None:
        log.info("run %s: created, reading %s", run_id, req.manifest,
                 extra=logs.fields(run_id=run_id, run_status="ingesting"))
        run = store.get_run(run_id)
        assert run is not None
        return run, True, lambda: _ingest(store, run_id, manifest)

    # Same run again. While it is still `ingesting` another request (or a restart, see
    # resume_ingesting) is storing it. Afterwards the manifest content must still match.
    if existing["status"] != "ingesting" and existing["manifest_sha256"]             and _digest(manifest) != existing["manifest_sha256"]:
        raise RunConflict(f"run {run_id} exists; the manifest at {req.manifest} has changed since")
    run = store.get_run(run_id)
    assert run is not None
    return run, False, None


def resume_ingesting(store: Store) -> list[str]:
    """On start: finish runs left in `ingesting` by a coordinator that stopped."""
    from .models import RunSpec

    with store.tx() as conn:
        rows = conn.execute("SELECT run_id, manifest_uri, spec FROM qaechi_batch_runs "
                            "WHERE status = 'ingesting' ORDER BY created_at").fetchall()
    for row in rows:
        log.info("run %s: resuming the manifest ingest", row["run_id"])
        _ingest(store, row["run_id"], Manifest(row["manifest_uri"], RunSpec.model_validate(row["spec"])))
    return [r["run_id"] for r in rows]


def _same_spec(stored: str, given: str) -> bool:
    return json.loads(stored) == json.loads(given)


def _digest(manifest: Manifest) -> str | None:
    for _ in manifest.rows():
        pass
    return manifest.sha256


def _ingest(store: Store, run_id: str, manifest: Manifest) -> None:
    seen: set[str] = set()          # documentIds: about 100 bytes each, 10 MB per 100k rows
    invalid = duplicates = 0
    problems: list[dict[str, Any]] = []
    chunk: list[tuple[Any, ...]] = []
    incremental = manifest.spec.incremental

    def problem(seq: int, message: str) -> None:
        if len(problems) < MAX_PROBLEMS:
            problems.append({"seq": seq, "message": message})

    try:
        for item in manifest.rows():
            if isinstance(item, RowError):
                invalid += 1
                problem(item.seq, item.message)
                continue
            assert isinstance(item, Row)
            doc = item.request.document_id
            if doc in seen:
                duplicates += 1
                problem(item.seq, f"duplicate documentId {doc}")
                continue
            seen.add(doc)
            chunk.append((run_id, item.seq, doc,
                          item.request.model_dump_json(by_alias=True, exclude_defaults=True),
                          item.fingerprint))
            if len(chunk) >= CHUNK:
                _copy(store, chunk, incremental)
                chunk = []
        if chunk:
            _copy(store, chunk, incremental)
    except ManifestError as exc:
        _fail(store, run_id, str(exc))
        return
    except Exception as exc:  # noqa: BLE001 - S3 errors, a broken stream: the run fails, nothing else
        log.exception("run %s: manifest ingest failed", run_id, extra=logs.fields(run_id=run_id))
        _fail(store, run_id, f"{type(exc).__name__}: {exc}")
        return

    with store.tx() as conn:
        total = conn.execute("SELECT count(*) AS n FROM qaechi_batch_items WHERE run_id = %s",
                             (run_id,)).fetchone()["n"]
        conn.execute(
            "UPDATE qaechi_batch_runs SET status = 'running', total = %s, invalid = %s, duplicates = %s, "
            "problems = %s, manifest_sha256 = %s, started_at = now() "
            "WHERE run_id = %s AND status = 'ingesting'",
            (total, invalid, duplicates, json.dumps(problems), manifest.sha256, run_id))
        # Nothing to send (an empty manifest, or every document unchanged) is a finished run.
        finish_if_done(conn, run_id)
    log.info("run %s: ingesting -> running, %d item(s) stored, %d invalid, %d duplicate", run_id, total,
             invalid, duplicates, extra=logs.fields(run_id=run_id, run_status="running"))


def _copy(store: Store, rows: list[tuple[Any, ...]], incremental: bool = False) -> None:
    with store.tx() as conn:
        conn.execute("CREATE TEMP TABLE IF NOT EXISTS qaechi_batch_load "
                     "(run_id text, seq integer, document_id text, request jsonb, fingerprint text) "
                     "ON COMMIT DELETE ROWS")
        with conn.cursor().copy("COPY qaechi_batch_load (run_id, seq, document_id, request, fingerprint) "
                                "FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        # md5 of jsonb text: jsonb prints keys in one order, so equal requests give equal digests.
        conn.execute(
            "INSERT INTO qaechi_batch_items "
            "(run_id, seq, document_id, request, fingerprint, status, result_id, finished_at) "
            "SELECT l.run_id, l.seq, l.document_id, l.request, l.fingerprint, "
            "       CASE WHEN d.document_id IS NULL THEN 'pending' ELSE 'skipped' END, "
            "       d.last_result_id, CASE WHEN d.document_id IS NULL THEN NULL ELSE now() END "
            "FROM qaechi_batch_load l LEFT JOIN qaechi_batch_documents d "
            "  ON %s AND l.fingerprint IS NOT NULL AND d.document_id = l.document_id "
            "  AND d.fingerprint = l.fingerprint AND d.request_md5 = md5(l.request::text) "
            "ON CONFLICT DO NOTHING", (incremental,))


def _fail(store: Store, run_id: str, error: str) -> None:
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_runs SET status = 'failed', error = %s, finished_at = now() "
                     "WHERE run_id = %s", (error[:1000], run_id))
    log.error("run %s failed: %s", run_id, error, extra=logs.fields(run_id=run_id, run_status="failed"))
    telemetry.run_finished("failed", None)
