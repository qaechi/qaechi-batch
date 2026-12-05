"""Results, retries, timeouts and run control.

Result events come from the parser's results topic (consumer group QAECHI_BATCH_GROUP_ID). Events
whose jobId does not start with `qb-` are live jobs and are passed over. For the rest:

| Event | Item |
|---|---|
| `succeeded` for the item's current job, or for an earlier attempt while it is still open | succeeded |
| `failed`, retryable, attempts left | pending again, sent after a backoff (30 s, 2 min, 8 min) with a new jobId |
| `failed`, permanent, or no attempts left | failed |
| no result within the spec's `timeoutSeconds` | `onTimeout: true`: retried like a failure; else failed, `timeout` |
| anything for an item that is already finished or cancelled | recorded in the log, nothing changes |

A success is also recorded in qaechi_batch_documents (with the item's fingerprint), which lets
later incremental runs skip the document while it is unchanged.

Retryable or not comes from the event's `errorCode` (parser 2.6+); for older parsers from the
error text. A code or text that cannot be told apart is retried. A run ends when no item is pending
or published: `succeeded` if the failed share is at most `failThreshold`, else
`completed_with_failures`; a cancelled run ends as `cancelled`.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from typing import Any

from pydantic import ValidationError
from qaechi.contracts import ResultEvent

from . import config, logs, telemetry
from .models import FINAL_RUN_STATUSES, parse_job_id
from .store import Store

log = logging.getLogger("qaechi.batch.results")

PERMANENT = frozenset({"source_not_found", "source_too_large", "unsupported_format", "invalid_request",
                       "max_attempts"})
# Parsers before 2.6 send no errorCode: the error text tells the same for the common cases.
PERMANENT_TEXT = re.compile(r"source not found|not found:|larger than|too large|unsupported format|"
                            r"encrypted pdf|nothing to extract|invalid source|outside|gave up after",
                            re.IGNORECASE)
BACKOFF_SECONDS = (30, 120, 480)
OPEN = ("pending", "published")


def retryable(error_code: str | None, error: str | None) -> bool:
    if error_code:
        return error_code not in PERMANENT  # unknown codes are `internal`: retryable
    return not (error and PERMANENT_TEXT.search(error))


def backoff(attempt: int) -> int:
    return BACKOFF_SECONDS[min(max(attempt, 1), len(BACKOFF_SECONDS)) - 1]


class InvalidState(Exception):
    """The run is not in a state that allows this (HTTP 409)."""


class NotFound(Exception):
    pass


# -- results -------------------------------------------------------------------------------------

def apply_result(store: Store, event: ResultEvent) -> str:
    """Record one result event. Returns what happened, for the log and tests."""
    parsed = parse_job_id(event.job_id)
    if parsed is None:
        return "not-batch"
    run_id, seq, _attempt = parsed
    with store.tx() as conn:
        item = conn.execute(
            "SELECT i.status, i.job_id, i.attempt, i.attempt_base, r.spec->'retry' AS retry "
            "FROM qaechi_batch_items i JOIN qaechi_batch_runs r USING (run_id) "
            "WHERE i.run_id = %s AND i.seq = %s FOR UPDATE OF i", (run_id, seq)).fetchone()
        if item is None:
            return "unknown"
        current = item["job_id"] == event.job_id
        if item["status"] not in OPEN:
            log.info("job %s: result %s for a %s item, recorded only", event.job_id, event.status, item["status"])
            if event.status == "succeeded" and item["status"] == "cancelled":
                conn.execute("UPDATE qaechi_batch_items SET result_id = %s, groundedness = %s "
                             "WHERE run_id = %s AND seq = %s", (event.result_id, event.groundedness, run_id, seq))
            return "late"
        if event.status == "succeeded":
            # An earlier attempt that finished after all is as good as the current one.
            conn.execute(
                "UPDATE qaechi_batch_items SET status = 'succeeded', result_id = %s, groundedness = %s, "
                "error = NULL, error_code = NULL, next_attempt_at = NULL, finished_at = now() "
                "WHERE run_id = %s AND seq = %s", (event.result_id, event.groundedness, run_id, seq))
            remember(conn, run_id, seq, event.result_id)
            outcome = "succeeded"
        elif not current:
            log.info("job %s: failure of an earlier attempt, ignored (now %s)", event.job_id, item["job_id"])
            return "stale"
        else:
            outcome = _fail_or_retry(conn, run_id, seq, item, event.error, event.error_code,
                                     retry_ok=retryable(event.error_code, event.error))
        finish_if_done(conn, run_id)
    return outcome


def remember(conn: Any, run_id: str, seq: int, result_id: str | None) -> None:
    """Record a document's successful extraction, so later incremental runs can skip it while its
    fingerprint and request stay the same. Items without a fingerprint are not recorded."""
    conn.execute(
        "INSERT INTO qaechi_batch_documents "
        "(document_id, fingerprint, request_md5, last_run_id, last_result_id, updated_at) "
        "SELECT document_id, fingerprint, md5(request::text), run_id, %s, now() FROM qaechi_batch_items "
        "WHERE run_id = %s AND seq = %s AND fingerprint IS NOT NULL "
        "ON CONFLICT (document_id) DO UPDATE SET fingerprint = EXCLUDED.fingerprint, "
        "request_md5 = EXCLUDED.request_md5, last_run_id = EXCLUDED.last_run_id, "
        "last_result_id = EXCLUDED.last_result_id, updated_at = now()", (result_id, run_id, seq))


def _fail_or_retry(conn: Any, run_id: str, seq: int, item: dict[str, Any], error: str | None,
                   error_code: str | None, *, retry_ok: bool) -> str:
    max_attempts = int((item["retry"] or {}).get("maxAttempts", 3))
    tries = item["attempt"] - item["attempt_base"]
    if retry_ok and tries < max_attempts:
        conn.execute(
            "UPDATE qaechi_batch_items SET status = 'pending', error = %s, error_code = %s, "
            "next_attempt_at = now() + make_interval(secs => %s) WHERE run_id = %s AND seq = %s",
            (error, error_code, backoff(tries), run_id, seq))
        return "retry"
    conn.execute(
        "UPDATE qaechi_batch_items SET status = 'failed', error = %s, error_code = %s, "
        "next_attempt_at = NULL, finished_at = now() WHERE run_id = %s AND seq = %s",
        (error, error_code, run_id, seq))
    return "failed"


def finish_if_done(conn: Any, run_id: str) -> str | None:
    """End the run when nothing is pending or published. Returns the final status, if it ended."""
    run = conn.execute("SELECT status, (spec->>'failThreshold')::float AS threshold, total, "
                       "extract(epoch FROM now() - started_at)::float AS seconds "
                       "FROM qaechi_batch_runs WHERE run_id = %s FOR UPDATE", (run_id,)).fetchone()
    if run is None or run["status"] not in ("running", "cancelling"):
        return None
    counts = {r["status"]: r["n"] for r in conn.execute(
        "SELECT status, count(*) AS n FROM qaechi_batch_items WHERE run_id = %s GROUP BY status",
        (run_id,)).fetchall()}
    if run["status"] == "cancelling":
        if counts.get("published"):
            return None
        status = "cancelled"
    else:
        if counts.get("pending") or counts.get("published"):
            return None
        threshold = 0.02 if run["threshold"] is None else run["threshold"]
        failed_share = counts.get("failed", 0) / max(run["total"], 1)
        status = "completed_with_failures" if failed_share > threshold else "succeeded"
    conn.execute("UPDATE qaechi_batch_runs SET status = %s, finished_at = now() WHERE run_id = %s",
                 (status, run_id))
    log.info("run %s finished: %s %s", run_id, status, counts,
             extra=logs.fields(run_id=run_id, run_status=status))
    telemetry.run_finished(status, run["seconds"])
    return status


# -- timeouts ------------------------------------------------------------------------------------

def check_timeouts(store: Store, limit: int = 1000) -> int:
    """Items published longer ago than their run's timeoutSeconds. Returns how many were handled."""
    with store.tx() as conn:
        items = conn.execute(
            "SELECT i.run_id, i.seq, i.job_id, i.attempt, i.attempt_base, r.spec->'retry' AS retry "
            "FROM qaechi_batch_items i JOIN qaechi_batch_runs r USING (run_id) "
            "WHERE i.status = 'published' AND r.status IN ('running', 'paused', 'cancelling') "
            "AND i.published_at < now() - make_interval(secs => coalesce((r.spec->>'timeoutSeconds')::int, 2100)) "
            "ORDER BY i.published_at LIMIT %s FOR UPDATE OF i SKIP LOCKED", (limit,)).fetchall()
        runs = set()
        for it in items:
            on_timeout = bool((it["retry"] or {}).get("onTimeout", True))
            outcome = _fail_or_retry(conn, it["run_id"], it["seq"], it, "no result in time", "timeout",
                                     retry_ok=on_timeout)
            log.warning("job %s: no result in time, %s", it["job_id"], outcome,
                        extra=logs.fields(job_id=it["job_id"], run_id=it["run_id"], outcome=outcome))
            telemetry.timeout(outcome)
            runs.add(it["run_id"])
        for run_id in runs:
            finish_if_done(conn, run_id)
    return len(items)


# -- control -------------------------------------------------------------------------------------

def _changed(run_id: str, old: str, new: str) -> None:
    """One line per status change of a run (after the change is committed)."""
    log.info("run %s: %s -> %s", run_id, old, new, extra=logs.fields(run_id=run_id, run_status=new))


def _lock_run(conn: Any, run_id: str) -> dict[str, Any]:
    run = conn.execute("SELECT status FROM qaechi_batch_runs WHERE run_id = %s FOR UPDATE",
                       (run_id,)).fetchone()
    if run is None:
        raise NotFound(run_id)
    return run


def pause(store: Store, run_id: str) -> str:
    """Stop publishing. Jobs already on the topic still finish and are recorded."""
    with store.tx() as conn:
        status = _lock_run(conn, run_id)["status"]
        if status == "paused":
            return status
        if status != "running":
            raise InvalidState(f"run {run_id} is {status}; only a running run can be paused")
        conn.execute("UPDATE qaechi_batch_runs SET status = 'paused' WHERE run_id = %s", (run_id,))
    _changed(run_id, status, "paused")
    return "paused"


def resume(store: Store, run_id: str) -> str:
    with store.tx() as conn:
        status = _lock_run(conn, run_id)["status"]
        if status == "running":
            return status
        if status != "paused":
            raise InvalidState(f"run {run_id} is {status}; only a paused run can be resumed")
        conn.execute("UPDATE qaechi_batch_runs SET status = 'running' WHERE run_id = %s", (run_id,))
        new = finish_if_done(conn, run_id) or "running"
    _changed(run_id, status, new)
    return new


def cancel(store: Store, run_id: str) -> str:
    """Pending items are cancelled. Jobs already on the topic cannot be taken back: the run waits
    for them (`cancelling`) and records their results, then ends as `cancelled`."""
    with store.tx() as conn:
        status = _lock_run(conn, run_id)["status"]
        if status in ("cancelling", "cancelled"):
            return status
        if status in FINAL_RUN_STATUSES:
            raise InvalidState(f"run {run_id} has finished ({status})")
        if status == "ingesting":
            raise InvalidState(f"run {run_id} is still reading its manifest; cancel it when it runs")
        conn.execute("UPDATE qaechi_batch_items SET status = 'cancelled', next_attempt_at = NULL, "
                     "finished_at = now() WHERE run_id = %s AND status = 'pending'", (run_id,))
        conn.execute("UPDATE qaechi_batch_runs SET status = 'cancelling' WHERE run_id = %s", (run_id,))
        new = finish_if_done(conn, run_id) or "cancelling"
    _changed(run_id, status, new)
    return new


def retry_failed(store: Store, run_id: str) -> int:
    """Send the failed items again, each with a fresh count of attempts. Reopens a finished run."""
    with store.tx() as conn:
        status = _lock_run(conn, run_id)["status"]
        if status not in ("running", "paused", "succeeded", "completed_with_failures"):
            raise InvalidState(f"run {run_id} is {status}; failed items cannot be retried")
        n = conn.execute(
            "UPDATE qaechi_batch_items SET status = 'pending', attempt_base = attempt, next_attempt_at = NULL, "
            "finished_at = NULL WHERE run_id = %s AND status = 'failed'", (run_id,)).rowcount
        if n and status in ("succeeded", "completed_with_failures"):
            # The report is written again when the run ends again.
            conn.execute("UPDATE qaechi_batch_runs SET status = 'running', finished_at = NULL, "
                         "report_uri = NULL WHERE run_id = %s", (run_id,))
    log.info("run %s: %d failed item(s) sent again", run_id, n, extra=logs.fields(run_id=run_id))
    if n and status in ("succeeded", "completed_with_failures"):
        _changed(run_id, status, "running")
    return n


# -- loops ---------------------------------------------------------------------------------------

def consume(store: Store, consumer: Any, stop: Callable[[], bool], *, poll: float = 1.0) -> None:
    """Read result events until stop(). Each offset is committed after the event is recorded."""
    while not stop():
        msg = consumer.poll(poll)
        if msg is None:
            continue
        if msg.error():
            if msg.error().fatal():
                raise RuntimeError(f"fatal Kafka error: {msg.error()}")
            log.warning("Kafka: %s", msg.error())
            continue
        handle_message(store, msg.value())
        consumer.commit(message=msg, asynchronous=False)


def handle_message(store: Store, value: bytes | None) -> str:
    try:
        event = ResultEvent.model_validate_json(value or b"")
    except ValidationError as exc:
        log.warning("unreadable result event skipped: %d error(s)", exc.error_count())
        return "unreadable"
    with logs.context(job_id=event.job_id, run_id=event.run_id, document_id=event.document_id):
        while True:
            try:
                outcome = apply_result(store, event)
                telemetry.result(outcome)
                return outcome
            except Exception:  # noqa: BLE001 - the database is away: hold this offset and retry
                log.exception("job %s: could not record the result, retrying", event.job_id)
                time.sleep(2)


def kafka_consumer() -> Any:
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": config.kafka_bootstrap_servers(), "group.id": config.group_id(),
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         **config.kafka_conf()})
    consumer.subscribe([config.topic_results()])
    return consumer


def timeout_loop(store: Store, stop: Callable[[], bool], *, every: float = 15.0,
                 sleep: Callable[[float], None] | None = None) -> None:
    wait = sleep or time.sleep
    while not stop():
        try:
            check_timeouts(store)
        except Exception:  # noqa: BLE001 - try again on the next round
            log.exception("timeout check failed")
        wait(every)
