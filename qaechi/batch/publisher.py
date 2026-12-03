"""The publish loop: pending items go to the parser's job topic, a window at a time.

Only as many jobs as fit in the window are on the topic at once: a run's own `maxInFlight`, and
QAECHI_BATCH_MAX_IN_FLIGHT over all runs. Millions of documents are never dumped on the topic, so
pause and cancel act at once, and a large run does not hold back other runs or live jobs. Running
runs share the global window in turns.

Each job is `{"specVersion": "1", "jobId": "qb-{runId}-{seq}-a{attempt}", "runId", "request"}`,
keyed by documentId, as in the job contract. Items are taken with FOR UPDATE SKIP LOCKED, so
coordinator replicas never publish the same item, and marked `published` only after Kafka
confirmed delivery. A coordinator that dies in between leaves them `pending`; they are sent again
with the same jobId, and the parser worker skips a job it has already finished.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from typing import Any, Protocol

from qaechi.contracts import SPEC_VERSION

from . import config, telemetry
from .models import job_id
from .store import Store

log = logging.getLogger("qaechi.batch.publisher")


class Producer(Protocol):
    def send(self, topic: str, key: str, value: bytes) -> None: ...

    def flush(self) -> None:
        """Wait until everything sent is delivered. Raises if any message failed."""


def encode(run_id: str, seq: int, attempt: int, request: dict[str, Any]) -> bytes:
    return json.dumps({"specVersion": SPEC_VERSION, "jobId": job_id(run_id, seq, attempt),
                       "runId": run_id, "request": request}, ensure_ascii=False).encode()


def publish_once(store: Store, producer: Producer, *, max_in_flight: int | None = None,
                 topic: str | None = None, chunk: int = 500) -> int:
    """Fill the windows once. Returns the number of jobs published."""
    limit = config.max_in_flight() if max_in_flight is None else max_in_flight
    topic = topic or config.topic_jobs()
    published = 0
    with store.tx() as conn:
        runs = conn.execute(
            "SELECT r.run_id, (r.spec->>'maxInFlight')::int AS window, "
            "       count(i.*) FILTER (WHERE i.status = 'published') AS inflight "
            "FROM qaechi_batch_runs r LEFT JOIN qaechi_batch_items i USING (run_id) "
            "WHERE r.status = 'running' GROUP BY r.run_id ORDER BY r.created_at").fetchall()
        inflight = conn.execute("SELECT count(*) AS n FROM qaechi_batch_items i "
                                "JOIN qaechi_batch_runs r USING (run_id) "
                                "WHERE i.status = 'published' AND r.status IN "
                                "('running', 'paused', 'cancelling')").fetchone()["n"]
    free = limit - inflight
    if free <= 0 or not runs:
        return 0

    # Turns: each run gets an equal share of the free window, up to its own; what a run cannot use
    # goes to the next turn.
    wants = {r["run_id"]: max(0, (r["window"] or 500) - r["inflight"]) for r in runs}
    while free > 0 and any(wants.values()):
        share = max(1, free // sum(1 for w in wants.values() if w))
        progress = 0
        for run_id, want in wants.items():
            if not want or free <= 0:
                continue
            ask = min(want, share, free, chunk)
            n = _publish_run(store, producer, run_id, ask, topic)
            # Fewer than asked: nothing more is pending (or due) for this run now.
            wants[run_id] = 0 if n < ask else want - n
            free -= n
            published += n
            progress += n
        if not progress:
            break
    telemetry.published(published)
    return published


def _publish_run(store: Store, producer: Producer, run_id: str, n: int, topic: str) -> int:
    with store.tx() as conn:
        # The run row is locked too, so a pause or cancel waits for this batch and then holds.
        if conn.execute("SELECT 1 FROM qaechi_batch_runs WHERE run_id = %s AND status = 'running' "
                        "FOR UPDATE", (run_id,)).fetchone() is None:
            return 0
        items = conn.execute(
            "SELECT seq, document_id, attempt, request FROM qaechi_batch_items "
            "WHERE run_id = %s AND status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= now()) "
            "ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED", (run_id, n)).fetchall()
        if not items:
            return 0
        for it in items:
            producer.send(topic, it["document_id"], encode(run_id, it["seq"], it["attempt"] + 1, it["request"]))
        producer.flush()  # raises on a failed delivery: the transaction rolls back, items stay pending
        conn.execute(
            "UPDATE qaechi_batch_items SET status = 'published', attempt = attempt + 1, "
            "job_id = 'qb-' || run_id || '-' || seq || '-a' || (attempt + 1), published_at = now(), "
            "next_attempt_at = NULL WHERE run_id = %s AND seq = ANY(%s)",
            (run_id, [it["seq"] for it in items]))
    return len(items)


def run_loop(store: Store, producer: Producer, stop: Callable[[], bool], *, idle: float = 1.0,
             sleep: Callable[[float], None] = time.sleep) -> None:
    """Publish until stop() is true. Waits `idle` seconds when there was nothing to send."""
    while not stop():
        try:
            n = publish_once(store, producer)
        except Exception:  # noqa: BLE001 - Kafka or the database is away: try again shortly
            log.exception("publish failed, retrying")
            n = 0
            sleep(min(30.0, idle * 5))
        if n:
            log.info("published %d job(s)", n)
        else:
            sleep(idle)


class KafkaProducer:
    """confluent-kafka with the parser's producer settings: acks=all, idempotence, zstd."""

    def __init__(self, conf: dict[str, str] | None = None) -> None:
        from confluent_kafka import Producer as _Producer

        self._errors: list[str] = []
        self._p = _Producer({"bootstrap.servers": config.kafka_bootstrap_servers(), "acks": "all",
                             "enable.idempotence": True, "compression.type": "zstd",
                             "linger.ms": 20, **config.kafka_conf(), **(conf or {})})

    def _report(self, err: Any, msg: Any) -> None:
        if err is not None:
            self._errors.append(str(err))

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._p.produce(topic, key=key.encode(), value=value, on_delivery=self._report)
                return
            except BufferError:  # the local queue is full: deliver some first
                self._p.poll(0.5)

    def flush(self, timeout: float = 30.0) -> None:
        left = self._p.flush(timeout)
        errors, self._errors = self._errors, []
        if left or errors:
            raise RuntimeError(f"Kafka delivery failed: {left} undelivered, errors: {errors[:3]}")
