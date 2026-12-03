"""`qaechi-batch serve`: the HTTP API and the three background loops in one process.

    publish   pending items -> the job topic, within the in-flight windows
    results   result events -> items, retries, run completion
    timeouts  items without a result in time
    reports   finished runs -> QAECHI_BATCH_REPORT_URI (when set)

All state is in PostgreSQL, so the process can stop at any moment: on start it creates the tables,
finishes manifests left half stored, and carries on. Several replicas may run: items are taken
with SKIP LOCKED and result partitions are shared by the consumer group.
"""

from __future__ import annotations

import logging
import signal
import threading
from collections.abc import Callable
from typing import Any

from . import config, publisher, report, results
from .ingest import resume_ingesting
from .store import Store

log = logging.getLogger("qaechi.batch.service")


class Loops:
    """Background threads that restart their loop after a crash, and report whether they run."""

    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.threads: dict[str, threading.Thread] = {}
        self.failures: dict[str, str] = {}

    def stop(self) -> bool:
        return self.stop_event.is_set()

    def start(self, name: str, target: Callable[[], None], *, restart_after: float = 5.0) -> None:
        def run() -> None:
            while not self.stop():
                try:
                    target()
                    return
                except Exception as exc:  # noqa: BLE001 - logged, reported by /health, restarted
                    self.failures[name] = f"{type(exc).__name__}: {exc}"
                    log.exception("%s loop stopped, restarting in %.0fs", name, restart_after)
                    self.stop_event.wait(restart_after)

        thread = threading.Thread(target=run, name=f"qaechi-batch-{name}", daemon=True)
        self.threads[name] = thread
        thread.start()

    def health(self) -> dict[str, Any]:
        body: dict[str, Any] = {f"loop.{n}": t.is_alive() for n, t in self.threads.items()}
        if self.failures:
            body["lastErrors"] = dict(self.failures)
        return body

    def shutdown(self, timeout: float = 10.0) -> None:
        self.stop_event.set()
        for t in self.threads.values():
            t.join(timeout)


def serve(host: str = "127.0.0.1", port: int = 3200) -> None:
    import uvicorn

    from .api import create_app

    token = config.internal_token()
    store = Store(config.database_url())
    store.migrate()
    loops = Loops()

    def consume() -> None:
        consumer = results.kafka_consumer()
        try:
            results.consume(store, consumer, loops.stop)
        finally:
            consumer.close()

    loops.start("ingest", lambda: resume_ingesting(store))
    loops.start("publish", lambda: publisher.run_loop(store, publisher.KafkaProducer(), loops.stop))
    loops.start("results", consume)
    loops.start("timeouts", lambda: results.timeout_loop(store, loops.stop))
    report_uri = config.report_uri()
    if report_uri:
        loops.start("reports", lambda: report.report_loop(store, report_uri, loops.stop))

    def health() -> dict[str, Any]:
        body = loops.health()
        body.pop("loop.ingest", None)  # a one-off at start
        return body

    app = create_app(store, token=token, health=health)
    server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="info"))
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: setattr(server, "should_exit", True))
    log.info("qaechi-batch on http://%s:%d, jobs to %s, results from %s", host, port,
             config.topic_jobs(), config.topic_results())
    try:
        server.run()
    finally:
        loops.shutdown()
        store.close()
