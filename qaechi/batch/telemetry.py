"""OpenTelemetry metrics for the coordinator (`qaechi-batch serve`).

Off unless both are true, as in qaechi-parser:
  - the `otel` extra is installed: pip install "qaechi-batch[server,otel]"
  - an OTLP endpoint is configured: OTEL_EXPORTER_OTLP_ENDPOINT (or
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT), or QAECHI_OTEL=on to use the SDK defaults.
QAECHI_OTEL=off turns it off whatever else is set. Every function here does nothing when off.

Metrics (Prometheus names after OTLP ingestion). No label carries a runId, so the number of series
stays small however many runs there are; per-run numbers are in the API and the reports.
  qaechi_batch_jobs_published_total                    jobs sent to the job topic
  qaechi_batch_results_total{outcome}                  succeeded | retry | failed | stale | late | unknown
  qaechi_batch_timeouts_total{outcome}                 retry | failed
  qaechi_batch_runs_finished_total{status}             succeeded | completed_with_failures | cancelled | failed
  qaechi_batch_run_duration_seconds{status}            histogram, start to end of a run
  qaechi_batch_reports_total{outcome}                  written | failed
  qaechi_batch_loop_restarts_total{loop}               a background loop crashed and was restarted
  qaechi_batch_runs{status}                            gauge: runs not finished yet, by status
  qaechi_batch_items_open{status}                      gauge: pending and published items of those runs
"""

from __future__ import annotations

import logging
import os
import threading
from collections.abc import Callable, Iterable
from typing import Any

log = logging.getLogger(__name__)

_lock = threading.Lock()
_ready = False
_m: dict[str, Any] = {}

OPEN_RUN_STATUSES = ("ingesting", "running", "paused", "cancelling")


def _wanted() -> bool:
    flag = (os.getenv("QAECHI_OTEL") or "").strip().lower()
    if flag in ("0", "off", "false", "no"):
        return False
    if flag in ("1", "on", "true", "yes"):
        return True
    return any(os.getenv(k) for k in ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"))


def setup(store: Any = None) -> bool:
    """Configure the SDK once. `store` feeds the gauges. Returns True when telemetry is on."""
    global _ready
    if _ready:
        return bool(_m)
    with _lock:
        if _ready:
            return bool(_m)
        _ready = True
        if not _wanted():
            return False
        try:
            from opentelemetry import metrics
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
            from opentelemetry.sdk.metrics import MeterProvider
            from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
            from opentelemetry.sdk.resources import Resource
        except ImportError:
            log.warning("telemetry requested but the otel extra is missing: pip install 'qaechi-batch[otel]'")
            return False

        from . import __version__

        resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", "qaechi-batch"),
                                    "service.version": __version__})
        provider = MeterProvider(resource=resource,
                                 metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())])
        metrics.set_meter_provider(provider)
        install(metrics.get_meter("qaechi.batch", __version__), store)
        log.info("telemetry on: OTLP export for metrics")
        return True


def install(meter: Any, store: Any = None) -> None:
    """Create the instruments. Separate from setup() so tests can pass an in-memory meter."""
    _m.update({
        "published": meter.create_counter("qaechi.batch.jobs.published", unit="{job}",
                                          description="Jobs sent to the job topic"),
        "results": meter.create_counter("qaechi.batch.results", unit="{event}",
                                        description="Result events of batch jobs, by what they did"),
        "timeouts": meter.create_counter("qaechi.batch.timeouts", unit="{job}",
                                         description="Jobs without a result in time"),
        "finished": meter.create_counter("qaechi.batch.runs.finished", unit="{run}",
                                         description="Runs that ended, by final status"),
        "duration": meter.create_histogram("qaechi.batch.run.duration", unit="s",
                                           description="Run wall time, start to end"),
        "reports": meter.create_counter("qaechi.batch.reports", unit="{report}",
                                        description="Run reports written to QAECHI_BATCH_REPORT_URI"),
        "restarts": meter.create_counter("qaechi.batch.loop.restarts", unit="{restart}",
                                         description="Background loops restarted after a crash"),
    })
    if store is not None:
        from opentelemetry.metrics import Observation

        def observe(read: Callable[[], dict[str, int]]) -> Callable[[Any], Iterable[Any]]:
            def callback(_options: Any) -> Iterable[Any]:
                try:
                    values = read()
                except Exception:  # noqa: BLE001 - the database is away: no sample this time
                    return []
                return [Observation(n, {"status": s}) for s, n in values.items()]
            return callback

        meter.create_observable_gauge("qaechi.batch.runs", [observe(lambda: open_runs(store))], unit="{run}",
                                      description="Runs not finished yet, by status")
        meter.create_observable_gauge("qaechi.batch.items.open", [observe(lambda: open_items(store))],
                                      unit="{item}", description="Pending and published items of open runs")


def open_runs(store: Any) -> dict[str, int]:
    with store.tx() as conn:
        rows = conn.execute("SELECT status, count(*) AS n FROM qaechi_batch_runs WHERE status = ANY(%s) "
                            "GROUP BY status", (list(OPEN_RUN_STATUSES),)).fetchall()
    found = {r["status"]: r["n"] for r in rows}
    return {s: found.get(s, 0) for s in OPEN_RUN_STATUSES}


def open_items(store: Any) -> dict[str, int]:
    with store.tx() as conn:
        rows = conn.execute(
            "SELECT i.status, count(*) AS n FROM qaechi_batch_items i JOIN qaechi_batch_runs r USING (run_id) "
            "WHERE r.status = ANY(%s) AND i.status IN ('pending', 'published') GROUP BY i.status",
            (list(OPEN_RUN_STATUSES),)).fetchall()
    found = {r["status"]: r["n"] for r in rows}
    return {s: found.get(s, 0) for s in ("pending", "published")}


def reset_for_tests() -> None:
    global _ready
    with _lock:
        _ready = True  # never configure the global SDK during tests
        _m.clear()


# -- recording: no-ops when off --------------------------------------------------------------------

def published(n: int) -> None:
    if _m and n:
        _m["published"].add(n)


def result(outcome: str) -> None:
    if _m and outcome != "not-batch":
        _m["results"].add(1, {"outcome": outcome})


def timeout(outcome: str) -> None:
    if _m:
        _m["timeouts"].add(1, {"outcome": outcome})


def run_finished(status: str, seconds: float | None) -> None:
    if _m:
        _m["finished"].add(1, {"status": status})
        if seconds is not None:
            _m["duration"].record(seconds, {"status": status})


def report(outcome: str) -> None:
    if _m:
        _m["reports"].add(1, {"outcome": outcome})


def loop_restarted(name: str) -> None:
    if _m:
        _m["restarts"].add(1, {"loop": name})
