"""OTel metrics: off by default, and counted at the right places when on (in-memory reader)."""

import json

import pytest
from qaechi.contracts import ResultEvent

from qaechi.batch import publisher, report, telemetry
from qaechi.batch.ingest import create_run
from qaechi.batch.models import RunRequest
from qaechi.batch.results import check_timeouts, handle_message

pytest.importorskip("opentelemetry.sdk")
from opentelemetry.sdk.metrics import MeterProvider  # noqa: E402
from opentelemetry.sdk.metrics.export import InMemoryMetricReader  # noqa: E402


class Producer:
    def send(self, topic, key, value):
        pass

    def flush(self):
        pass


@pytest.fixture
def metrics(store):
    reader = InMemoryMetricReader()
    telemetry.reset_for_tests()
    telemetry.install(MeterProvider(metric_readers=[reader]).get_meter("test"), store)

    def read():
        out = {}
        for rm in reader.get_metrics_data().resource_metrics:
            for sm in rm.scope_metrics:
                for m in sm.metrics:
                    out[m.name] = {tuple(sorted(p.attributes.items())): getattr(p, "value", getattr(p, "count", None))
                                   for p in m.data.data_points}
        return out

    yield read
    telemetry.reset_for_tests()


def event(job_id, status="succeeded", code=None):
    return ResultEvent.model_validate({
        "specVersion": "1", "jobId": job_id, "documentId": "d", "docType": "invoice", "status": status,
        "resultId": "r" if status == "succeeded" else None, "error": None if status == "succeeded" else "x",
        "errorCode": code, "runId": "r1", "attempts": 1}).to_json()


def test_off_without_an_endpoint(monkeypatch):
    for name in ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "QAECHI_OTEL"):
        monkeypatch.delenv(name, raising=False)
    assert telemetry._wanted() is False
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318")
    assert telemetry._wanted() is True
    monkeypatch.setenv("QAECHI_OTEL", "off")
    assert telemetry._wanted() is False
    telemetry.reset_for_tests()
    telemetry.published(3)  # no instruments: nothing happens
    telemetry.result("succeeded")


def test_a_run_is_counted(store, tmp_path, metrics):
    path = tmp_path / "m.jsonl"
    path.write_text("".join(json.dumps({"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice"}) + "\n"
                            for i in range(3)), encoding="utf-8")
    create_run(store, RunRequest.model_validate({"manifest": str(path), "runId": "r1",
                                                 "spec": {"failThreshold": 0.5, "timeoutSeconds": 60}}))
    publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs")
    m = metrics()
    assert m["qaechi.batch.jobs.published"] == {(): 3}
    assert m["qaechi.batch.runs"][(("status", "running"),)] == 1
    assert m["qaechi.batch.items.open"] == {(("status", "pending"),): 0, (("status", "published"),): 3}

    handle_message(store, event("qb-r1-1-a1"))
    handle_message(store, event("qb-r1-2-a1", "failed", "source_not_found"))
    handle_message(store, event("not-a-batch-job"))
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET published_at = now() - interval '2 minutes' WHERE seq = 3")
    check_timeouts(store)  # retried: onTimeout defaults to true
    report.report_once(store, str(tmp_path / "reports"))  # not finished: nothing to write

    m = metrics()
    assert m["qaechi.batch.results"] == {(("outcome", "succeeded"),): 1, (("outcome", "failed"),): 1}
    assert m["qaechi.batch.timeouts"] == {(("outcome", "retry"),): 1}
    assert "qaechi.batch.runs.finished" not in m

    publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs")
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET next_attempt_at = NULL WHERE seq = 3")
    publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs")
    handle_message(store, event("qb-r1-3-a2"))
    assert report.report_once(store, str(tmp_path / "reports")) == ["r1"]

    m = metrics()
    assert m["qaechi.batch.runs.finished"] == {(("status", "succeeded"),): 1}
    assert m["qaechi.batch.run.duration"] == {(("status", "succeeded"),): 1}  # one sample
    assert m["qaechi.batch.reports"] == {(("outcome", "written"),): 1}
    assert m["qaechi.batch.jobs.published"] == {(): 4}
    assert m["qaechi.batch.runs"][(("status", "running"),)] == 0
