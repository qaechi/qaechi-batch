"""The coordinator end to end on a real Kafka broker and PostgreSQL.

Runs when QAECHI_TEST_KAFKA_BOOTSTRAP_SERVERS is set (CI: an apache/kafka service). A small fake
parser worker answers the jobs: one document fails with a retryable code first and succeeds on
its second attempt, one fails for good, the rest succeed. The run is followed over the HTTP API,
its report is written to a folder, and the metrics are read from an in-memory OTel reader.
"""

import json
import os
import threading
import time
import uuid

import pytest

BOOTSTRAP = os.getenv("QAECHI_TEST_KAFKA_BOOTSTRAP_SERVERS")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="set QAECHI_TEST_KAFKA_BOOTSTRAP_SERVERS")
TOKEN = "integration"


@pytest.fixture
def kafka(monkeypatch):
    admin_mod = pytest.importorskip("confluent_kafka.admin")
    suffix = uuid.uuid4().hex[:8]
    jobs, results = f"it.jobs.{suffix}", f"it.results.{suffix}"
    admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})
    for f in admin.create_topics([admin_mod.NewTopic(t, num_partitions=3, replication_factor=1)
                                  for t in (jobs, results)]).values():
        f.result(30)
    for name, value in {"QAECHI_KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP, "QAECHI_KAFKA_TOPIC_JOBS": jobs,
                        "QAECHI_KAFKA_TOPIC_RESULTS": results, "QAECHI_BATCH_GROUP_ID": f"it-{suffix}"}.items():
        monkeypatch.setenv(name, value)
    yield jobs, results
    admin.delete_topics([jobs, results])


class FakeWorker:
    """Reads jobs, answers each with a result event like qaechi-parser's queue worker."""

    def __init__(self, jobs, results):
        from confluent_kafka import Consumer, Producer

        self.consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"worker-{jobs}",
                                  "auto.offset.reset": "earliest"})
        self.consumer.subscribe([jobs])
        self.producer = Producer({"bootstrap.servers": BOOTSTRAP})
        self.results, self.seen, self.stop = results, [], threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def answer(self, job):
        req, job_id = job["request"], job["jobId"]
        doc, attempt = req["documentId"], int(job_id.rsplit("-a", 1)[1])
        status, code = "succeeded", None
        if doc == "d1" and attempt == 1:
            status, code = "failed", "rate_limited"
        if doc == "d2":
            status, code = "failed", "source_not_found"
        return {"specVersion": "1", "jobId": job_id, "runId": job["runId"], "documentId": doc,
                "docType": req.get("docType", "invoice"), "status": status,
                "resultId": f"res-{job_id}" if status == "succeeded" else None,
                "groundedness": "yes" if status == "succeeded" else None,
                "error": None if status == "succeeded" else f"{code}: {doc}", "errorCode": code, "attempts": 1}

    def run(self):
        while not self.stop.is_set():
            msg = self.consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            job = json.loads(msg.value())
            self.seen.append(job["jobId"])
            self.producer.produce(self.results, key=msg.key(), value=json.dumps(self.answer(job)).encode())
            self.producer.flush(10)

    def close(self):
        self.stop.set()
        self.thread.join(5)
        self.consumer.close()


def test_a_run_from_submit_to_report(store, kafka, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    from qaechi.batch import results, telemetry
    from qaechi.batch.api import create_app
    from qaechi.batch.client import BatchClient
    from qaechi.batch.service import Loops, start

    monkeypatch.setattr(results, "BACKOFF_SECONDS", (1, 1, 1))  # retry at once, not after 30 s
    reader = InMemoryMetricReader()
    telemetry.reset_for_tests()
    telemetry.install(MeterProvider(metric_readers=[reader]).get_meter("test"), store)

    manifest = tmp_path / "m.jsonl"
    manifest.write_text("".join(json.dumps({"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice"})
                                + "\n" for i in range(12)), encoding="utf-8")
    worker = FakeWorker(*kafka)
    worker.thread.start()
    loops = Loops()
    health = start(store, loops, report_uri=str(tmp_path / "reports"))
    try:
        client = BatchClient(token=TOKEN, http=TestClient(create_app(store, token=TOKEN, health=health)))
        run = client.submit(str(manifest), {"failThreshold": 0.1, "maxInFlight": 4}, run_id="it-1")
        run = client.wait(run.run_id, poll=0.5, timeout=120)
        assert run.status == "succeeded", run.counts          # 1 of 12 failed: within 0.1
        assert run.counts == {"succeeded": 11, "failed": 1}
        failed = client.items("it-1", status="failed")
        assert [(i.document_id, i.error_code) for i in failed] == [("d2", "source_not_found")]
        d1 = next(i for i in client.items("it-1") if i.document_id == "d1")
        assert d1.attempt == 2 and d1.status == "succeeded"
        assert sorted(j for j in worker.seen if j.startswith("qb-it-1-2-")) == ["qb-it-1-2-a1", "qb-it-1-2-a2"]

        for _ in range(60):  # the report loop runs every 15 s at most
            if client.get("it-1").report_uri:
                break
            time.sleep(0.5)
        folder = tmp_path / "reports" / "it-1"
        assert {p.name for p in folder.iterdir()} == {"report.json", "items.csv", "report.html"}
        assert all(v for k, v in health().items() if k.startswith("loop."))
    finally:
        loops.shutdown(timeout=20)
        worker.close()

    seen = {}
    for rm in reader.get_metrics_data().resource_metrics:
        for sm in rm.scope_metrics:
            for m in sm.metrics:
                seen[m.name] = {tuple(sorted(p.attributes.items())): p.value for p in m.data.data_points
                                if hasattr(p, "value")}
    assert sum(seen["qaechi.batch.jobs.published"].values()) == 13
    assert seen["qaechi.batch.results"][(("outcome", "retry"),)] == 1
    assert seen["qaechi.batch.runs.finished"][(("status", "succeeded"),)] == 1
    assert seen["qaechi.batch.reports"][(("outcome", "written"),)] == 1
    telemetry.reset_for_tests()
