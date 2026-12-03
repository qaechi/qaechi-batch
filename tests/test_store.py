"""Schema, run creation (streaming COPY, idempotent) and the publish window, on real PostgreSQL."""

import json
import threading

import pytest

from qaechi.batch import ingest, publisher
from qaechi.batch.ingest import RunConflict, create_run, resume_ingesting
from qaechi.batch.models import RunRequest, parse_job_id


def manifest(path, n, start=0, extra=()):
    rows = [{"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice"} for i in range(start, start + n)]
    path.write_text("".join(json.dumps(r) + "\n" for r in [*rows, *extra]), encoding="utf-8")
    return str(path)


def req(path, run_id="r1", **spec):
    return RunRequest.model_validate({"manifest": path, "runId": run_id, "spec": spec})


class FakeProducer:
    def __init__(self, fail=False):
        self.sent, self.fail, self.pending = [], fail, []

    def send(self, topic, key, value):
        self.pending.append((topic, key, json.loads(value)))

    def flush(self):
        if self.fail:
            self.pending.clear()
            raise RuntimeError("broker down")
        self.sent += self.pending
        self.pending = []


def statuses(store, run_id="r1"):
    return store.counts(run_id)


def test_migrate_twice_is_harmless(store):
    store.migrate()
    store.migrate()


def test_create_run_stores_items_and_problems(store, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "CHUNK", 7)  # several COPY chunks
    path = manifest(tmp_path / "m.jsonl", 20, extra=[
        {"documentId": "d3", "source": "x.pdf", "docType": "invoice"},  # duplicate
        {"documentId": "bad", "source": "../x.pdf", "docType": "invoice"}])
    run, created = create_run(store, req(path))
    assert created and run.status == "running" and run.total == 20
    assert (run.invalid, run.duplicates) == (1, 1)
    assert [p["seq"] for p in run.problems] == [21, 22]
    assert run.counts == {"pending": 20} and run.manifest_sha256 and run.started_at


def test_same_run_again_is_idempotent(store, tmp_path):
    path = manifest(tmp_path / "m.jsonl", 3)
    first, _ = create_run(store, req(path))
    again, created = create_run(store, req(path))
    assert not created and again.run_id == first.run_id and again.total == 3


def test_conflicts(store, tmp_path):
    path = manifest(tmp_path / "m.jsonl", 3)
    create_run(store, req(path))
    with pytest.raises(RunConflict):
        create_run(store, req(path, maxInFlight=7))           # another spec
    with pytest.raises(RunConflict):
        create_run(store, req(manifest(tmp_path / "o.jsonl", 3)))  # another manifest
    manifest(tmp_path / "m.jsonl", 4)                          # same URI, changed content
    with pytest.raises(RunConflict, match="changed"):
        create_run(store, req(path))


def test_unreadable_manifest_fails_the_run_and_can_be_created_again(store, tmp_path):
    path = str(tmp_path / "m.jsonl")
    run, _ = create_run(store, req(path))
    assert run.status == "failed" and "not found" in run.error and run.total == 0
    manifest(tmp_path / "m.jsonl", 2)
    run, created = create_run(store, req(path))
    assert created and run.status == "running" and run.total == 2


def test_empty_manifest_is_a_finished_run(store, tmp_path):
    run, _ = create_run(store, req(manifest(tmp_path / "m.jsonl", 0)))
    assert run.status == "succeeded" and run.finished_at


def test_an_interrupted_ingest_is_resumed(store, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "CHUNK", 5)
    path = manifest(tmp_path / "m.jsonl", 12)
    real = ingest._copy
    calls = {"n": 0}

    def dying_copy(db, rows, incremental=False):
        calls["n"] += 1
        if calls["n"] == 2:
            raise KeyboardInterrupt  # the process stops mid-ingest
        real(db, rows, incremental)

    monkeypatch.setattr(ingest, "_copy", dying_copy)
    with pytest.raises(KeyboardInterrupt):
        create_run(store, req(path))
    assert store.get_run("r1").status == "ingesting" and store.counts("r1") == {"pending": 5}

    monkeypatch.setattr(ingest, "_copy", real)
    assert resume_ingesting(store) == ["r1"]
    run = store.get_run("r1")
    assert run.status == "running" and run.total == 12 and run.duplicates == 0


def test_publish_respects_the_run_window(store, tmp_path):
    create_run(store, req(manifest(tmp_path / "m.jsonl", 10), maxInFlight=4))
    producer = FakeProducer()
    assert publisher.publish_once(store, producer, max_in_flight=100, topic="jobs") == 4
    assert publisher.publish_once(store, producer, max_in_flight=100, topic="jobs") == 0  # window full
    assert statuses(store) == {"published": 4, "pending": 6}

    topic, key, body = producer.sent[0]
    assert (topic, key) == ("jobs", "d0")
    assert body["jobId"] == "qb-r1-1-a1" and body["runId"] == "r1" and body["specVersion"] == "1"
    assert body["request"]["documentId"] == "d0" and parse_job_id(body["jobId"]) == ("r1", 1, 1)
    from qaechi.contracts import JobMessage

    assert JobMessage.model_validate(body).run_id == "r1"  # the contract reads it

    with store.tx() as conn:  # two results came back
        conn.execute("UPDATE qaechi_batch_items SET status = 'succeeded' WHERE run_id = 'r1' AND seq <= 2")
    assert publisher.publish_once(store, producer, max_in_flight=100, topic="jobs") == 2
    assert [b["jobId"] for _, _, b in producer.sent[4:]] == ["qb-r1-5-a1", "qb-r1-6-a1"]


def test_global_window_is_shared_between_runs(store, tmp_path):
    create_run(store, req(manifest(tmp_path / "a.jsonl", 50), "ra"))
    create_run(store, req(manifest(tmp_path / "b.jsonl", 3, start=100), "rb"))
    producer = FakeProducer()
    assert publisher.publish_once(store, producer, max_in_flight=10, topic="jobs") == 10
    assert store.counts("rb") == {"published": 3}   # the small run is not starved
    assert store.counts("ra")["published"] == 7


def test_failed_delivery_leaves_items_pending_and_resends_the_same_job(store, tmp_path):
    create_run(store, req(manifest(tmp_path / "m.jsonl", 2)))
    with pytest.raises(RuntimeError):
        publisher.publish_once(store, FakeProducer(fail=True), max_in_flight=10, topic="jobs")
    assert statuses(store) == {"pending": 2}
    ok = FakeProducer()
    publisher.publish_once(store, ok, max_in_flight=10, topic="jobs")
    assert [b["jobId"] for _, _, b in ok.sent] == ["qb-r1-1-a1", "qb-r1-2-a1"]


def test_paused_runs_and_backoff_are_not_published(store, tmp_path):
    create_run(store, req(manifest(tmp_path / "m.jsonl", 3)))
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET next_attempt_at = now() + interval '1 hour' WHERE seq = 1")
    producer = FakeProducer()
    assert publisher.publish_once(store, producer, max_in_flight=10, topic="jobs") == 2
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET status = 'pending', next_attempt_at = NULL")
        conn.execute("UPDATE qaechi_batch_runs SET status = 'paused'")
    assert publisher.publish_once(store, producer, max_in_flight=10, topic="jobs") == 0


def test_two_publishers_never_send_an_item_twice(store, tmp_path):
    create_run(store, req(manifest(tmp_path / "m.jsonl", 200), maxInFlight=1000))
    producers = [FakeProducer(), FakeProducer()]
    barrier = threading.Barrier(2)

    def work(p):
        barrier.wait()
        for _ in range(20):
            publisher.publish_once(store, p, max_in_flight=1000, topic="jobs", chunk=10)

    threads = [threading.Thread(target=work, args=(p,)) for p in producers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ids = [b["jobId"] for p in producers for _, _, b in p.sent]
    assert len(ids) == len(set(ids)) == 200


def test_kafka_producer_reports_failed_deliveries(monkeypatch):
    pytest.importorskip("confluent_kafka")
    monkeypatch.setenv("QAECHI_KAFKA_BOOTSTRAP_SERVERS", "localhost:1")
    monkeypatch.setenv("QAECHI_KAFKA_CONF_CLIENT_ID", "test")

    class Fake:
        def __init__(self, conf):
            self.conf, self.callbacks, self.full = conf, [], 1

        def produce(self, topic, key, value, on_delivery):
            if self.full:  # the local queue is full once
                self.full -= 1
                raise BufferError
            self.callbacks.append(on_delivery)

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            callbacks, self.callbacks = self.callbacks, []
            for cb in callbacks:
                cb("Broker: not enough replicas", None)
            return 0

    import confluent_kafka

    monkeypatch.setattr(confluent_kafka, "Producer", Fake)
    p = publisher.KafkaProducer()
    assert p._p.conf["acks"] == "all" and p._p.conf["enable.idempotence"] is True
    assert p._p.conf["client.id"] == "test"
    p.send("jobs", "d1", b"{}")
    with pytest.raises(RuntimeError, match="not enough replicas"):
        p.flush()
    p.flush()  # errors are reported once
