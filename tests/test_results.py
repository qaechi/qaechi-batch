"""Results, retries, timeouts and run control, on real PostgreSQL."""

import json

import pytest
from qaechi.contracts import ResultEvent

from qaechi.batch import publisher, results
from qaechi.batch.ingest import create_run
from qaechi.batch.models import RunRequest
from qaechi.batch.results import (
    InvalidState,
    apply_result,
    cancel,
    check_timeouts,
    handle_message,
    pause,
    resume,
    retry_failed,
    retryable,
)


class Producer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append(json.loads(value))

    def flush(self):
        pass


def setup(store, tmp_path, n=3, run_id="r1", **spec):
    rows = [{"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice"} for i in range(n)]
    path = tmp_path / f"{run_id}.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    create_run(store, RunRequest.model_validate({"manifest": str(path), "runId": run_id, "spec": spec}))
    producer = Producer()
    publisher.publish_once(store, producer, max_in_flight=1000, topic="jobs")
    return producer


def event(job_id, status="succeeded", error=None, code=None, run_id="r1"):
    return ResultEvent.model_validate({
        "specVersion": "1", "jobId": job_id, "documentId": "d", "docType": "invoice", "status": status,
        "resultId": "res-" + job_id if status == "succeeded" else None, "groundedness": "yes" if status == "succeeded" else None,
        "error": error, "errorCode": code, "runId": run_id, "attempts": 1,
        "finishedAt": "2026-12-03T09:00:00+00:00"})


def run_status(store, run_id="r1"):
    return store.get_run(run_id).status


def item(store, seq, run_id="r1"):
    with store.tx() as conn:
        return conn.execute("SELECT * FROM qaechi_batch_items WHERE run_id = %s AND seq = %s",
                            (run_id, seq)).fetchone()


def make_due(store):
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET next_attempt_at = now() - interval '1 second' "
                     "WHERE status = 'pending'")


@pytest.mark.parametrize("code, error, expected", [
    ("source_not_found", "x", False), ("max_attempts", None, False), ("unsupported_format", None, False),
    ("timeout", None, True), ("rate_limited", None, True), ("internal", None, True),
    ("something_new", None, True),                     # unknown codes count as internal
    (None, "SourceError: source not found: a.pdf", False),  # parsers before 2.6
    (None, "gave up after 3 attempts", False),
    (None, "ValueError: unsupported format: .xyz", False),
    (None, "ConnectError: refused", True), (None, None, True),
])
def test_retryable(code, error, expected):
    assert retryable(code, error) is expected


def test_all_succeed_and_the_run_ends(store, tmp_path):
    setup(store, tmp_path)
    for seq in (1, 2, 3):
        assert apply_result(store, event(f"qb-r1-{seq}-a1")) == "succeeded"
    run = store.get_run("r1")
    assert run.status == "succeeded" and run.finished_at and run.counts == {"succeeded": 3}
    assert item(store, 1)["result_id"] == "res-qb-r1-1-a1"


def test_retryable_failure_is_sent_again_with_a_new_job_id(store, tmp_path):
    setup(store, tmp_path, n=1)
    assert apply_result(store, event("qb-r1-1-a1", "failed", "rate limit", "rate_limited")) == "retry"
    it = item(store, 1)
    assert it["status"] == "pending" and it["error_code"] == "rate_limited" and it["next_attempt_at"]

    producer = Producer()
    assert publisher.publish_once(store, producer, max_in_flight=10, topic="jobs") == 0  # backoff
    make_due(store)
    assert publisher.publish_once(store, producer, max_in_flight=10, topic="jobs") == 1
    assert producer.sent[0]["jobId"] == "qb-r1-1-a2"

    assert apply_result(store, event("qb-r1-1-a1", "failed", "late", "internal")) == "stale"
    assert apply_result(store, event("qb-r1-1-a2")) == "succeeded"
    assert run_status(store) == "succeeded" and item(store, 1)["error"] is None


def test_attempts_run_out(store, tmp_path):
    setup(store, tmp_path, n=1, retry={"maxAttempts": 2})
    assert apply_result(store, event("qb-r1-1-a1", "failed", "x", "upstream_error")) == "retry"
    make_due(store)
    publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs")
    assert apply_result(store, event("qb-r1-1-a2", "failed", "x", "upstream_error")) == "failed"
    # 1 of 1 failed > failThreshold 0.02
    assert run_status(store) == "completed_with_failures"


def test_permanent_failure_and_fail_threshold(store, tmp_path):
    setup(store, tmp_path, n=4, failThreshold=0.25)
    assert apply_result(store, event("qb-r1-1-a1", "failed", "nope", "source_not_found")) == "failed"
    for seq in (2, 3, 4):
        apply_result(store, event(f"qb-r1-{seq}-a1"))
    assert run_status(store) == "succeeded"  # 1 of 4 is not over 0.25


def test_a_late_success_of_an_earlier_attempt_counts(store, tmp_path):
    setup(store, tmp_path, n=1)
    apply_result(store, event("qb-r1-1-a1", "failed", "x", "timeout"))
    assert apply_result(store, event("qb-r1-1-a1")) == "succeeded"  # it finished after all
    assert run_status(store) == "succeeded"
    assert apply_result(store, event("qb-r1-1-a1")) == "late"


def test_other_jobs_are_passed_over(store, tmp_path):
    setup(store, tmp_path, n=1)
    assert apply_result(store, event("3f2c0d6e-live-job", run_id=None)) == "not-batch"
    assert apply_result(store, event("qb-nope-1-a1")) == "unknown"
    assert handle_message(store, b"{not json") == "unreadable"
    assert handle_message(store, event("qb-r1-1-a1").to_json()) == "succeeded"


def test_timeouts(store, tmp_path):
    setup(store, tmp_path, n=2, retry={"maxAttempts": 3, "onTimeout": True}, timeoutSeconds=60)
    assert check_timeouts(store) == 0
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET published_at = now() - interval '2 minutes' WHERE seq = 1")
    assert check_timeouts(store) == 1
    it = item(store, 1)
    assert it["status"] == "pending" and it["error_code"] == "timeout"


def test_timeouts_without_retry_fail_the_item(store, tmp_path):
    setup(store, tmp_path, n=1, retry={"onTimeout": False}, timeoutSeconds=60)
    with store.tx() as conn:
        conn.execute("UPDATE qaechi_batch_items SET published_at = now() - interval '2 minutes'")
    check_timeouts(store)
    assert item(store, 1)["status"] == "failed" and run_status(store) == "completed_with_failures"


def test_pause_and_resume(store, tmp_path):
    setup(store, tmp_path, n=5, maxInFlight=2)
    assert pause(store, "r1") == "paused" and pause(store, "r1") == "paused"
    apply_result(store, event("qb-r1-1-a1"))  # jobs on the topic still finish
    assert publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs") == 0
    assert resume(store, "r1") == "running"
    assert publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs") == 1
    assert resume(store, "r1") == "running"  # already running: no change
    assert cancel(store, "r1") == "cancelling"
    with pytest.raises(InvalidState):
        resume(store, "r1")


def test_cancel_waits_for_published_jobs(store, tmp_path):
    setup(store, tmp_path, n=5, maxInFlight=2)
    assert cancel(store, "r1") == "cancelling"
    assert store.counts("r1") == {"published": 2, "cancelled": 3}
    assert publisher.publish_once(store, Producer(), max_in_flight=10, topic="jobs") == 0
    apply_result(store, event("qb-r1-1-a1"))
    assert run_status(store) == "cancelling"
    apply_result(store, event("qb-r1-2-a1", "failed", "x", "internal"))  # not retried any more
    assert run_status(store) == "cancelled"
    with pytest.raises(InvalidState):
        retry_failed(store, "r1")


def test_cancel_with_nothing_in_flight_ends_at_once(store, tmp_path):
    setup(store, tmp_path, n=2)
    for seq in (1, 2):
        apply_result(store, event(f"qb-r1-{seq}-a1", "failed", "x", "timeout"))
    assert cancel(store, "r1") == "cancelled"
    with pytest.raises(InvalidState):
        pause(store, "r1")
    with pytest.raises(results.NotFound):
        cancel(store, "nope")


def test_retry_failed_reopens_the_run_with_fresh_attempts(store, tmp_path):
    setup(store, tmp_path, n=2, retry={"maxAttempts": 1})
    apply_result(store, event("qb-r1-1-a1", "failed", "x", "upstream_error"))
    apply_result(store, event("qb-r1-2-a1"))
    assert run_status(store) == "completed_with_failures"

    assert retry_failed(store, "r1") == 1 and run_status(store) == "running"
    producer = Producer()
    publisher.publish_once(store, producer, max_in_flight=10, topic="jobs")
    assert [m["jobId"] for m in producer.sent] == ["qb-r1-1-a2"]
    assert apply_result(store, event("qb-r1-1-a2", "failed", "x", "upstream_error")) == "failed"  # 1 fresh try
    assert retry_failed(store, "r1") == 1


def test_consume_commits_after_recording(store, tmp_path):
    setup(store, tmp_path, n=1)

    class Msg:
        def __init__(self, value):
            self._v = value

        def value(self):
            return self._v

        def error(self):
            return None

    class Consumer:
        def __init__(self, values):
            self.values, self.commits = list(values), []

        def poll(self, timeout):
            return Msg(self.values.pop(0)) if self.values else None

        def commit(self, message, asynchronous):
            self.commits.append(message.value())

    c = Consumer([event("live-1", run_id=None).to_json(), event("qb-r1-1-a1").to_json()])
    polls = iter(range(3))
    results.consume(store, c, stop=lambda: next(polls, None) is None)
    assert len(c.commits) == 2 and run_status(store) == "succeeded"
