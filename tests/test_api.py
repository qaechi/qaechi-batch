"""HTTP API, BatchClient and the client CLI commands, against real PostgreSQL."""

import json
import threading
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402
from qaechi.contracts import ResultEvent  # noqa: E402

from qaechi.batch import cli, publisher  # noqa: E402
from qaechi.batch.api import create_app  # noqa: E402
from qaechi.batch.client import BatchClient, BatchError  # noqa: E402
from qaechi.batch.models import Progress, Run  # noqa: E402
from qaechi.batch.results import apply_result  # noqa: E402
from qaechi.batch.service import Loops  # noqa: E402
from qaechi.batch.store import progress  # noqa: E402

TOKEN = "t0k3n"


class Producer:
    def send(self, topic, key, value):
        pass

    def flush(self):
        pass


@pytest.fixture
def api(store):
    return TestClient(create_app(store, token=TOKEN, health=lambda: {"loop.publish": True}))


@pytest.fixture
def client(api):
    return BatchClient(token=TOKEN, http=api)


def manifest(tmp_path, n=3, name="m.jsonl"):
    path = tmp_path / name
    path.write_text("".join(json.dumps({"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice"}) + "\n"
                            for i in range(n)), encoding="utf-8")
    return str(path)


def finish(store, run_id, n, status="succeeded"):
    publisher.publish_once(store, Producer(), max_in_flight=1000, topic="jobs")
    for seq in range(1, n + 1):
        apply_result(store, ResultEvent.model_validate({
            "specVersion": "1", "jobId": f"qb-{run_id}-{seq}-a1", "documentId": f"d{seq}", "docType": "invoice",
            "status": status, "resultId": "r", "error": None if status == "succeeded" else "x",
            "errorCode": None if status == "succeeded" else "source_not_found", "attempts": 1}))


def test_token_is_required(api):
    assert api.get("/runs").status_code == 401
    assert api.get("/runs", headers={"X-Internal-Token": "wrong"}).status_code == 401
    assert api.get("/health").status_code == 200  # open, for load balancers
    with pytest.raises(ValueError):
        create_app(None, token="")


def test_submit_ingests_in_the_background_and_is_idempotent(api, tmp_path):
    body = {"manifest": manifest(tmp_path), "runId": "r1", "spec": {"defaults": {"lines": True}}}
    resp = api.post("/runs", json=body, headers={"X-Internal-Token": TOKEN})
    assert resp.status_code == 202 and resp.json()["status"] == "ingesting"
    run = api.get("/runs/r1", headers={"X-Internal-Token": TOKEN}).json()
    assert run["status"] == "running" and run["total"] == 3 and run["counts"] == {"pending": 3}

    again = api.post("/runs", json=body, headers={"X-Internal-Token": TOKEN})
    assert again.status_code == 200 and again.json()["runId"] == "r1"
    body["spec"] = {"maxInFlight": 3}
    assert api.post("/runs", json=body, headers={"X-Internal-Token": TOKEN}).status_code == 409


def test_bad_requests(api, tmp_path):
    h = {"X-Internal-Token": TOKEN}
    assert api.post("/runs", json={"manifest": str(tmp_path / "m.txt")}, headers=h).status_code == 400
    assert api.post("/runs", json={"manifest": "m.jsonl", "runId": "a b"}, headers=h).status_code == 422
    assert api.post("/runs", json={"manifest": "m.jsonl", "spec": {"oops": 1}}, headers=h).status_code == 422
    assert api.get("/runs/nope", headers=h).status_code == 404
    assert api.post("/runs/nope/pause", headers=h).status_code == 404


def test_client_runs_a_run_to_the_end(client, store, tmp_path):
    run = client.submit(manifest(tmp_path), {"failThreshold": 0.5}, run_id="r1", name="nightly")
    assert run.name == "nightly"
    assert client.get("r1").status == "running"
    assert [r.run_id for r in client.runs()] == ["r1"] and client.runs(status="succeeded") == []

    assert client.pause("r1").status == "paused"
    with pytest.raises(BatchError) as exc:
        client.pause("nope")
    assert exc.value.status == 404
    assert client.resume("r1").status == "running"

    seen = []
    finisher = threading.Timer(0.3, finish, args=(store, "r1", 3))
    finisher.start()
    done = client.wait("r1", poll=0.1, timeout=30, on_progress=lambda r: seen.append(r.status))
    finisher.join()
    assert done.status == "succeeded" and client.ok(done) and seen[0] == "running"
    assert done.progress.done == 3 and done.progress.rate_per_minute and done.progress.eta_seconds is None
    items = client.items("r1")
    assert [(i.seq, i.status, i.source) for i in items] == [(1, "succeeded", "0.pdf"), (2, "succeeded", "1.pdf"),
                                                           (3, "succeeded", "2.pdf")]
    with pytest.raises(BatchError) as exc:
        client.cancel("r1")
    assert exc.value.status == 409


def test_retry_failed_over_the_api(client, store, tmp_path):
    client.submit(manifest(tmp_path, 2), run_id="r1")
    finish(store, "r1", 2, status="failed")
    assert client.get("r1").status == "completed_with_failures"
    assert len(client.items("r1", status="failed")) == 2
    n, run = client.retry_failed("r1")
    assert n == 2 and run.status == "running" and run.counts == {"pending": 2}


def test_wait_times_out(client, tmp_path):
    client.submit(manifest(tmp_path), run_id="r1")
    with pytest.raises(TimeoutError):
        client.wait("r1", poll=0.01, timeout=0.05)


def test_health_reports_loops(store):
    app = TestClient(create_app(store, token=TOKEN, health=lambda: {"loop.results": False}))
    resp = app.get("/health")
    assert resp.status_code == 503 and resp.json()["status"] == "degraded" and resp.json()["database"] is True


def test_progress_estimate():
    start = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    run = Run(run_id="r", status="running", manifest="m", spec={}, total=100, created_at=start, started_at=start,
              counts={"succeeded": 20, "failed": 10, "published": 20, "pending": 50})
    p = progress(run, now=start + timedelta(minutes=10))
    assert p == Progress(done=30, rate_per_minute=3.0, eta_seconds=1400)
    assert progress(run.model_copy(update={"counts": {"pending": 100}})).rate_per_minute is None


def test_cli(monkeypatch, client, store, tmp_path, capsys):
    monkeypatch.setattr(cli, "make_client", lambda args: client)
    client.close = lambda: None
    spec = tmp_path / "spec.yaml"
    spec.write_text("failThreshold: 0.5\n", encoding="utf-8")
    m = manifest(tmp_path)

    assert cli.main(["submit", m, "--spec", str(spec), "--run-id", "r1"]) == 0
    assert "r1: " in capsys.readouterr().out
    assert cli.main(["status", "r1", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["spec"]["failThreshold"] == 0.5
    assert cli.main(["pause", "r1"]) == 0 and "paused" in capsys.readouterr().out
    assert cli.main(["resume", "r1"]) == 0
    assert cli.main(["runs"]) == 0 and capsys.readouterr().out.startswith("r1")
    assert cli.main(["status", "nope"]) == 1 and "404" in capsys.readouterr().err

    finish(store, "r1", 3, status="failed")
    assert cli.main(["wait", "r1", "--poll", "0.01"]) == 1  # completed_with_failures
    assert cli.main(["items", "r1", "--status", "failed"]) == 0
    assert "source_not_found" in capsys.readouterr().out
    assert cli.main(["retry-failed", "r1"]) == 0 and "3 failed document(s)" in capsys.readouterr().out
    assert cli.main(["cancel", "r1"]) == 0

    # --wait on a run that succeeds
    assert cli.main(["submit", manifest(tmp_path, 0, "empty.jsonl"), "--run-id", "r2", "--wait",
                     "--poll", "0.01"]) == 0


def test_cli_without_a_coordinator(monkeypatch, capsys):
    monkeypatch.setenv("QAECHI_BATCH_URL", "http://127.0.0.1:9")
    assert cli.main(["status", "r1"]) == 2


def test_loops_restart_and_report():
    loops = Loops()
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("broker away")
        loops.stop_event.wait(5)

    loops.start("publish", flaky, restart_after=0.01)
    for _ in range(200):
        if len(calls) >= 2:
            break
        threading.Event().wait(0.01)
    health = loops.health()
    assert health["loop.publish"] is True and "broker away" in health["lastErrors"]["publish"]
    loops.shutdown(timeout=2)
    assert loops.health()["loop.publish"] is False
