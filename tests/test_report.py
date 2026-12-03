"""Reports (JSON, CSV, HTML, written to a folder or S3) and incremental runs, on real PostgreSQL."""

import csv
import io
import json

import pytest
from qaechi.contracts import ResultEvent

from qaechi.batch import publisher, report
from qaechi.batch.ingest import create_run
from qaechi.batch.models import RunRequest
from qaechi.batch.results import apply_result, retry_failed


class Producer:
    def send(self, topic, key, value):
        pass

    def flush(self):
        pass


def start(store, tmp_path, rows, run_id="r1", **spec):
    path = tmp_path / f"{run_id}.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    run, _ = create_run(store, RunRequest.model_validate({"manifest": str(path), "runId": run_id, "spec": spec}))
    publisher.publish_once(store, Producer(), max_in_flight=1000, topic="jobs")
    return run


def result(run_id, seq, status="succeeded", code=None, error=None):
    return ResultEvent.model_validate({
        "specVersion": "1", "jobId": f"qb-{run_id}-{seq}-a1", "documentId": "d", "docType": "invoice",
        "status": status, "resultId": f"res-{run_id}-{seq}" if status == "succeeded" else None,
        "error": error, "errorCode": code, "runId": run_id, "attempts": 1})


def rows(n=3, **changes):
    out = [{"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "invoice", "etag": f"e{i}"} for i in range(n)]
    for i, row in changes.items():
        out[int(i[1:])].update(row)
    return out


def item_status(store, run_id):
    return {i.document_id: (i.status, i.result_id) for i in store.list_items(run_id)}


# -- incremental runs ----------------------------------------------------------------------------

def test_an_incremental_run_skips_unchanged_documents(store, tmp_path):
    start(store, tmp_path, rows(), "r1")
    for seq in (1, 2, 3):
        apply_result(store, result("r1", seq))

    # d0 unchanged; d1 has a new etag; d2 has no etag now, so it cannot be compared.
    changed = rows(d1={"etag": "e1-new"}, d2={"etag": None})
    start(store, tmp_path, [{k: v for k, v in r.items() if v is not None} for r in changed], "r2", incremental=True)
    assert item_status(store, "r2") == {"d0": ("skipped", "res-r1-1"), "d1": ("published", None),
                                        "d2": ("published", None)}
    run = store.get_run("r2")
    assert run.counts == {"skipped": 1, "published": 2} and run.progress.done == 1


def test_everything_unchanged_ends_the_run_at_once(store, tmp_path):
    start(store, tmp_path, rows(2), "r1")
    for seq in (1, 2):
        apply_result(store, result("r1", seq))
    run = start(store, tmp_path, rows(2), "r2", incremental=True)
    assert run.status == "succeeded" and run.counts == {"skipped": 2} and run.finished_at


def test_a_changed_request_or_a_plain_run_does_not_skip(store, tmp_path):
    start(store, tmp_path, rows(2), "r1")
    apply_result(store, result("r1", 1))
    apply_result(store, result("r1", 2, "failed", "source_not_found", "gone"))
    # d0: same etag, but asked with lines this time. d1: never succeeded.
    start(store, tmp_path, rows(2), "r2", incremental=True, defaults={"lines": True})
    assert {s for s, _ in item_status(store, "r2").values()} == {"published"}
    start(store, tmp_path, rows(2), "r3")  # not incremental
    assert {s for s, _ in item_status(store, "r3").values()} == {"published"}


def test_the_latest_success_is_remembered(store, tmp_path):
    start(store, tmp_path, rows(1), "r1")
    apply_result(store, result("r1", 1))
    start(store, tmp_path, rows(1, d0={"etag": "e0-v2"}), "r2", incremental=True)
    apply_result(store, result("r2", 1))
    with store.tx() as conn:
        doc = conn.execute("SELECT * FROM qaechi_batch_documents WHERE document_id = 'd0'").fetchone()
    assert (doc["fingerprint"], doc["last_run_id"], doc["last_result_id"]) == ("e0-v2", "r2", "res-r2-1")


# -- the report ----------------------------------------------------------------------------------

def finished_run(store, tmp_path):
    data = rows(4, d3={"docType": "contract", "documentId": "<script>x</script>"})
    start(store, tmp_path, data, "r1", failThreshold=0.6)
    apply_result(store, result("r1", 1))
    apply_result(store, result("r1", 2, "failed", "source_not_found", "SourceError: not found: 1.pdf"))
    apply_result(store, result("r1", 3, "failed", "source_not_found", "SourceError: not found: 2.pdf"))
    apply_result(store, result("r1", 4, "failed", "unsupported_format", "ValueError: unsupported"))
    assert store.get_run("r1").status == "completed_with_failures"


def test_summary(store, tmp_path):
    finished_run(store, tmp_path)
    s = report.summary(store, "r1")
    assert s["run"]["runId"] == "r1" and s["failedShare"] == 0.75 and s["durationSeconds"] >= 0
    assert s["errors"] == [
        {"errorCode": "source_not_found", "count": 2, "example": "SourceError: not found: 1.pdf"},
        {"errorCode": "unsupported_format", "count": 1, "example": "ValueError: unsupported"}]
    assert s["docTypes"] == [{"docType": "contract", "total": 1, "failed": 1},
                             {"docType": "invoice", "total": 3, "succeeded": 1, "failed": 2}]
    assert [f["seq"] for f in s["failures"]] == [2, 3, 4] and not s["failuresTruncated"]
    assert report.summary(store, "nope") is None
    text = report.format_text(s)
    assert "completed_with_failures" in text and "75.00% (threshold 60.00%)" in text


def test_csv_has_every_document_in_order(store, tmp_path):
    finished_run(store, tmp_path)
    chunks = list(report.csv_chunks(store, "r1", batch=2))
    assert len(chunks) == 2  # rows 1-2 with the header, then rows 3-4
    table = list(csv.DictReader(io.StringIO("".join(chunks))))
    assert [r["seq"] for r in table] == ["1", "2", "3", "4"]
    assert table[0]["status"] == "succeeded" and table[0]["resultId"] == "res-r1-1"
    assert table[3]["documentId"] == "<script>x</script>" and table[3]["errorCode"] == "unsupported_format"


def test_html_escapes_what_it_shows(store, tmp_path):
    finished_run(store, tmp_path)
    page = report.render_html(report.summary(store, "r1"))
    assert "<script>x" not in page and "&lt;script&gt;x&lt;/script&gt;" in page
    assert "Failures by error code" in page and "source_not_found" in page


def test_write_report_to_a_folder(store, tmp_path):
    finished_run(store, tmp_path)
    base = tmp_path / "reports"
    assert report.report_once(store, str(base)) == ["r1"]
    folder = base / "r1"
    assert {p.name for p in folder.iterdir()} == {"report.json", "items.csv", "report.html"}
    assert json.loads((folder / "report.json").read_text(encoding="utf-8"))["run"]["reportUri"].endswith("/r1/")
    assert store.get_run("r1").report_uri == f"{base}/r1/"
    assert report.report_once(store, str(base)) == []  # written once

    # retry-failed reopens the run: the report is written again when it ends again.
    retry_failed(store, "r1")
    assert store.get_run("r1").report_uri is None and report.pending_reports(store) == []


def test_a_report_that_cannot_be_written_waits(store, tmp_path, monkeypatch):
    finished_run(store, tmp_path)
    monkeypatch.setattr(report, "_put", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
    held, now = {}, [100.0]
    assert report.report_once(store, str(tmp_path), held=held, clock=lambda: now[0]) == []
    assert held == {"r1": 700.0}
    monkeypatch.undo()
    assert report.report_once(store, str(tmp_path / "x"), held=held, clock=lambda: now[0]) == []  # held
    now[0] = 701.0
    assert report.report_once(store, str(tmp_path / "x"), held=held, clock=lambda: now[0]) == ["r1"]


def test_write_report_to_s3(store, tmp_path, s3):
    finished_run(store, tmp_path)
    assert report.write_report(store, "r1", "s3://docs/reports/") == "s3://docs/reports/r1/"
    keys = {o["Key"]: o for o in s3.list_objects_v2(Bucket="docs", Prefix="reports/")["Contents"]}
    assert set(keys) == {"reports/r1/report.json", "reports/r1/items.csv", "reports/r1/report.html"}
    head = s3.head_object(Bucket="docs", Key="reports/r1/report.html")
    assert head["ContentType"].startswith("text/html")


# -- over the API --------------------------------------------------------------------------------

def test_report_over_the_api_client_and_cli(store, tmp_path, monkeypatch, capsys):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from qaechi.batch import cli
    from qaechi.batch.api import create_app
    from qaechi.batch.client import BatchClient, BatchError

    finished_run(store, tmp_path)
    api = TestClient(create_app(store, token="t"))
    client = BatchClient(token="t", http=api)
    assert client.report("r1")["errors"][0]["count"] == 2
    resp = api.get("/runs/r1/report", params={"format": "csv"}, headers={"X-Internal-Token": "t"})
    assert resp.headers["content-type"].startswith("text/csv") and resp.text.count("\n") == 5
    assert api.get("/runs/nope/report", params={"format": "csv"},
                   headers={"X-Internal-Token": "t"}).status_code == 404
    assert api.get("/runs/r1/report", params={"format": "pdf"},
                   headers={"X-Internal-Token": "t"}).status_code == 422
    with pytest.raises(BatchError):
        client.download_report("nope", str(tmp_path / "x.html"))
    client.download_report("r1", str(tmp_path / "r1.html"))
    assert (tmp_path / "r1.html").read_text(encoding="utf-8").startswith("<!DOCTYPE html>")

    monkeypatch.setattr(cli, "make_client", lambda args: client)
    client.close = lambda: None
    assert cli.main(["report", "r1"]) == 0 and "source_not_found" in capsys.readouterr().out
    assert cli.main(["report", "r1", "--format", "csv"]) == 0
    assert capsys.readouterr().out.startswith("seq,documentId")
    assert cli.main(["report", "r1", "--format", "json", "-o", str(tmp_path / "r.json")]) == 0
    assert json.loads((tmp_path / "r.json").read_text(encoding="utf-8"))["run"]["runId"] == "r1"
    assert cli.main(["report", "nope"]) == 1
