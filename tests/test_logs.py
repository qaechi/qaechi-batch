"""JSON logs and the run status lines that let one run be followed from start to end."""

import io
import json
import logging

import pytest

from qaechi.batch import __version__, logs


@pytest.fixture
def json_lines(monkeypatch):
    """Everything logged at DEBUG and above, formatted as JSON. Yields lines() -> parsed lines."""
    monkeypatch.setenv("QAECHI_LOG_FORMAT", "json")
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(logs.JsonFormatter())
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    yield lambda: [json.loads(line) for line in buf.getvalue().splitlines()]
    root.removeHandler(handler)
    root.setLevel(old_level)


def status_lines(lines, run_id="r1"):
    return [line["run.status"] for line in lines if line.get("run.id") == run_id and "run.status" in line]


def test_json_line_has_ecs_fields(json_lines):
    with logs.context(run_id="nightly"):
        logging.getLogger("qaechi.batch.test").warning("run %s: slow", "nightly",
                                                       extra=logs.fields(run_status="running"))
    [line] = json_lines()
    assert line["message"] == "run nightly: slow"
    assert line["log.level"] == "warning" and line["log.logger"] == "qaechi.batch.test"
    assert line["service.name"] == "qaechi-batch" and line["service.version"] == __version__
    assert line["run.id"] == "nightly" and line["run.status"] == "running"


def test_uvicorn_options(monkeypatch):
    monkeypatch.delenv("QAECHI_LOG_FORMAT", raising=False)
    monkeypatch.delenv("QAECHI_LOG_LEVEL", raising=False)
    assert logs.uvicorn_options() == {"log_level": "info"}  # uvicorn keeps its own text output
    monkeypatch.setenv("QAECHI_LOG_FORMAT", "json")
    monkeypatch.setenv("QAECHI_LOG_LEVEL", "warning")
    assert logs.uvicorn_options() == {"log_config": None, "log_level": "warning"}


def test_cli_logs_to_stderr_and_keeps_stdout_for_output(monkeypatch, capsys, tmp_path):
    from qaechi.batch import cli

    manifest = tmp_path / "m.jsonl"
    manifest.write_text('{"documentId": "d1", "source": "a.pdf", "docType": "invoice"}\n', encoding="utf-8")
    monkeypatch.setenv("QAECHI_LOG_FORMAT", "json")
    root = logging.getLogger()
    level = root.level
    try:
        assert cli.main(["validate", str(manifest), "--json"]) == 0
        logging.getLogger("qaechi.batch.test").warning("to stderr")
    finally:
        for h in [h for h in root.handlers if h.get_name() == "qaechi"]:
            root.removeHandler(h)
        root.setLevel(level)
    out, err = capsys.readouterr()
    json.loads(out)  # stdout is the command's output only
    assert json.loads(err.strip().splitlines()[-1])["message"] == "to stderr"


def test_a_run_logs_every_status_change(store, tmp_path, json_lines):
    from test_results import event, setup

    from qaechi.batch.results import apply_result, cancel, handle_message, pause, resume, retry_failed

    setup(store, tmp_path, n=2, run_id="r1")
    assert pause(store, "r1") == "paused"
    assert pause(store, "r1") == "paused"  # no change, no line
    assert resume(store, "r1") == "running"
    assert apply_result(store, event("qb-r1-1-a1")) == "succeeded"
    failed = event("qb-r1-2-a1", status="failed", error="nope", code="source_not_found")
    assert handle_message(store, failed.to_json()) == "failed"
    assert retry_failed(store, "r1") == 1

    lines = json_lines()
    assert status_lines(lines) == ["ingesting", "running", "paused", "running", "completed_with_failures",
                                   "running"]
    # The result that ended the run: its line carries the job and document it was about.
    [finished] = [line for line in lines if line.get("run.status") == "completed_with_failures"]
    assert finished["job.id"] == "qb-r1-2-a1" and finished["document.id"] == "d"

    setup(store, tmp_path, n=1, run_id="r2")
    assert cancel(store, "r2") == "cancelling"
    assert status_lines(json_lines(), "r2") == ["ingesting", "running", "cancelling"]
