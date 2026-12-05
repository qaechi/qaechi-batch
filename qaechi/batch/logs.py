"""Log output: plain text (the default) or one JSON object per line.

    QAECHI_LOG_FORMAT=json      ECS field names, for Elasticsearch, Loki or any log shipper
    QAECHI_LOG_LEVEL=debug      debug, info, warning or error (default: info for `serve`,
                                warning for the client commands)

A JSON line:

    {"@timestamp": "2026-12-05T08:00:00.123Z", "log.level": "info", "log.logger": "qaechi.batch.results",
     "message": "run nightly: paused -> running", "service.name": "qaechi-batch",
     "service.version": "0.3.0", "process.pid": 12, "run.id": "nightly", "run.status": "running"}

Every change of a run's status is logged with run.id and run.status, so one run can be followed
from created to finished. job.id and document.id are added where a line is about one document.

Logs never contain document text, extracted values or quotes: only ids, counts, timings and
error types.
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import os
import sys
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

from . import __version__

SERVICE = "qaechi-batch"
TEXT_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"

# Python names to log field names. Anything else: underscores become dots.
_NAMES = {"job_id": "job.id", "run_id": "run.id", "document_id": "document.id"}
_context: contextvars.ContextVar[dict[str, str]] = contextvars.ContextVar("qaechi_log_context", default={})


def _name(key: str) -> str:
    return _NAMES.get(key, key.replace("_", "."))


def log_format() -> str:
    value = (os.getenv("QAECHI_LOG_FORMAT") or "").strip().lower()
    return "json" if value == "json" else "text"


def log_level(default: int) -> int:
    name = (os.getenv("QAECHI_LOG_LEVEL") or "").strip().upper()
    name = {"WARN": "WARNING", "FATAL": "CRITICAL"}.get(name, name)
    level = logging.getLevelNamesMapping().get(name)
    return level if isinstance(level, int) else default


@contextlib.contextmanager
def context(**fields: Any) -> Iterator[None]:
    """Add fields to every log line written inside the block (this thread or task only).

        with logs.context(job_id=job_id, document_id=req.document_id):
            ...
    """
    extra = {_name(k): str(v) for k, v in fields.items() if v is not None}
    token = _context.set({**_context.get(), **extra})
    try:
        yield
    finally:
        _context.reset(token)


def fields(**values: Any) -> dict[str, Any]:
    """Fields for one log line: `log.info("...", extra=logs.fields(outcome="dlq"))`."""
    return {"qaechi_fields": {_name(k): v for k, v in values.items() if v is not None}}


def _trace_ids() -> dict[str, str]:
    try:
        from opentelemetry import trace
    except ImportError:
        return {}
    ctx = trace.get_current_span().get_span_context()
    if not ctx.is_valid:
        return {}
    return {"trace.id": format(ctx.trace_id, "032x"), "span.id": format(ctx.span_id, "016x")}


class JsonFormatter(logging.Formatter):
    """One JSON object per line with ECS field names."""

    def format(self, record: logging.LogRecord) -> str:
        stamp = datetime.fromtimestamp(record.created, timezone.utc)
        doc: dict[str, Any] = {
            "@timestamp": stamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "log.level": record.levelname.lower(),
            "log.logger": record.name,
            "message": record.getMessage(),
            "service.name": SERVICE,
            "service.version": __version__,
            "process.pid": record.process,
        }
        doc.update(_trace_ids())
        doc.update(_context.get())
        doc.update(getattr(record, "qaechi_fields", None) or {})
        if record.exc_info and record.exc_info[0] is not None:
            doc["error.type"] = record.exc_info[0].__name__
            doc["error.message"] = str(record.exc_info[1])
            doc["error.stack_trace"] = self.formatException(record.exc_info)
        return json.dumps(doc, ensure_ascii=False, default=str)


def setup(default_level: int = logging.INFO) -> str:
    """Send logs to stderr in the chosen format. Returns the format ("text" or "json").

    stderr keeps stdout free for command output (the client commands print there).
    """
    fmt = log_format()
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter() if fmt == "json" else logging.Formatter(TEXT_FORMAT))
    handler.set_name("qaechi")
    root = logging.getLogger()
    for old in [h for h in root.handlers if h.get_name() == "qaechi"]:
        root.removeHandler(old)
    root.addHandler(handler)
    root.setLevel(log_level(default_level))
    return fmt


def uvicorn_options(default_level: int = logging.INFO) -> dict[str, Any]:
    """uvicorn.Config() options. With JSON logs uvicorn's own lines go through the same formatter;
    with text logs uvicorn keeps its usual output."""
    level = logging.getLevelName(log_level(default_level)).lower()
    if log_format() != "json":
        return {"log_level": level}
    return {"log_config": None, "log_level": level}
