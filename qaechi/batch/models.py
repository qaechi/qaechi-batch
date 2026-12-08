"""Run spec, runs and items: the coordinator's API shapes.

JSON is camelCase like the qaechi contracts; Python attributes are snake_case. These models live in
qaechi-batch, not qaechi-contracts, until another language needs them.
"""

from __future__ import annotations

import os
import re
import time
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
from qaechi.contracts import FieldSpec
from qaechi.contracts.models import to_camel

RunStatus = Literal["ingesting", "running", "paused", "cancelling", "cancelled", "succeeded",
                    "completed_with_failures", "failed"]
ItemStatus = Literal["pending", "published", "succeeded", "failed", "cancelled", "skipped"]
FINAL_RUN_STATUSES = ("cancelled", "succeeded", "completed_with_failures", "failed")

# A run id is part of every job id (qb-{runId}-{seq}-a{attempt}, at most 200 characters) and of
# file and partition names, so it is kept short and plain.
RUN_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$"
JOB_PREFIX = "qb-"


class Model(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class Strict(Model):
    """Written by people: a misspelled key is an error, not silently ignored."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid")


# -- spec ----------------------------------------------------------------------------------------

class Defaults(Strict):
    """JobRequest fields filled in where a manifest row has none."""

    doc_type: str | None = Field(default=None, min_length=1, max_length=64)
    fields: list[FieldSpec] = Field(default_factory=list, max_length=50)
    lines: bool | None = None
    period: str | None = Field(default=None, max_length=32)
    source_kind: str | None = Field(default=None, max_length=64)
    requested_by: str | None = Field(default=None, max_length=200)

    def values(self) -> dict[str, Any]:
        """The fields that are set, by JobRequest attribute name."""
        return {k: v for k, v in self.model_dump(exclude_unset=True).items()
                if v is not None and v != []}


class Rule(Defaults):
    """Folder listing: files matching `match` (a glob such as `invoices/**/*.pdf`) get these
    fields. The first matching rule wins; `skip: true` leaves the matching files out."""

    match: str = Field(min_length=1)
    skip: bool = False

    def values(self) -> dict[str, Any]:
        return {k: v for k, v in super().values().items() if k not in ("match", "skip")}


class Retry(Strict):
    max_attempts: int = Field(default=3, ge=1, le=10)
    on_timeout: bool = True


class RunSpec(Strict):
    """What every document in a run shares. YAML, JSON or the body of POST /runs."""

    name: str | None = Field(default=None, max_length=200)
    defaults: Defaults = Field(default_factory=Defaults)
    rules: list[Rule] = Field(default_factory=list)
    retry: Retry = Field(default_factory=Retry)
    max_in_flight: int = Field(default=500, ge=1, le=100_000)
    # The parser's QAECHI_JOB_TIMEOUT_SECONDS (1800) plus time in the queue.
    timeout_seconds: int = Field(default=2100, ge=60)
    # Share of failed documents above which the run ends as completed_with_failures.
    fail_threshold: float = Field(default=0.02, ge=0, le=1)
    incremental: bool = False


def read_spec_file(path: str | os.PathLike[str]) -> Any:
    """Parse a .json, .yaml or .yml spec file. Syntax errors become a ValueError of one line
    with the line and column, never a parser traceback."""
    text = open(path, encoding="utf-8").read()
    if str(path).lower().endswith(".json"):
        import json

        return json.loads(text)  # JSONDecodeError is a ValueError that names line and column
    import yaml

    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValueError(yaml_error_text(exc)) from None


def yaml_error_text(exc: Exception) -> str:
    mark = getattr(exc, "problem_mark", None)
    problem = getattr(exc, "problem", None) or str(exc).splitlines()[0]
    where = f" at line {mark.line + 1}, column {mark.column + 1}" if mark is not None else ""
    text = f"YAML syntax error{where}: {problem}"
    if "escape" in problem:
        # The usual case: a regular expression such as "\.csv$" in double quotes.
        text += (" (a backslash in double quotes starts an escape;"
                 " put regular expressions in single quotes)")
    return text


def load_spec(path: str | os.PathLike[str] | None) -> RunSpec:
    """Read a spec file (.yaml, .yml or .json). None gives the defaults."""
    if path is None:
        return RunSpec()
    return RunSpec.model_validate(read_spec_file(path) or {})


# -- runs and items ------------------------------------------------------------------------------

class Progress(Model):
    done: int = 0                             # items that finished: succeeded, failed, cancelled, skipped
    rate_per_minute: float | None = None      # finished items per minute since the run started
    eta_seconds: int | None = None            # at that rate, until the open items are done


class Run(Model):
    run_id: str = Field(pattern=RUN_ID_PATTERN)
    name: str | None = None
    status: RunStatus
    manifest: str
    manifest_sha256: str | None = None
    spec: RunSpec
    total: int = 0                            # items, valid manifest rows
    counts: dict[str, int] = Field(default_factory=dict)  # by ItemStatus
    invalid: int = 0                          # manifest rows that are not valid requests
    duplicates: int = 0                       # rows repeating an earlier documentId (skipped)
    problems: list[dict[str, Any]] = Field(default_factory=list)  # the first of those: {seq, message}
    error: str | None = None                  # why the run failed as a whole
    progress: Progress = Field(default_factory=Progress)
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    report_uri: str | None = None


class RunItem(Model):
    run_id: str
    seq: int = Field(ge=1)                    # manifest row (line) number
    document_id: str
    source: str | None = None
    status: ItemStatus
    attempt: int = 0
    job_id: str | None = None                 # the last job sent for this item
    result_id: str | None = None
    groundedness: str | None = None
    error: str | None = None
    error_code: str | None = None
    published_at: datetime | None = None
    finished_at: datetime | None = None


class RunRequest(Strict):
    """POST /runs. `manifest` is a manifest URI or a folder (s3://bucket/prefix/, dir:/path)."""

    manifest: str = Field(min_length=1)
    spec: RunSpec = Field(default_factory=RunSpec)
    run_id: str | None = Field(default=None, pattern=RUN_ID_PATTERN)
    name: str | None = Field(default=None, max_length=200)

    @model_validator(mode="after")
    def _name_from_spec(self) -> RunRequest:
        if self.name is None:
            self.name = self.spec.name
        return self


# -- ids -----------------------------------------------------------------------------------------

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def new_run_id() -> str:
    """'r' + a ULID: sortable by creation time, unique without coordination."""
    value = (int(time.time() * 1000) << 80) | int.from_bytes(os.urandom(10), "big")
    return "r" + "".join(_CROCKFORD[(value >> shift) & 31] for shift in range(125, -1, -5))


def job_id(run_id: str, seq: int, attempt: int) -> str:
    return f"{JOB_PREFIX}{run_id}-{seq}-a{attempt}"


_JOB_ID = re.compile(r"^qb-(?P<run>.+)-(?P<seq>\d+)-a(?P<attempt>\d+)$")


def parse_job_id(value: str) -> tuple[str, int, int] | None:
    """(run_id, seq, attempt) of a job this coordinator sent, None for any other job."""
    m = _JOB_ID.match(value)
    return (m["run"], int(m["seq"]), int(m["attempt"])) if m else None


def check_run_id(value: str) -> str:
    if not re.match(RUN_ID_PATTERN, value):
        raise ValueError("runId: 1-100 letters, digits, '.', '_' or '-', starting with a letter or digit")
    return value
