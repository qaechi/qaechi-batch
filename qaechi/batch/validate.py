"""`qaechi-batch validate`: read a whole manifest without publishing anything."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from .manifest import Manifest, ManifestError, Row, RowError, source_exists

MAX_LISTED = 20


@dataclass
class Report:
    manifest: str
    format: str = ""
    rows: int = 0
    errors: list[RowError] = field(default_factory=list)
    error_count: int = 0
    duplicates: list[tuple[str, int, int]] = field(default_factory=list)  # (documentId, first, again)
    duplicate_count: int = 0
    doc_types: Counter[str] = field(default_factory=Counter)
    with_fingerprint: int = 0
    sampled: int = 0
    missing: list[tuple[int, str]] = field(default_factory=list)  # (seq, source)
    sample_skipped: str | None = None
    sha256: str | None = None
    fatal: str | None = None

    @property
    def ok(self) -> bool:
        return not (self.fatal or self.error_count or self.duplicate_count or self.missing)

    def to_json(self) -> dict[str, Any]:
        return {
            "manifest": self.manifest, "format": self.format, "ok": self.ok, "rows": self.rows,
            "errorCount": self.error_count,
            "errors": [{"seq": e.seq, "message": e.message} for e in self.errors],
            "duplicateCount": self.duplicate_count,
            "duplicates": [{"documentId": d, "firstSeq": a, "seq": b} for d, a, b in self.duplicates],
            "docTypes": dict(self.doc_types), "withFingerprint": self.with_fingerprint,
            "sampled": self.sampled,
            "missing": [{"seq": s, "source": src} for s, src in self.missing],
            "sampleSkipped": self.sample_skipped, "sha256": self.sha256, "fatal": self.fatal,
        }


def validate(manifest: Manifest, *, sample: int = 20) -> Report:
    """Count rows and problems. Checks that up to `sample` sources exist, spread over the file."""
    report = Report(manifest.uri)
    seen: dict[str, int] = {}
    spread = _Spread(sample)
    try:
        report.format = manifest.format
        for item in manifest.rows():
            if isinstance(item, RowError):
                report.error_count += 1
                if len(report.errors) < MAX_LISTED:
                    report.errors.append(item)
                continue
            report.rows += 1
            doc = item.request.document_id
            if doc in seen:
                report.duplicate_count += 1
                if len(report.duplicates) < MAX_LISTED:
                    report.duplicates.append((doc, seen[doc], item.seq))
                continue
            seen[doc] = item.seq
            report.doc_types[item.request.doc_type] += 1
            report.with_fingerprint += item.fingerprint is not None
            if sample:
                spread.add(report.rows, item)
    except Exception as exc:  # noqa: BLE001 - reported, the CLI exits 1
        report.fatal = str(exc) if isinstance(exc, ManifestError) else f"{type(exc).__name__}: {exc}"
        return report
    report.sha256 = manifest.sha256

    root = manifest.source_root
    if not sample:
        report.sample_skipped = "--sample 0"
    elif root is None:
        report.sample_skipped = "QAECHI_BATCH_SOURCE_ROOT is not set"
    else:
        for row in spread.rows():
            report.sampled += 1
            if not source_exists(row.request.source, root):
                report.missing.append((row.seq, row.request.source))
    return report


class _Spread:
    """Keep up to `size` rows spread over a manifest of unknown length: every `step`-th row,
    doubling the step and dropping every other pick when full. Deterministic, constant memory."""

    def __init__(self, size: int) -> None:
        self.size, self.step, self.picks = size, 1, []  # type: ignore[var-annotated]

    def add(self, n: int, row: Row) -> None:
        if (n - 1) % self.step:
            return
        self.picks.append((n, row))
        if len(self.picks) > self.size:
            self.step *= 2
            self.picks = [(i, r) for i, r in self.picks if (i - 1) % self.step == 0]

    def rows(self) -> list[Row]:
        return [r for _, r in self.picks]


def format_text(report: Report) -> str:
    lines = [f"manifest  {report.manifest} ({report.format or '?'})"]
    if report.fatal:
        lines.append(f"error     {report.fatal}")
        return "\n".join(lines)
    lines.append(f"rows      {report.rows}")
    if report.doc_types:
        lines.append("docTypes  " + ", ".join(f"{k} {v}" for k, v in report.doc_types.most_common()))
    if report.with_fingerprint:
        lines.append(f"fingerprints {report.with_fingerprint} (incremental runs can skip unchanged documents)")
    if report.sample_skipped:
        lines.append(f"sources   not checked: {report.sample_skipped}")
    else:
        lines.append(f"sources   {report.sampled - len(report.missing)}/{report.sampled} sampled sources exist")
    for seq, src in report.missing:
        lines.append(f"  row {seq}: source not found: {src}")
    if report.error_count:
        lines.append(f"invalid   {report.error_count} row(s)")
        lines += [f"  row {e.seq}: {e.message}" for e in report.errors]
        if report.error_count > len(report.errors):
            lines.append(f"  ... and {report.error_count - len(report.errors)} more")
    if report.duplicate_count:
        lines.append(f"duplicate {report.duplicate_count} documentId(s)")
        lines += [f"  row {b}: {d} (first in row {a})" for d, a, b in report.duplicates]
    lines.append("OK" if report.ok else "FAILED")
    return "\n".join(lines)
