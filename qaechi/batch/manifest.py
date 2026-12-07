"""Manifests: the list of documents in a run.

    s3://bucket/runs/2019.jsonl     one JobRequest per line, camelCase (recommended)
    /data/runs/2019.csv             a header row with the same names; `fields` only from the spec
    ...jsonl.gz, ...csv.gz          gzip is read as it streams
    s3://bucket/archive/2019/       a folder (trailing /): every file becomes a row
    dir:/data/archive/2019          a local folder

Rows are read as a stream, so a manifest of millions of rows takes no more memory than one.
Spec defaults fill what a row leaves out; a row's own values win. In a folder listing the first
matching spec rule fills the row, and documentId is the source path.

`source` is relative to the worker's source root (QAECHI_SOURCE_DIR or QAECHI_SOURCE_S3_URI on the
parser). Give the same root here (QAECHI_BATCH_SOURCE_ROOT) and absolute sources such as
s3://docs/archive/1.pdf are made relative to it; sources outside it are rejected.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import IO, Any

from pydantic import ValidationError
from qaechi.contracts import JobRequest
from qaechi.contracts.models import to_camel

from . import config
from .models import RunSpec

FINGERPRINT_KEYS = ("sha256", "etag")
CSV_FIELDS = ("documentId", "source", "docType", "lines", "period", "sourceKind", "requestedBy",
              "sourceUrl", *FINGERPRINT_KEYS)


@dataclass(frozen=True)
class Row:
    seq: int                      # line number in the manifest (1 = first row), or listing order
    request: JobRequest
    fingerprint: str | None = None  # etag or sha256, for incremental runs


@dataclass(frozen=True)
class RowError:
    seq: int
    message: str


class ManifestError(ValueError):
    """The manifest as a whole cannot be read (missing, unknown format, broken gzip)."""


# -- locations -----------------------------------------------------------------------------------

def is_folder(uri: str) -> bool:
    return uri.startswith("dir:") or (uri.startswith("s3://") and uri.endswith("/"))


def _split_s3(uri: str) -> tuple[str, str]:
    bucket, _, key = uri[len("s3://"):].partition("/")
    if not bucket:
        raise ManifestError(f"not an S3 URI: {uri}")
    return bucket, key


def s3_client() -> Any:
    try:
        import boto3
    except ImportError as exc:
        raise ManifestError("s3:// needs: pip install 'qaechi-batch[s3]'") from exc
    return boto3.client("s3", endpoint_url=config.s3_endpoint_url())


def _local(uri: str) -> str:
    if uri.startswith("file://"):
        path = uri[len("file://"):]
        # file:///C:/x on Windows
        return path[1:] if os.name == "nt" and re.match(r"^/[A-Za-z]:", path) else path
    if uri.startswith("dir:"):
        return uri[len("dir:"):]
    return uri


def _open_binary(uri: str) -> IO[bytes]:
    if uri.startswith("s3://"):
        bucket, key = _split_s3(uri)
        client = s3_client()
        try:
            return client.get_object(Bucket=bucket, Key=key)["Body"]
        except client.exceptions.NoSuchKey as exc:
            raise ManifestError(f"manifest not found: {uri}") from exc
    try:
        return open(_local(uri), "rb")
    except FileNotFoundError as exc:
        raise ManifestError(f"manifest not found: {uri}") from exc


class _Hashing(io.RawIOBase):
    """Passes bytes through and hashes them, so a run remembers which manifest it read."""

    def __init__(self, raw: IO[bytes], digest: Any) -> None:
        self.raw, self.digest = raw, digest

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        data = self.raw.read(len(b))
        if not data:
            return 0
        self.digest.update(data)
        b[:len(data)] = data
        return len(data)

    def close(self) -> None:
        self.raw.close()
        super().close()


# -- sources -------------------------------------------------------------------------------------

def relative_source(source: str, root: str | None) -> str:
    """The source as the worker reads it: relative to its root. Raises ValueError."""
    absolute = source.startswith(("s3://", "file://", "/")) or bool(re.match(r"^[A-Za-z]:[\\/]", source))
    if not absolute:
        rel = source
    elif root is None:
        raise ValueError(f"absolute source {source} needs QAECHI_BATCH_SOURCE_ROOT")
    else:
        base = _norm_root(root)
        target = source.replace("\\", "/") if not source.startswith("s3://") else source
        if not source.startswith("s3://"):
            target = _local(target).replace("\\", "/")
        if not target.startswith(base):
            raise ValueError(f"source outside {root}: {source}")
        rel = target[len(base):]
    rel = rel.replace("\\", "/").lstrip("/")
    if not rel or any(part in ("", ".", "..") for part in rel.split("/")):
        raise ValueError(f"invalid source path: {source}")
    return rel


def _norm_root(root: str) -> str:
    if root.startswith("s3://"):
        return root.rstrip("/") + "/"
    return _local(root).replace("\\", "/").rstrip("/") + "/"


def source_exists(rel: str, root: str) -> bool:
    if root.startswith("s3://"):
        bucket, prefix = _split_s3(_norm_root(root))
        client = s3_client()
        try:
            client.head_object(Bucket=bucket, Key=prefix + rel)
            return True
        except client.exceptions.ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise
    return os.path.isfile(os.path.join(_local(root), *rel.split("/")))


# -- globs ---------------------------------------------------------------------------------------

def glob_regex(pattern: str) -> re.Pattern[str]:
    """`**/` any folders (also none), `*` within a folder, `?` one character."""
    out, i = [], 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    return re.compile("^" + "".join(out) + "$")


# -- reading -------------------------------------------------------------------------------------

class Manifest:
    """Iterate `rows()` once; `sha256` is set when it finished (bytes of a file, or the listing)."""

    def __init__(self, uri: str, spec: RunSpec | None = None, source_root: str | None = None) -> None:
        self.uri = uri
        self.spec = spec or RunSpec()
        self.source_root = source_root if source_root is not None else config.source_root()
        if is_folder(uri) and self.source_root is None:
            # Listing a folder without a root: the folder is the root.
            self.source_root = uri if uri.startswith("s3://") else _local(uri)
        self.sha256: str | None = None
        self._defaults = self.spec.defaults.values()
        self._rules = [(glob_regex(r.match), r) for r in self.spec.rules]

    @property
    def format(self) -> str:
        if is_folder(self.uri):
            return "folder"
        name = self.uri.lower().removesuffix(".gz")
        for ext, fmt in ((".jsonl", "jsonl"), (".ndjson", "jsonl"), (".csv", "csv")):
            if name.endswith(ext):
                return fmt
        raise ManifestError(f"unknown manifest format: {self.uri} (use .jsonl, .csv, optionally .gz, "
                            "or a folder: s3://bucket/prefix/ or dir:/path)")

    def rows(self) -> Iterator[Row | RowError]:
        fmt = self.format
        if fmt == "folder":
            yield from self._folder()
            return
        digest = hashlib.sha256()
        raw = _Hashing(_open_binary(self.uri), digest)
        stream: IO[bytes] = io.BufferedReader(raw, 1 << 16)
        if self.uri.lower().endswith(".gz"):
            stream = gzip.GzipFile(fileobj=stream)  # type: ignore[assignment]
        text = io.TextIOWrapper(stream, encoding="utf-8-sig", newline="")
        try:
            yield from (self._jsonl(text) if fmt == "jsonl" else self._csv(text))
        except (OSError, EOFError, UnicodeDecodeError) as exc:  # broken gzip, wrong encoding
            raise ManifestError(f"cannot read {self.uri}: {exc}") from exc
        finally:
            text.close()
        self.sha256 = digest.hexdigest()

    # -- formats
    def _jsonl(self, text: IO[str]) -> Iterator[Row | RowError]:
        for seq, line in enumerate(text, 1):
            if not line.strip():
                continue
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                yield RowError(seq, f"not JSON: {exc.msg}")
                continue
            if not isinstance(data, dict):
                yield RowError(seq, "not a JSON object")
                continue
            yield self._row(seq, data)

    def _csv(self, text: IO[str]) -> Iterator[Row | RowError]:
        reader = csv.DictReader(text)
        header = reader.fieldnames or []
        unknown = [h for h in header if h not in CSV_FIELDS]
        if unknown:
            raise ManifestError(f"unknown CSV columns: {', '.join(unknown)} (allowed: {', '.join(CSV_FIELDS)};"
                                " fields come from the spec)")
        for record in reader:
            seq = reader.line_num - 1  # the header is line 1, so rows start at 1
            data: dict[str, Any] = {k: v for k, v in record.items() if k and v not in (None, "")}
            if None in record:
                yield RowError(seq, "more values than columns")
                continue
            if "lines" in data:
                flag = str(data["lines"]).strip().lower()
                if flag not in ("true", "false", "1", "0", "yes", "no"):
                    yield RowError(seq, f"lines: not a boolean: {data['lines']}")
                    continue
                data["lines"] = flag in ("true", "1", "yes")
            yield self._row(seq, data)

    def _folder(self) -> Iterator[Row | RowError]:
        digest = hashlib.sha256()
        seq = 0
        for rel, fingerprint in self._list():
            digest.update(f"{rel}\t{fingerprint or ''}\n".encode())
            rule = next((r for rx, r in self._rules if rx.match(rel)), None)
            if rule is not None and rule.skip:
                continue
            seq += 1
            data: dict[str, Any] = {"documentId": rel, "source": rel}
            if fingerprint:
                data["etag"] = fingerprint
            yield self._row(seq, data, rule.values() if rule else {})
        self.sha256 = digest.hexdigest()

    def _list(self) -> Iterator[tuple[str, str | None]]:
        """(source relative to the root, fingerprint), sorted, so a listing is repeatable."""
        if self.uri.startswith("s3://"):
            bucket, prefix = _split_s3(self.uri)
            pages = s3_client().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
            for page in pages:
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith("/"):
                        continue
                    rel = relative_source(f"s3://{bucket}/{obj['Key']}", self.source_root)
                    yield rel, obj.get("ETag", "").strip('"') or None
            return
        top = _local(self.uri)
        if not os.path.isdir(top):
            raise ManifestError(f"folder not found: {self.uri}")
        found = []
        for dirpath, dirnames, filenames in os.walk(top):
            dirnames[:] = sorted(d for d in dirnames if not d.startswith("."))
            for name in filenames:
                if name.startswith("."):
                    continue
                path = os.path.join(dirpath, name)
                st = os.stat(path)
                found.append((relative_source(path, self.source_root), f"{st.st_size}-{st.st_mtime_ns}"))
        yield from sorted(found)

    # -- one row
    def _row(self, seq: int, data: dict[str, Any], rule: dict[str, Any] | None = None) -> Row | RowError:
        fingerprint = next((str(data.pop(k)) for k in FINGERPRINT_KEYS if data.get(k)), None)
        for k in FINGERPRINT_KEYS:
            data.pop(k, None)
        merged: dict[str, Any] = {**self._defaults, **(rule or {})}
        merged.update(data)  # the row wins (by alias; JobRequest accepts both spellings)
        try:
            if "source" in merged:
                merged["source"] = relative_source(str(merged["source"]), self.source_root)
            request = JobRequest.model_validate(_dedupe(merged))
        except ValueError as exc:  # ValidationError is a ValueError
            return RowError(seq, _short(exc))
        return Row(seq, request, fingerprint)


def _dedupe(data: dict[str, Any]) -> dict[str, Any]:
    """Defaults use snake_case names, rows camelCase: keep the row's value for each field."""
    out: dict[str, Any] = {}
    for key, value in data.items():
        snake = re.sub(r"(?<!^)([A-Z])", r"_\1", key).lower()
        out[snake] = value
    return out


def _short(exc: ValueError) -> str:
    if isinstance(exc, ValidationError):
        parts = []
        for err in exc.errors()[:3]:
            where = ".".join(to_camel(p) if isinstance(p, str) else str(p) for p in err["loc"]) or "row"
            parts.append(f"{where}: {err['msg']}")
        return "; ".join(parts)
    return str(exc)
