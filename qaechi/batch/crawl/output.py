"""Where snapshots and the manifest go: a local folder or s3://bucket/prefix/."""

from __future__ import annotations

import json
import os
from typing import Any

from ..manifest import _local, _split_s3, s3_client


class Output:
    def __init__(self, uri: str) -> None:
        self.s3 = uri.startswith("s3://")
        self.uri = uri.rstrip("/") + "/"
        if self.s3:
            self.bucket, self.prefix = _split_s3(self.uri)
            self._client: Any = s3_client()
        else:
            self.root = _local(uri)

    def location(self, rel: str) -> str:
        """The absolute place of a snapshot: an s3:// URI or a local path."""
        return self.uri + rel if self.s3 else os.path.join(self.root, *rel.split("/"))

    def put(self, rel: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        if self.s3:
            self._client.put_object(Bucket=self.bucket, Key=self.prefix + rel, Body=data,
                                    ContentType=content_type)
            return
        path = self.location(rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)

    def get(self, rel: str) -> bytes | None:
        if self.s3:
            try:
                return self._client.get_object(Bucket=self.bucket, Key=self.prefix + rel)["Body"].read()
            except self._client.exceptions.NoSuchKey:
                return None
        try:
            with open(self.location(rel), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def get_json(self, rel: str) -> dict[str, Any] | None:
        raw = self.get(rel)
        if raw is None:
            return None
        try:
            data = json.loads(raw)
        except ValueError:
            return None
        return data if isinstance(data, dict) else None


def write_text(uri: str, text: str, content_type: str) -> None:
    """Write one file (the manifest) to a local path or an s3:// URI."""
    data = text.encode("utf-8")
    if uri.startswith("s3://"):
        bucket, key = _split_s3(uri)
        s3_client().put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)
        return
    path = _local(uri)
    if os.path.dirname(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
