"""Settings from environment variables."""

from __future__ import annotations

import os


def _get(name: str) -> str | None:
    value = os.getenv(name)
    return value.strip() if value and value.strip() else None


def source_root() -> str | None:
    # The worker's source root: the folder of QAECHI_SOURCE_DIR or the s3:// of QAECHI_SOURCE_S3_URI.
    return _get("QAECHI_BATCH_SOURCE_ROOT")


def s3_endpoint_url() -> str | None:
    # MinIO, Cloudflare R2 and other S3-compatible stores. Unset = AWS.
    return _get("QAECHI_S3_ENDPOINT_URL") or _get("AWS_ENDPOINT_URL_S3") or _get("AWS_ENDPOINT_URL")
