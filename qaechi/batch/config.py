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


class MissingConfig(RuntimeError):
    pass


def _int(name: str, default: int, minimum: int = 1) -> int:
    try:
        value = int(_get(name) or default)
    except ValueError:
        return default
    return value if value >= minimum else default


def database_url() -> str:
    url = _get("QAECHI_BATCH_DATABASE_URL") or _get("QAECHI_DATABASE_URL")
    if not url:
        raise MissingConfig("QAECHI_BATCH_DATABASE_URL (or QAECHI_DATABASE_URL) is not set")
    return url


def max_in_flight() -> int:
    # Jobs published and not yet finished, over all runs. Each run also has its own maxInFlight.
    return _int("QAECHI_BATCH_MAX_IN_FLIGHT", 1000)


def kafka_bootstrap_servers() -> str:
    value = _get("QAECHI_KAFKA_BOOTSTRAP_SERVERS")
    if not value:
        raise MissingConfig("QAECHI_KAFKA_BOOTSTRAP_SERVERS is not set")
    return value


def topic_jobs() -> str:
    return _get("QAECHI_KAFKA_TOPIC_JOBS") or "qaechi.parse.jobs"


def topic_results() -> str:
    return _get("QAECHI_KAFKA_TOPIC_RESULTS") or "qaechi.parse.results"


def group_id() -> str:
    return _get("QAECHI_BATCH_GROUP_ID") or "qaechi-batch"


def kafka_conf() -> dict[str, str]:
    """QAECHI_KAFKA_CONF_SASL_MECHANISM=... -> {"sasl.mechanism": ...}, as in the parser and sink."""
    prefix = "QAECHI_KAFKA_CONF_"
    return {k[len(prefix):].lower().replace("_", "."): v for k, v in os.environ.items()
            if k.startswith(prefix) and v}


def internal_token() -> str:
    token = _get("QAECHI_INTERNAL_TOKEN")
    if not token:
        raise MissingConfig("QAECHI_INTERNAL_TOKEN is not set (the same token as the parser's)")
    return token


def report_uri() -> str | None:
    # Where finished runs' reports are written: s3://bucket/prefix or a folder. Unset: only on request.
    return _get("QAECHI_BATCH_REPORT_URI")


def batch_url() -> str:
    # Where the client and CLI find the coordinator.
    return (_get("QAECHI_BATCH_URL") or "http://127.0.0.1:3200").rstrip("/")


def client_token() -> str | None:
    return _get("QAECHI_INTERNAL_TOKEN")
