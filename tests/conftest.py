import os
import tempfile

import pytest


@pytest.fixture(scope="session")
def database_url():
    """QAECHI_TEST_DATABASE_URL (CI: a postgres service), else a local pgserver if installed."""
    url = os.getenv("QAECHI_TEST_DATABASE_URL")
    if url:
        yield url
        return
    pgserver = pytest.importorskip("pgserver", reason="set QAECHI_TEST_DATABASE_URL or pip install pgserver")
    server = pgserver.get_server(tempfile.mkdtemp(), cleanup_mode="stop")
    yield server.get_uri()
    server.cleanup()


@pytest.fixture
def store(database_url):
    pytest.importorskip("psycopg")
    from qaechi.batch.store import Store

    db = Store(database_url, max_size=4)
    with db.tx() as conn:
        conn.execute("DROP TABLE IF EXISTS qaechi_batch_items, qaechi_batch_runs, qaechi_batch_documents")
    db.migrate()
    yield db
    db.close()


@pytest.fixture
def s3(monkeypatch):
    moto = pytest.importorskip("moto")
    boto3 = pytest.importorskip("boto3")
    for name, value in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
                        "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(name, value)
    for name in ("QAECHI_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"):
        monkeypatch.delenv(name, raising=False)
    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="docs")
        yield client
