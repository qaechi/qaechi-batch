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
