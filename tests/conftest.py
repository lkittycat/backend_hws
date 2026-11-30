import os
import subprocess
import sys
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio


@pytest.fixture(scope="session")
def migrated_database_url():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL integration tests")
    subprocess.run(
        [str(Path(sys.executable).with_name("pgmigrate")), "-d", "db",
         "-c", url, "-t", "latest", "migrate"],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
    return url


@pytest_asyncio.fixture
async def db_connection(migrated_database_url):
    connection = await asyncpg.connect(migrated_database_url)
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()
