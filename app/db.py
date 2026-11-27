from pathlib import Path

from psycopg_pool import ConnectionPool

from app import config

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


def make_pool(dsn: str | None = None, max_size: int | None = None) -> ConnectionPool:
    pool = ConnectionPool(dsn or config.DATABASE_URL, min_size=1, max_size=max_size or config.POOL_MAX, open=True)
    migrate(pool)
    return pool


def migrate(pool: ConnectionPool):
    with pool.connection() as conn, conn.transaction():
        # Both replicas start together; serialise DDL so CREATE IF NOT EXISTS cannot race.
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (config.LEDGER_LOCK_KEY,))
        conn.execute(SCHEMA)
