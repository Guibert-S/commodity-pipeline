"""
Lesson 14 - MIGRATIONS: evolve the database schema of an existing warehouse.

sql/init/*.sql only runs when the database is created. To change a database that
already holds data (new table, new column), we use migrations: numbered SQL files
in sql/migrations/, applied in order. Ours are written to be idempotent
(IF NOT EXISTS, CREATE OR REPLACE...), so applying all of them at every run is safe.
Real projects use a tool that also records which migrations ran (Alembic, Flyway).

Run:  python src/migrate.py
"""

import logging
import os
from pathlib import Path

import psycopg

log = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(os.environ.get("MIGRATIONS_DIR", Path(__file__).resolve().parents[1] / "sql" / "migrations"))
DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")


def apply_migrations(conn: psycopg.Connection, folder: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply every .sql file of the folder, in name order, each in its own transaction."""
    applied = []
    for path in sorted(folder.glob("*.sql")):
        with conn.transaction():
            conn.execute(path.read_text(encoding="utf-8"))
        applied.append(path.name)
        log.info("Migration applied: %s", path.name)
    return applied


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with psycopg.connect(DSN, autocommit=True) as connection:
        apply_migrations(connection)
