"""
Lesson 7 - LOAD: clean staging file -> PostgreSQL, with an idempotent upsert.

Pattern (classic in data warehouses), all in ONE transaction:
  1. bulk-insert the batch into a TEMPORARY table (no constraints, fast)
  2. merge it into the fact table with one INSERT ... SELECT ... ON CONFLICT
  3. commit -> everything is written; any error -> rollback -> nothing is written

Run with:  python src/load.py
"""

import logging
import os
from pathlib import Path

import pandas as pd
import psycopg

log = logging.getLogger(__name__)

# Connection string read from an environment variable, with a local default.
# Never hard-code real credentials: in production this comes from a secret manager.
DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")

# Temporary table: lives only during the transaction, dropped automatically on commit.
CREATE_TEMP_SQL = """
CREATE TEMP TABLE tmp_prices (
    ticker      TEXT,
    trade_date  DATE,
    close       NUMERIC(14, 4),
    volume      BIGINT
) ON COMMIT DROP
"""

INSERT_TEMP_SQL = "INSERT INTO tmp_prices (ticker, trade_date, close, volume) VALUES (%s, %s, %s, %s)"

# Merge: the JOIN translates ticker -> commodity_id (unknown tickers are dropped by the JOIN),
# ON CONFLICT turns the INSERT into an UPSERT -> idempotent load (lesson 4).
MERGE_SQL = """
INSERT INTO fact_daily_price (commodity_id, trade_date, close, volume, loaded_at)
SELECT d.commodity_id, t.trade_date, t.close, t.volume, now()
FROM tmp_prices t
JOIN dim_commodity d ON d.ticker = t.ticker
ON CONFLICT (commodity_id, trade_date) DO UPDATE SET
    close     = EXCLUDED.close,
    volume    = EXCLUDED.volume,
    loaded_at = EXCLUDED.loaded_at
"""


def get_active_tickers(conn: psycopg.Connection) -> list[str]:
    """The dimension table is the single source of truth for what we ingest."""
    with conn.cursor() as cur:
        cur.execute("SELECT ticker FROM dim_commodity ORDER BY ticker")
        return [row[0] for row in cur.fetchall()]


def dataframe_to_rows(df: pd.DataFrame) -> list[tuple]:
    """DataFrame -> list of tuples for the database. NaN / <NA> become None (= SQL NULL)."""
    cols = ["ticker", "trade_date", "close", "volume"]
    clean = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(row) for row in clean.itertuples(index=False, name=None)]


def upsert_prices(conn: psycopg.Connection, df: pd.DataFrame) -> int:
    """Upsert all rows in ONE transaction. Returns the number of rows inserted or updated."""
    rows = dataframe_to_rows(df)
    if not rows:
        log.warning("Nothing to load")
        return 0

    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TEMP_SQL)              # 1. temporary table
            cur.executemany(INSERT_TEMP_SQL, rows)    # 2. bulk insert of the batch (parameterised: no SQL injection)
            cur.execute(MERGE_SQL)                    # 3. one set-based upsert into the fact table
            affected = cur.rowcount                   #    number of rows inserted or updated
        conn.commit()
    except Exception:
        conn.rollback()   # nothing half-written: the fact table stays as it was
        raise

    if affected < len(rows):
        log.warning("%d rows ignored: ticker unknown in dim_commodity", len(rows) - affected)
    log.info("%d rows upserted into fact_daily_price", affected)
    return affected


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    # Load the most recent staging partition (run src/transform.py first)
    latest = sorted(Path("data/staging/prices").glob("ingest_date=*/prices.csv"))[-1]
    df = pd.read_csv(latest)
    log.info("Loading %s (%d rows)", latest, len(df))

    with psycopg.connect(DSN) as conn:
        upsert_prices(conn, df)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM fact_daily_price")
            print("Rows in fact_daily_price:", cur.fetchone()[0])
