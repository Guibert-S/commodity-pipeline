"""
Lesson 13 - BACKFILL: load several years of history in one go.

The daily DAG only looks 10 days back. To give Spark something worth analysing,
this script downloads N years for every active commodity, then runs the SAME
functions as the DAG: extract -> raw, transform -> staging, load -> PostgreSQL.
Because every step is idempotent, it can be re-run safely.

Run inside the Airflow container (S3 and database settings are already there):
    docker compose exec airflow python /opt/airflow/src/backfill.py --years 5
"""

import argparse
import logging
import os
from datetime import date, timedelta

import psycopg

import extract
import load
import storage
import transform

log = logging.getLogger(__name__)

DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")


def main(years: int) -> None:
    lake = storage.data_lake()
    today = date.today()
    with psycopg.connect(DSN) as conn:
        tickers = load.get_active_tickers(conn)
        log.info("Backfilling %d years for %s", years, tickers)

        df = extract.fetch_prices(tickers, today - timedelta(days=365 * years), today + timedelta(days=1))
        raw_path = extract.save_raw(df, lake, today)
        staging_path = transform.transform_file(raw_path, lake)
        rows = load.upsert_prices(conn, storage.read_parquet(staging_path))
    log.info("Backfill done: %d rows in staging and in fact_daily_price", rows)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load several years of commodity prices")
    parser.add_argument("--years", type=int, default=5)
    main(parser.parse_args().years)
