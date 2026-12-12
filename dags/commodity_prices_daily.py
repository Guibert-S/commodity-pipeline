"""
Lesson 8 - the Airflow DAG.

DAG = Directed Acyclic Graph: the list of tasks and the order they run in.

    get_tickers -> extract_prices -> transform_prices -> load_prices -> quality_checks

This file only ORCHESTRATES: the real logic lives in src/ (extract.py, transform.py,
load.py, quality.py), written and tested separately.

Written with the TaskFlow API: each @task function becomes a task, and passing one
task's return value to the next one creates the dependency.

"""

import logging
import os
from datetime import timedelta

import pendulum
import psycopg
from airflow.sdk import dag, get_current_context, task

import extract
import load
import quality
import storage
import transform

DSN = os.environ["WAREHOUSE_DSN"]                     # set in docker-compose.yml
DATA_LAKE = storage.data_lake()                       # "s3://commodity-lake" in docker-compose
log = logging.getLogger(__name__)

# Re-download the last 10 days at every run: weekends, holidays, source corrections
# and missed runs are covered. Safe only because the load is idempotent (upsert).
LOOKBACK_DAYS = 10


@dag(
    dag_id="commodity_prices_daily",
    description="Daily commodity futures prices: Yahoo Finance -> raw -> staging -> PostgreSQL",
    # Cron "minute hour day-of-month month day-of-week": 22:30 UTC, Monday(1) to Friday(5),
    # after the US exchanges close.
    schedule="30 22 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,            # don't create a run for every missed day since start_date
    max_active_runs=1,        # never two runs writing at the same time
    default_args={
        "retries": 2,                          # network hiccup? try again...
        "retry_delay": timedelta(minutes=5),   # ...5 minutes later
    },
    tags=["commodities", "batch"],
)
def commodity_prices_daily():

    @task
    def get_tickers() -> list[str]:
        with psycopg.connect(DSN) as conn:
            return load.get_active_tickers(conn)

    @task
    def extract_prices(tickers: list[str]) -> str:
        # Reference date of the run. A manual run may have no logical_date: fall back to now.
        context = get_current_context()
        run_date = (context.get("logical_date") or pendulum.now("UTC")).date()

        df = extract.fetch_prices(tickers, run_date - timedelta(days=LOOKBACK_DAYS), run_date + timedelta(days=1))
        # We return the FILE PATH, not the DataFrame: return values travel between tasks
        # through "XCom", stored in Airflow's database. Fine for a string, not for data.
        return extract.save_raw(df, DATA_LAKE, run_date)

    @task
    def transform_prices(raw_path: str) -> str:
        staging_path = transform.transform_file(raw_path, DATA_LAKE)
        # Non-blocking check (lesson 9): log suspicious rows, don't stop the run
        for row in quality.find_ohlc_anomalies(storage.read_parquet(staging_path)).itertuples():
            log.warning("OHLC anomaly: %s %s close=%s outside [%s, %s]",
                        row.ticker, row.trade_date, row.close, row.low, row.high)
        return staging_path

    @task
    def load_prices(staging_path: str) -> int:
        df = storage.read_parquet(staging_path)
        with psycopg.connect(DSN) as conn:
            return load.upsert_prices(conn, df)

    # Passing each result to the next task creates the dependencies.
    # This chain of calls IS the graph you see in the Airflow UI.
    tickers = get_tickers()
    raw_path = extract_prices(tickers)
    staging_path = transform_prices(raw_path)
    rows = load_prices(staging_path)

    # retries=0: a network call may succeed on a 2nd try, bad data won't fix itself
    # in 5 minutes. Fail immediately so a human looks at it.
    @task(retries=0)
    def quality_checks(_rows: int) -> dict[str, int]:
        # _rows is unused: receiving it only makes this task wait for load_prices
        with psycopg.connect(DSN) as conn:
            return quality.run_checks(conn)

    quality_checks(rows)


commodity_prices_daily()
