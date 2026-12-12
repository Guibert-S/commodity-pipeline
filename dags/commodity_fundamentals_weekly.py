"""
Lesson 14 - weekly DAG for fundamental data.

                       ┌-> load_cot_positions   -> cot_quality_checks
    apply_migrations --┤
                       └-> load_eia_inventories -> eia_quality_checks

CFTC publishes on Friday 3:30 pm New York (positions as of Tuesday): we run on
Friday 23:00 UTC. Each run reloads the last 8 weeks: late corrections and missed
runs heal automatically, as with the prices (the upsert makes it idempotent).

EIA publishes oil stocks on Wednesday and gas storage on Thursday: Friday also works.
The two branches are independent: if the CFTC API is down, the EIA data still loads.
"""

import os
from datetime import timedelta

import pendulum
import psycopg
from airflow.sdk import dag, task

import cot
import eia
import migrate
import quality
import storage

DSN = os.environ["WAREHOUSE_DSN"]
LOOKBACK_WEEKS = 8


@dag(
    dag_id="commodity_fundamentals_weekly",
    description="Weekly fundamentals: CFTC positions + EIA inventories -> data lake -> PostgreSQL",
    schedule="0 23 * * 5",                       # Friday 23:00 UTC
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["commodities", "fundamentals", "weekly"],
)
def commodity_fundamentals_weekly():

    @task
    def apply_migrations() -> list[str]:
        # Brings an existing warehouse up to date (new tables/columns) before loading
        with psycopg.connect(DSN, autocommit=True) as conn:
            return migrate.apply_migrations(conn)

    @task
    def load_cot_positions(_migrations: list[str]) -> int:
        with psycopg.connect(DSN) as conn:
            return cot.run(conn, LOOKBACK_WEEKS, storage.data_lake())

    @task(retries=0)
    def cot_quality_checks(_rows: int) -> dict[str, int]:
        with psycopg.connect(DSN) as conn:
            return quality.run_checks(conn, quality.COT_CHECKS)

    @task
    def load_eia_inventories(_migrations: list[str]) -> int:
        with psycopg.connect(DSN) as conn:
            return eia.run(conn, LOOKBACK_WEEKS, storage.data_lake())

    @task(retries=0)
    def eia_quality_checks(_rows: int) -> dict[str, int]:
        with psycopg.connect(DSN) as conn:
            return quality.run_checks(conn, quality.EIA_CHECKS)

    # One upstream task feeding two independent branches = a fan-out
    migrations = apply_migrations()
    cot_quality_checks(load_cot_positions(migrations))
    eia_quality_checks(load_eia_inventories(migrations))


commodity_fundamentals_weekly()
