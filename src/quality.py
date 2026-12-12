"""
Lesson 9 - DATA QUALITY.

Two kinds of checks, two severities:

1. BLOCKING checks, in SQL, on the warehouse after the load (run_checks):
   each query counts "bad" rows. 0 -> OK. Anything else -> DataQualityError
   -> the Airflow task fails -> the run turns red -> someone looks at it.

2. WARNING checks, in pandas, on the staging data (find_ohlc_anomalies):
   suspicious rows are logged, not blocked. Example: the cocoa row of
   2026-12-04 where close (5318) is above the day's high (5308).

A pipeline that "succeeds" while loading wrong data is worse than one that
fails loudly: people downstream would trust bad numbers.

Test with:  python src/quality.py
"""

import logging
import os
from dataclasses import dataclass

import pandas as pd
import psycopg

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    """Raised when at least one blocking check fails."""


@dataclass(frozen=True)
class Check:
    name: str
    description: str
    sql: str            # must return ONE number: the count of bad rows


CHECKS = [
    Check(
        name="stale_commodities",
        description="Every commodity must have a price in the last 7 days "
                    "(catches a ticker that silently stopped being delivered)",
        sql="""
            SELECT count(*) FROM dim_commodity d
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_daily_price f
                WHERE f.commodity_id = d.commodity_id
                  AND f.trade_date >= current_date - 7
            )
        """,
    ),
    Check(
        name="extreme_daily_move",
        description="A daily move above 50% in absolute value is probably a data error",
        sql="""
            SELECT count(*) FROM v_daily_price
            WHERE abs(daily_return) > 0.5
              AND trade_date >= current_date - 30
        """,
    ),
    Check(
        name="future_dates",
        description="No price can be dated in the future",
        sql="SELECT count(*) FROM fact_daily_price WHERE trade_date > current_date",
    ),
    Check(
        name="negative_volume",
        description="A traded volume can never be negative",
        sql="SELECT count(*) FROM fact_daily_price WHERE volume < 0",
    ),
]


# Lesson 14 - checks for the weekly CFTC positions (run by the weekly DAG)
COT_CHECKS = [
    Check(
        name="stale_cot",
        description="Every commodity with a CFTC code must have a report in the last 10 days "
                    "(reports are weekly; 10 days tolerates one public holiday)",
        sql="""
            SELECT count(*) FROM dim_commodity d
            WHERE d.cftc_code IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM fact_cot_positions c
                WHERE c.commodity_id = d.commodity_id AND c.report_date >= current_date - 10
            )
        """,
    ),
    Check(
        name="positions_above_open_interest",
        description="A category cannot hold more contracts on one side than the whole open interest",
        sql="""
            SELECT count(*) FROM fact_cot_positions
            WHERE greatest(prod_long, prod_short, swap_long, swap_short, mm_long, mm_short) > open_interest
        """,
    ),
]
def run_checks(conn: psycopg.Connection, checks: list[Check] = CHECKS) -> dict[str, int]:
    """Run EVERY check (even after a failure, to report all problems at once)."""
    results = {}
    with conn.cursor() as cur:
        for check in checks:
            cur.execute(check.sql)
            bad_rows = cur.fetchone()[0]
            results[check.name] = bad_rows
            status = "OK" if bad_rows == 0 else "FAILED"
            log.info("[%s] %s: %d bad rows - %s", status, check.name, bad_rows, check.description)

    failed = {name: n for name, n in results.items() if n > 0}
    if failed:
        raise DataQualityError(f"Data quality checks failed: {failed}")
    return results


def find_ohlc_anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """Return the staging rows where the close is outside the [low, high] range of the day.

    Non-blocking: the caller logs them as warnings. The exchange data may be wrong,
    but it may also be a settlement price published after the session: a human decides.
    """
    # Boolean masks combined with | ("or"); each condition needs its own parentheses
    return df[(df["close"] > df["high"]) | (df["close"] < df["low"])]


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    import storage

    # 1. Warning checks on the latest staging file
    latest = storage.latest_partition(storage.data_lake(), "staging/prices")
    anomalies = find_ohlc_anomalies(storage.read_parquet(latest))
    for row in anomalies.itertuples():
        log.warning("OHLC anomaly: %s %s close=%s outside [%s, %s]",
                    row.ticker, row.trade_date, row.close, row.low, row.high)

    # 2. Blocking checks on the warehouse
    dsn = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")
    with psycopg.connect(dsn) as conn:
        print(run_checks(conn))
