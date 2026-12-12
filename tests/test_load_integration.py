"""
Lesson 11 - INTEGRATION test: the load against a REAL PostgreSQL.

Unit tests (test_transform.py, test_stream.py) check pure functions with fake data.
This test checks what they cannot: that our SQL actually works in PostgreSQL and
that the load is idempotent for real.

It only runs when TEST_WAREHOUSE_DSN is set (in the GitHub Actions CI, which starts
a throw-away PostgreSQL). Locally it is skipped. The TEST_ prefix is deliberate:
this test empties the fact table, so it must never point at your real warehouse.
"""

import os
from datetime import date

import pandas as pd
import pytest

from load import upsert_prices
from transform import clean_prices

DSN = os.environ.get("TEST_WAREHOUSE_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a test PostgreSQL (TEST_WAREHOUSE_DSN)")


def make_raw(rows):
    return pd.DataFrame(rows, columns=["ticker", "Date", "Open", "High", "Low", "Close", "Volume"])


@pytest.fixture
def conn():
    import psycopg

    with psycopg.connect(DSN) as connection:
        connection.execute("TRUNCATE fact_daily_price")   # start every test from an empty table
        connection.commit()
        yield connection


def count_rows(conn) -> int:
    return conn.execute("SELECT count(*) FROM fact_daily_price").fetchone()[0]


def test_upsert_is_idempotent(conn):
    df = clean_prices(make_raw([
        ["CL=F", "2026-12-10", 1, 1, 1, 81.91, 1000],
        ["CL=F", "2026-12-11", 1, 1, 1, 77.20, 1000],
        ["GC=F", "2026-12-11", 1, 1, 1, 4200.0, 50],
    ]))

    assert upsert_prices(conn, df) == 3
    assert upsert_prices(conn, df) == 3     # same batch again: rows updated, not duplicated
    assert count_rows(conn) == 3


def test_upsert_updates_a_corrected_price(conn):
    upsert_prices(conn, clean_prices(make_raw([["CL=F", "2026-12-11", 1, 1, 1, 77.20, 1000]])))
    upsert_prices(conn, clean_prices(make_raw([["CL=F", "2026-12-11", 1, 1, 1, 77.35, 1000]])))

    close = conn.execute(
        "SELECT f.close FROM fact_daily_price f JOIN dim_commodity d USING (commodity_id) "
        "WHERE d.ticker = 'CL=F' AND f.trade_date = %s", (date(2026, 12, 11),)
    ).fetchone()[0]
    assert float(close) == 77.35
    assert count_rows(conn) == 1


def test_unknown_ticker_is_ignored(conn):
    df = clean_prices(make_raw([["FAKE=X", "2026-12-11", 1, 1, 1, 1.0, 1]]))

    assert upsert_prices(conn, df) == 0
    assert count_rows(conn) == 0
