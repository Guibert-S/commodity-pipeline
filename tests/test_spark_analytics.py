"""
Lesson 13 - unit tests of the Spark transformations, on a local Spark session.
Skipped when pyspark is not installed (it needs Java): run them with
    pip install -r requirements-spark.txt
"""

from datetime import date

import pytest

pyspark = pytest.importorskip("pyspark")

import spark_analytics as sa  # noqa: E402  (import after the skip check on purpose)

COLUMNS = "ticker string, trade_date date, open double, high double, low double, close double, volume long"


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]").appName("tests")
        .config("spark.sql.shuffle.partitions", "1")       # tiny data: 1 partition is enough and faster
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_deduplicate_keeps_the_latest_ingestion(spark):
    rows = [
        ("CL=F", date(2026, 12, 11), 77.10, date(2026, 12, 11)),
        ("CL=F", date(2026, 12, 11), 77.20, date(2026, 12, 12)),   # corrected the next day
    ]
    staging = spark.createDataFrame(rows, "ticker string, trade_date date, close double, ingest_date date")

    out = sa.deduplicate_latest(staging).collect()
    assert len(out) == 1 and out[0]["close"] == 77.20


def test_daily_return_and_drawdown(spark):
    rows = [("CL=F", date(2026, 12, d), 1.0, 1.0, 1.0, close, 1) for d, close in [(1, 100.0), (2, 110.0), (3, 99.0)]]
    out = sa.add_daily_metrics(spark.createDataFrame(rows, COLUMNS)).orderBy("trade_date").collect()

    assert out[0]["daily_return"] is None                       # no previous day
    assert out[1]["daily_return"] == pytest.approx(0.10)
    assert out[2]["drawdown"] == pytest.approx(99 / 110 - 1)    # 10% below the 110 peak
    assert out[2]["vol_20d"] is None                            # needs 20 returns


def test_monthly_candle_uses_first_open_and_last_close(spark):
    rows = [
        ("GC=F", date(2026, 11, 3), 10.0, 12.0, 9.0, 11.0, 5),
        ("GC=F", date(2026, 11, 20), 11.0, 15.0, 10.0, 14.0, 5),
        ("GC=F", date(2026, 11, 28), 14.0, 14.5, 8.0, 13.0, 5),
    ]
    out = sa.monthly_summary(spark.createDataFrame(rows, COLUMNS)).collect()[0]

    assert (out["open"], out["high"], out["low"], out["close"]) == (10.0, 15.0, 8.0, 13.0)
    assert out["volume"] == 15 and out["trading_days"] == 3


def test_correlation_of_identical_moves_is_one(spark):
    closes = [100.0, 101.0, 99.0, 102.0, 103.0]
    rows = [(t, date(2026, 12, i + 1), 1.0, 1.0, 1.0, c * k, 1)
            for t, k in [("CL=F", 1.0), ("BZ=F", 1.05)] for i, c in enumerate(closes)]
    metrics = sa.add_daily_metrics(spark.createDataFrame(rows, COLUMNS))

    out = sa.return_correlations(metrics).collect()
    assert len(out) == 1                                        # one pair, counted once
    assert (out[0]["ticker_a"], out[0]["ticker_b"]) == ("BZ=F", "CL=F")
    assert out[0]["correlation"] == pytest.approx(1.0)
