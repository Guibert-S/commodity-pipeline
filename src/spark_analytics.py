"""
Lesson 13 - SPARK: analytics on the full price history of the data lake.

Reads every staging partition of the lake (years of history), and builds the
"gold" layer (mart) that analysts and risk managers use:

  mart/daily_metrics       one row per commodity per day: returns, 20-day volatility,
                           50-day moving average, drawdown from the running peak
  mart/monthly_summary     monthly OHLC candles, volume and monthly return
  mart/return_correlations correlation of daily returns between every pair of
                           commodities over the last year
  mart/fundamentals/...    inventory surprises and positioning vs prices (spark_fundamentals.py)

Why Spark? The same code runs on a laptop (local[*]) and on a cluster of 100
machines (EMR, Databricks, Kubernetes): Spark splits the data into partitions and
processes them in parallel. Our history fits in memory, but the design scales.

Every transformation is a function DataFrame -> DataFrame, tested in tests/test_spark_analytics.py.
Run (Docker):  docker compose run --rm spark
"""

import logging
import math
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

import spark_fundamentals

log = logging.getLogger(__name__)

TRADING_DAYS_PER_YEAR = 252


def build_spark(app_name: str = "commodity-analytics") -> SparkSession:
    """Local Spark session. S3 settings are only added when the lake is on S3 (s3a://)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        # Default is 200 partitions after a shuffle (join, groupBy): right for big clusters,
        # wasteful for a few MB on a laptop. Tune it to the data size.
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    endpoint = os.environ.get("S3_ENDPOINT_URL")
    if endpoint:  # local S3 server (SeaweedFS); on real AWS, IAM roles replace all of this
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")       # s3://endpoint/bucket/key
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
    return builder.getOrCreate()


def deduplicate_latest(staging: DataFrame) -> DataFrame:
    """Each daily run re-downloads the last 10 days, so the same (ticker, trade_date)
    appears in several ingest_date partitions. Keep the most recently ingested version."""
    w = Window.partitionBy("ticker", "trade_date").orderBy(F.col("ingest_date").desc())
    return staging.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "ingest_date")


def add_daily_metrics(prices: DataFrame) -> DataFrame:
    """Per commodity, in date order: returns, rolling volatility, moving average, drawdown."""
    by_date = Window.partitionBy("ticker").orderBy("trade_date")
    last_20 = by_date.rowsBetween(-19, Window.currentRow)
    last_50 = by_date.rowsBetween(-49, Window.currentRow)
    since_start = by_date.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    prev_close = F.lag("close").over(by_date)
    return (
        prices.withColumn("daily_return", F.col("close") / prev_close - 1)
        # log returns add up over time; log() of a negative price (WTI, April 2020) gives NULL
        .withColumn("log_return", F.log(F.col("close") / prev_close))
        # annualised volatility, only once 20 returns are available
        .withColumn(
            "vol_20d",
            F.when(
                F.count("log_return").over(last_20) >= 20,
                F.stddev("log_return").over(last_20) * math.sqrt(TRADING_DAYS_PER_YEAR),
            ),
        )
        .withColumn("ma_50d", F.when(F.count("close").over(last_50) >= 50, F.avg("close").over(last_50)))
        .withColumn("drawdown", F.col("close") / F.max("close").over(since_start) - 1)
    )


def monthly_summary(prices: DataFrame) -> DataFrame:
    """Monthly candles: first open, highest high, lowest low, last close, total volume."""
    monthly = (
        prices.withColumn("month", F.trunc("trade_date", "month"))
        .groupBy("ticker", "month")
        .agg(
            F.min_by("open", "trade_date").alias("open"),     # open of the FIRST day of the month
            F.max("high").alias("high"),
            F.min("low").alias("low"),
            F.max_by("close", "trade_date").alias("close"),   # close of the LAST day of the month
            F.sum("volume").alias("volume"),
            F.count("*").alias("trading_days"),
        )
    )
    by_month = Window.partitionBy("ticker").orderBy("month")
    return monthly.withColumn("monthly_return", F.col("close") / F.lag("close").over(by_month) - 1)


def return_correlations(metrics: DataFrame, lookback_days: int = 365) -> DataFrame:
    """Correlation of daily returns for every pair of commodities, over the last year.

    A self-join on the date puts the two returns of the same day side by side;
    a.ticker < b.ticker keeps each pair once (CL=F/GC=F, not also GC=F/CL=F).
    """
    last_date = metrics.agg(F.max("trade_date")).first()[0]
    recent = metrics.filter(F.col("trade_date") > F.date_sub(F.lit(last_date), lookback_days)).select(
        "ticker", "trade_date", "daily_return"
    )
    a, b = recent.alias("a"), recent.alias("b")
    return (
        a.join(b, (F.col("a.trade_date") == F.col("b.trade_date")) & (F.col("a.ticker") < F.col("b.ticker")))
        .groupBy(F.col("a.ticker").alias("ticker_a"), F.col("b.ticker").alias("ticker_b"))
        .agg(
            F.corr("a.daily_return", "b.daily_return").alias("correlation"),
            F.count("*").alias("common_days"),
        )
        .orderBy(F.col("correlation").desc())
    )


def run(spark: SparkSession, lake: str) -> None:
    staging = spark.read.parquet(f"{lake}/staging/prices")   # ingest_date is read from the folder names
    prices = deduplicate_latest(staging).cache()             # re-used 3 times below: keep it in memory
    log.info("%d prices, %d commodities", prices.count(), prices.select("ticker").distinct().count())

    metrics = add_daily_metrics(prices).cache()
    # partitionBy -> one folder per commodity: a query on CL=F only reads CL=F files
    metrics.write.mode("overwrite").partitionBy("ticker").parquet(f"{lake}/mart/daily_metrics")
    monthly_summary(prices).write.mode("overwrite").parquet(f"{lake}/mart/monthly_summary")

    correlations = return_correlations(metrics)
    correlations.write.mode("overwrite").parquet(f"{lake}/mart/return_correlations")
    correlations.show(10, truncate=False)

    # Lesson 17: do inventories and positioning move prices?
    spark_fundamentals.run(spark, lake, metrics)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # Spark talks to S3 through "s3a://" (the Hadoop S3 connector), not "s3://"
    lake = os.environ.get("DATA_LAKE_PATH", "data").replace("s3://", "s3a://")
    session = build_spark()
    try:
        run(session, lake)
    finally:
        session.stop()
