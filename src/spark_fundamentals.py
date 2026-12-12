"""
Lesson 17 - SPARK: do fundamentals move prices? Two classic questions of a commodity desk.

1. INVENTORY SURPRISES (EIA)
   The market does not react to the level of stocks, but to the SURPRISE: the weekly
   change minus what is normal for that week of the year (stocks always build in some
   seasons and draw in others). Expected change = average change of the same ISO week
   over the previous 5 years. Then: how did the futures price move on the release day?
   A draw bigger than normal (negative surprise) should push prices UP.

2. SPECULATIVE POSITIONING (CFTC)
   COT index = where the managed-money net position sits between its 3-year low (0)
   and high (1). Extremes are often read as contrarian signals: when everybody is
   already long, who is left to buy? We measure the price change over the 4 weeks
   that follow the publication, by bucket of COT index.

Outputs (Parquet, mart/fundamentals/): eia_surprise_events, eia_surprise_stats,
eia_surprise_buckets, cot_signal_events, cot_signal_buckets.
Run by the spark service right after spark_analytics.py.

Caveats (say them in an interview): in-sample statistics, no transaction costs,
release-day returns use daily closes (the report comes out during the session), and
a holiday can shift a release by one day. This is an exploratory study, not a strategy.
"""

import logging

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger(__name__)

# EIA week ends on Friday; petroleum stocks are released the next Wednesday (+5 days),
# natural gas storage the next Thursday (+6 days).
RELEASE_LAG_DAYS = {"WCESTUS1": 5, "WGTSTUS1": 5, "WDISTUS1": 5, "NW2_EPG0_SWO_R48_BCF": 6}
COT_LOOKBACK_WEEKS = 156          # 3 years
COT_FORWARD_DAYS = 28             # 4 weeks
COT_EXTREME = 0.1                 # bottom / top 10% of the 3-year range


def read_latest(spark: SparkSession, path: str, keys: list[str]) -> DataFrame:
    """Read every ingest_date partition and keep the latest version of each key."""
    df = spark.read.option("mergeSchema", "true").parquet(path)
    w = Window.partitionBy(*keys).orderBy(F.col("ingest_date").desc())
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "ingest_date")


def first_trading_day_on_or_after(events: DataFrame, prices: DataFrame, date_col: str, max_days: int = 5) -> DataFrame:
    """For each event, the first price row on or after date_col (skips weekends and holidays)."""
    joined = events.alias("e").join(
        prices.alias("p"),
        (F.col("e.ticker") == F.col("p.ticker"))
        & (F.col("p.trade_date") >= F.col(f"e.{date_col}"))
        & (F.col("p.trade_date") <= F.date_add(F.col(f"e.{date_col}"), max_days)),
    )
    w = Window.partitionBy(*[F.col(f"e.{c}") for c in events.columns]).orderBy(F.col("p.trade_date"))
    return (
        joined.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
        .select("e.*", F.col("p.trade_date").alias("price_date"), F.col("p.close").alias("price_close"),
                F.col("p.daily_return").alias("price_return"))
    )


# ------------------------------------------------------------------ 1. inventory surprises
def inventory_surprises(eia: DataFrame) -> DataFrame:
    """Weekly change, seasonal expectation (same ISO week, previous 5 years) and surprise."""
    by_week = Window.partitionBy("series_id").orderBy("week_ending")
    changes = (
        eia.withColumn("change", F.col("value") - F.lag("value").over(by_week))
        .withColumn("iso_week", F.weekofyear("week_ending"))
        .withColumn("year", F.year("week_ending"))
        .filter(F.col("change").isNotNull())
    )
    h = changes.select("series_id", "iso_week", F.col("year").alias("h_year"), F.col("change").alias("h_change"))
    expected = (
        changes.alias("c").join(
            h.alias("h"),
            (F.col("c.series_id") == F.col("h.series_id"))
            & (F.col("c.iso_week") == F.col("h.iso_week"))
            & (F.col("h.h_year") < F.col("c.year"))
            & (F.col("h.h_year") >= F.col("c.year") - 5),
        )
        .groupBy("c.series_id", "c.week_ending")
        .agg(F.avg("h.h_change").alias("expected_change"), F.count("*").alias("years_in_norm"))
    )
    return (
        changes.join(expected, ["series_id", "week_ending"])
        .filter(F.col("years_in_norm") >= 3)                    # need a few years to define "normal"
        .withColumn("surprise", F.col("change") - F.col("expected_change"))
    )


def surprise_events(surprises: DataFrame, prices: DataFrame) -> DataFrame:
    """Attach the futures return of the release day to each weekly report."""
    lag = F.create_map(*[x for k, v in RELEASE_LAG_DAYS.items() for x in (F.lit(k), F.lit(v))])
    events = surprises.withColumn("release_date", F.date_add("week_ending", lag[F.col("series_id")].cast("int")))
    events = events.select(
        "series_id", "ticker", "week_ending", "release_date", "change", "expected_change", "surprise"
    )
    return first_trading_day_on_or_after(events, prices, "release_date").withColumnRenamed(
        "price_return", "release_day_return"
    )


def surprise_stats(events: DataFrame) -> DataFrame:
    """Per series: correlation, regression slope (return per unit of surprise), hit ratio."""
    return events.groupBy("series_id", "ticker").agg(
        F.count("*").alias("n_reports"),
        F.corr("surprise", "release_day_return").alias("correlation"),
        (F.covar_samp("surprise", "release_day_return") / F.var_samp("surprise")).alias("slope"),
        # share of reports where price moved OPPOSITE to the surprise (draw -> up, build -> down)
        F.avg(F.when(F.signum("surprise") != F.signum("release_day_return"), 1.0).otherwise(0.0)).alias("hit_ratio"),
    )


def surprise_buckets(events: DataFrame) -> DataFrame:
    """Average release-day return by quintile of surprise (1 = biggest draws, 5 = biggest builds)."""
    w = Window.partitionBy("series_id").orderBy("surprise")
    return (
        events.withColumn("quintile", F.ntile(5).over(w))
        .groupBy("series_id", "ticker", "quintile")
        .agg(F.count("*").alias("n_reports"), F.avg("surprise").alias("avg_surprise"),
             F.avg("release_day_return").alias("avg_return"))
        .orderBy("series_id", "quintile")
    )


# ------------------------------------------------------------------ 2. positioning signal
def cot_index(cot: DataFrame) -> DataFrame:
    """COT index: managed-money net position scaled between its 3-year low (0) and high (1)."""
    w = Window.partitionBy("ticker").orderBy("report_date").rowsBetween(-(COT_LOOKBACK_WEEKS - 1), 0)
    net = cot.withColumn("mm_net", F.col("mm_long") - F.col("mm_short"))
    lo, hi = F.min("mm_net").over(w), F.max("mm_net").over(w)
    return (
        net.withColumn("weeks_in_window", F.count("mm_net").over(w))
        .withColumn("cot_index", F.when(hi > lo, (F.col("mm_net") - lo) / (hi - lo)))
        .filter(F.col("weeks_in_window") >= 52)                # at least one year of history
    )


def cot_signal_events(index: DataFrame, prices: DataFrame) -> DataFrame:
    """Price change over the 4 weeks after the publication (Friday = report Tuesday + 3)."""
    events = (
        index.withColumn("publication_date", F.date_add("report_date", 3))
        .withColumn("horizon_date", F.date_add("report_date", 3 + COT_FORWARD_DAYS))
        .withColumn(
            "bucket",
            F.when(F.col("cot_index") >= 1 - COT_EXTREME, "extreme long")
            .when(F.col("cot_index") <= COT_EXTREME, "extreme short")
            .otherwise("neutral"),
        )
        .select("ticker", "report_date", "publication_date", "horizon_date", "mm_net", "cot_index", "bucket")
    )
    start = first_trading_day_on_or_after(events, prices, "publication_date").select(
        *events.columns, F.col("price_close").alias("close_start")
    )
    end = first_trading_day_on_or_after(start, prices, "horizon_date").select(
        *start.columns, F.col("price_close").alias("close_end")
    )
    return end.withColumn("forward_return", F.col("close_end") / F.col("close_start") - 1)


def cot_signal_buckets(events: DataFrame) -> DataFrame:
    return (
        events.groupBy("ticker", "bucket")
        .agg(F.count("*").alias("n_weeks"), F.avg("forward_return").alias("avg_forward_return"),
             F.avg(F.when(F.col("forward_return") > 0, 1.0).otherwise(0.0)).alias("share_up"))
        .orderBy("ticker", "bucket")
    )


# ------------------------------------------------------------------ job
def run(spark: SparkSession, lake: str, prices_with_returns: DataFrame) -> None:
    out = f"{lake}/mart/fundamentals"
    # trade_date is stored as text in staging (lesson 4): make every date a real DATE before joining
    prices = prices_with_returns.select(
        "ticker", F.to_date("trade_date").alias("trade_date"), "close", "daily_return"
    ).cache()

    try:
        eia = read_latest(spark, f"{lake}/staging/eia", ["series_id", "week_ending"])
    except AnalysisException:
        log.warning("No EIA data in the lake yet (run src/eia.py): inventory study skipped")
    else:
        eia = eia.withColumn("week_ending", F.to_date("week_ending"))
        events = surprise_events(inventory_surprises(eia), prices).cache()
        events.write.mode("overwrite").parquet(f"{out}/eia_surprise_events")
        stats = surprise_stats(events)
        stats.write.mode("overwrite").parquet(f"{out}/eia_surprise_stats")
        surprise_buckets(events).write.mode("overwrite").parquet(f"{out}/eia_surprise_buckets")
        stats.show(truncate=False)

    try:
        cot = read_latest(spark, f"{lake}/staging/cot", ["cftc_code", "report_date"])
    except AnalysisException:
        log.warning("No CFTC data in the lake yet (run src/cot.py): positioning study skipped")
    else:
        cot = cot.withColumn("report_date", F.to_date("report_date"))
        signals = cot_signal_events(cot_index(cot.filter(F.col("ticker").isNotNull())), prices).cache()
        signals.write.mode("overwrite").parquet(f"{out}/cot_signal_events")
        buckets = cot_signal_buckets(signals)
        buckets.write.mode("overwrite").parquet(f"{out}/cot_signal_buckets")
        buckets.show(50, truncate=False)
