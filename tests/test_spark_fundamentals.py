"""
Lesson 17 - tests of the fundamentals study, on synthetic data with a PLANTED signal:
if the code is right, it must find the relationship we built into the data.
(Classic way to test an analysis: you cannot check a correlation on real data by hand.)
"""

import random
from datetime import date, timedelta

import pytest

pyspark = pytest.importorskip("pyspark")

import spark_fundamentals as sf  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]").appName("tests-fundamentals")
        .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def business_days(start: date, end: date):
    d = start
    while d <= end:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def test_inventory_surprise_removes_the_seasonal_pattern(spark):
    """Stocks build +10 every week of the year: a +10 change is NOT a surprise."""
    rows, value = [], 1000.0
    for d in (date(2018, 1, 5) + timedelta(weeks=i) for i in range(8 * 52)):
        value += 10
        rows.append(("WCESTUS1", "CL=F", d, value))
    eia = spark.createDataFrame(rows, "series_id string, ticker string, week_ending date, value double")

    out = sf.inventory_surprises(eia).collect()
    assert out, "years 4+ should have a seasonal norm"
    assert all(abs(r["surprise"]) < 1e-9 for r in out)


def test_planted_inventory_signal_is_found(spark):
    """Price moves -0.002 per unit of surprise on the release day (+ noise): the slope must be close."""
    rnd = random.Random(42)
    fridays = [date(2018, 1, 5) + timedelta(weeks=i) for i in range(8 * 52)]
    surprises = {f: rnd.gauss(0, 5) for f in fridays}
    eia_rows, value = [], 1000.0
    for f in fridays:
        value += surprises[f]                       # no seasonality -> expected change ~ 0
        eia_rows.append(("WCESTUS1", "CL=F", f, value))
    release_days = {f + timedelta(days=5): surprises[f] for f in fridays}   # Wednesdays

    price_rows, close = [], 70.0
    for d in business_days(fridays[0], fridays[-1] + timedelta(days=10)):
        ret = -0.002 * release_days[d] + rnd.gauss(0, 0.001) if d in release_days else rnd.gauss(0, 0.001)
        close *= 1 + ret
        price_rows.append(("CL=F", d, close, ret))

    eia = spark.createDataFrame(eia_rows, "series_id string, ticker string, week_ending date, value double")
    prices = spark.createDataFrame(price_rows, "ticker string, trade_date date, close double, daily_return double")

    events = sf.surprise_events(sf.inventory_surprises(eia), prices)
    stats = sf.surprise_stats(events).collect()[0]
    assert stats["n_reports"] > 200
    assert stats["slope"] < 0 and stats["correlation"] < -0.5
    assert stats["hit_ratio"] > 0.8                 # a build pushes prices down most of the time

    buckets = {r["quintile"]: r["avg_return"] for r in sf.surprise_buckets(events).collect()}
    assert buckets[1] > 0 > buckets[5]              # biggest draws up, biggest builds down


def test_release_on_a_holiday_uses_the_next_trading_day(spark):
    events = spark.createDataFrame([("CL=F", date(2026, 12, 25))], "ticker string, release_date date")
    prices = spark.createDataFrame(
        [("CL=F", date(2026, 12, 24), 70.0, 0.0), ("CL=F", date(2026, 12, 28), 71.0, 0.01)],
        "ticker string, trade_date date, close double, daily_return double",
    )
    out = sf.first_trading_day_on_or_after(events, prices, "release_date").collect()
    assert out[0]["price_date"] == date(2026, 12, 28)


def test_cot_index_and_contrarian_signal(spark):
    """Managed money net goes up and down in a triangle wave (top every 80 weeks). We plant
    a contrarian effect: price falls for 4 weeks after an extreme long, rises after an extreme short."""
    tuesdays = [date(2018, 1, 2) + timedelta(weeks=i) for i in range(6 * 52)]
    cot_rows = []
    for i, t in enumerate(tuesdays):
        phase = i % 80
        net = 100_000 * (phase if phase <= 40 else 80 - phase) / 40
        cot_rows.append(("067651", "CL=F", t, net + 50_000.0, 50_000.0))
    cot = spark.createDataFrame(
        cot_rows, "cftc_code string, ticker string, report_date date, mm_long double, mm_short double"
    )
    index = sf.cot_index(cot)
    values = [r["cot_index"] for r in index.collect()]
    assert min(values) == 0 and max(values) == 1

    tops = [t for i, t in enumerate(tuesdays) if i % 80 == 40]
    bottoms = [t for i, t in enumerate(tuesdays) if i % 80 == 0]

    def near(d, weeks):
        return any(timedelta(days=-40) <= d - t <= timedelta(days=40) for t in weeks)

    price_rows, close = [], 70.0
    for d in business_days(tuesdays[0], tuesdays[-1] + timedelta(days=40)):
        close *= 0.995 if near(d, tops) else 1.005 if near(d, bottoms) else 1.0
        price_rows.append(("CL=F", d, close, 0.0))
    prices = spark.createDataFrame(price_rows, "ticker string, trade_date date, close double, daily_return double")

    buckets = {r["bucket"]: r for r in sf.cot_signal_buckets(sf.cot_signal_events(index, prices)).collect()}
    assert set(buckets) == {"extreme long", "extreme short", "neutral"}
    assert buckets["extreme long"]["avg_forward_return"] < 0 < buckets["extreme short"]["avg_forward_return"]
