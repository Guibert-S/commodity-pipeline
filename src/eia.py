"""
Lesson 14 (part 2) - EIA WEEKLY INVENTORIES: the stocks the oil and gas markets watch.

Every Wednesday the US Energy Information Administration publishes crude oil,
gasoline and distillate stocks; every Thursday, natural gas in storage. A bigger
draw than expected is bullish for prices, a build is bearish.

Source: EIA API v2, free, needs an API key (https://www.eia.gov/opendata/).
The key is read from the EIA_API_KEY environment variable, set in the .env file
of the project, which is never committed to Git.

Manual run / backfill:  python src/eia.py --weeks 260
"""

import argparse
import logging
import os
from datetime import date, timedelta

import pandas as pd
import psycopg
import requests

import storage

log = logging.getLogger(__name__)

API_BASE = "https://api.eia.gov/v2"
DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")


def api_key() -> str:
    key = os.environ.get("EIA_API_KEY")
    if not key:
        raise RuntimeError("EIA_API_KEY is not set: add it to the .env file of the project")
    return key


# --------------------------------------------------------------------------- extract
def fetch_series(route: str, series_ids: list[str], since: date, timeout: int = 60) -> pd.DataFrame:
    """Weekly values of some series of one API route since a date."""
    params = {
        "api_key": api_key(),               # EIA reads the key from the URL, not from a header
        "frequency": "weekly",
        "data[0]": "value",
        "facets[series][]": series_ids,     # requests repeats the parameter for each series
        "start": since.isoformat(),
        "sort[0][column]": "period",
        "sort[0][direction]": "asc",
        "length": 5000,                     # API maximum per call; 5 years x 4 series is ~1,000 rows
    }
    response = requests.get(f"{API_BASE}/{route}/data/", params=params, timeout=timeout)
    response.raise_for_status()
    rows = response.json()["response"]["data"]
    log.info("%s: %d rows since %s", route, len(rows), since)
    return pd.DataFrame(rows)


def fetch_all(series: pd.DataFrame, since: date) -> pd.DataFrame:
    """One call per route (petroleum, natural gas), all the series of that route at once."""
    frames = [fetch_series(route, list(group["series_id"]), since) for route, group in series.groupby("route")]
    frames = [f for f in frames if not f.empty]
    if not frames:
        raise RuntimeError("No EIA data returned: API down, invalid key, or wrong series ids?")
    return pd.concat(frames, ignore_index=True)


# --------------------------------------------------------------------------- transform
def clean_eia(raw: pd.DataFrame) -> pd.DataFrame:
    """Keep series, week and value; type them; drop missing values and duplicates."""
    df = raw.rename(columns={"series": "series_id", "period": "week_ending"})
    df = df[["series_id", "week_ending", "value"]].copy()
    df["week_ending"] = pd.to_datetime(df["week_ending"].astype(str).str[:10], format="%Y-%m-%d").dt.date
    df["value"] = pd.to_numeric(df["value"], errors="coerce")       # the API sometimes sends numbers as text
    df = df.dropna(subset=["value"])
    return df.drop_duplicates(subset=["series_id", "week_ending"], keep="last").reset_index(drop=True)


# --------------------------------------------------------------------------- load
UPSERT_SQL = """
INSERT INTO fact_eia_inventory (series_id, week_ending, value, loaded_at)
VALUES (%s, %s, %s, now())
ON CONFLICT (series_id, week_ending) DO UPDATE SET value = EXCLUDED.value, loaded_at = EXCLUDED.loaded_at
"""


def get_series(conn: psycopg.Connection) -> pd.DataFrame:
    rows = conn.execute("SELECT series_id, route, ticker FROM dim_eia_series ORDER BY series_id").fetchall()
    return pd.DataFrame(rows, columns=["series_id", "route", "ticker"])


def upsert_eia(conn: psycopg.Connection, df: pd.DataFrame) -> int:
    """A few hundred rows: a direct upsert per row in one transaction is enough here
    (no staging table needed below a few thousand rows)."""
    rows = list(df[["series_id", "week_ending", "value"]].itertuples(index=False, name=None))
    try:
        with conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    log.info("%d EIA rows upserted into fact_eia_inventory", len(rows))
    return len(rows)


def run(conn: psycopg.Connection, weeks: int, data_lake: str, today: date | None = None) -> int:
    today = today or date.today()
    series = get_series(conn)
    raw = fetch_all(series, today - timedelta(weeks=weeks))
    storage.write_parquet(raw, storage.join(data_lake, "raw", "eia", f"ingest_date={today}", "eia.parquet"))
    clean = clean_eia(raw)
    clean["ticker"] = clean["series_id"].map(dict(zip(series["series_id"], series["ticker"])))
    storage.write_parquet(clean, storage.join(data_lake, "staging", "eia", f"ingest_date={today}", "eia.parquet"))
    return upsert_eia(conn, clean)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load EIA weekly inventories")
    parser.add_argument("--weeks", type=int, default=8, help="how many weeks back (260 = 5 years)")
    args = parser.parse_args()
    with psycopg.connect(DSN) as connection:
        run(connection, args.weeks, storage.data_lake())
