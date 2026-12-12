"""
Lesson 5 - EXTRACT: download daily commodity prices and store them RAW.

Run with:  python src/extract.py
"""

import logging
from datetime import date, timedelta

import pandas as pd
import yfinance as yf

import storage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

RAW_COLUMNS = ["ticker", "Date", "Open", "High", "Low", "Close", "Volume"]


def fetch_prices(tickers: list[str], start: date, end: date) -> pd.DataFrame:
    """Download daily prices for each ticker. One failing ticker must not stop the others."""
    frames = []
    for ticker in tickers:
        try:
            hist = yf.Ticker(ticker).history(start=start, end=end, interval="1d")
        except Exception:
            log.exception("Failed to fetch %s", ticker)
            continue

        if hist.empty:
            log.warning("No data for %s", ticker)
            continue

        hist = hist.reset_index()
        hist["ticker"] = ticker
        frames.append(hist[RAW_COLUMNS])

    if not frames:
        raise RuntimeError("No data fetched — source may be down")
    return pd.concat(frames, ignore_index=True)


def save_raw(df: pd.DataFrame, data_lake: str, ingest_date: date) -> str:
    """Write the raw data to <data_lake>/raw/prices/ingest_date=YYYY-MM-DD/prices.parquet

    Works for a local folder and for an S3 bucket (see storage.py).
    Parquet keeps the column types (the timestamps with their timezone included).
    """
    path = storage.join(data_lake, "raw", "prices", f"ingest_date={ingest_date}", "prices.parquet")
    return storage.write_parquet(df, path)


if __name__ == "__main__":
    today = date.today()
    # end is exclusive -> today + 1 day to include today
    df = fetch_prices(["CL=F", "GC=F", "CC=F", "FAKE=X"], today - timedelta(days=10), today + timedelta(days=1))
    path = save_raw(df, storage.data_lake(), today)
    print(df.head(), "\n", len(df), "rows ->", path)
