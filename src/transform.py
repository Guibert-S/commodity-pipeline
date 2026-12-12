"""
Lesson 6 - TRANSFORM: raw prices -> clean, typed rows ready for the database.

Run the tests with:  pytest -v
"""

import logging
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)

COLUMN_MAPPING = {
    "ticker": "ticker",
    "Date": "trade_date",
    "Open": "open",
    "High": "high",
    "Low": "low",
    "Close": "close",
    "Volume": "volume",
}
OUTPUT_COLUMNS = list(COLUMN_MAPPING.values())
PRICE_COLUMNS = ["open", "high", "low", "close"]


def clean_prices(raw: pd.DataFrame) -> pd.DataFrame:
    """Pure function: raw DataFrame in, clean DataFrame out. No file, no network."""
    # 1. Rename to snake_case (database convention) and keep only the columns we load.
    #    .copy() -> we work on a new DataFrame, never on the caller's one.
    df = raw.rename(columns=COLUMN_MAPPING)[OUTPUT_COLUMNS].copy()

    # 2. "2026-12-02 00:00:00-05:00" -> date(2026, 12, 2)
    #    We keep the first 10 characters instead of converting to UTC:
    #    the offset is -05:00 in winter and -04:00 in summer, and a UTC conversion
    #    could shift the day. The grain of the table is the trading day.
    df["trade_date"] = pd.to_datetime(
        df["trade_date"].astype(str).str[:10], format="%Y-%m-%d"
    ).dt.date

    # 3. Prices -> numbers rounded to 4 decimals, the precision of NUMERIC(14, 4).
    #    86.3499984741211 -> 86.35 (float noise from the source).
    #    errors="coerce": a non-numeric value becomes NaN instead of crashing the run.
    for col in PRICE_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce").round(4)

    # Volume -> nullable integer (keeps missing volumes as <NA> instead of crashing)
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").astype("Int64")

    # 4. A row without a close price is unusable: drop it, and say so in the logs.
    #    We do NOT drop negative prices: WTI closed at -37.63 USD on 20 April 2020.
    before = len(df)
    df = df.dropna(subset=["close"])
    dropped = before - len(df)
    if dropped:
        log.warning("%d rows dropped: no close price", dropped)

    # 5. The source may send the same day twice (e.g. a corrected price):
    #    keep the LAST version for each (ticker, trade_date) = the grain of the fact table.
    df = df.drop_duplicates(subset=["ticker", "trade_date"], keep="last")

    # Sort for readable output and stable tests
    return df.sort_values(["ticker", "trade_date"]).reset_index(drop=True)


def transform_file(raw_path: Path, data_lake: Path) -> Path:
    """Read a raw file, clean it, write it to data_lake/staging/prices/<same partition>/prices.csv"""
    raw = pd.read_csv(raw_path)
    clean = clean_prices(raw)

    partition = raw_path.parent.name            # e.g. "ingest_date=2026-12-12"
    folder = data_lake / "staging" / "prices" / partition
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "prices.csv"
    clean.to_csv(path, index=False)
    log.info("Staging file written: %s (%d rows)", path, len(clean))
    return path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # Transform the most recent raw partition
    latest = sorted(Path("data/raw/prices").glob("ingest_date=*/prices.csv"))[-1]
    out = transform_file(latest, Path("data"))
    print(pd.read_csv(out).head(10))
