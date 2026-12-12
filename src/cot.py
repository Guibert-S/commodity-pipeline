"""
Lesson 14 - CFTC COMMITMENTS OF TRADERS: who holds the futures positions.

Every Friday (3:30 pm New York), the CFTC publishes the positions held the previous
Tuesday by each category of trader, for every futures market. We use the
"Disaggregated, futures only" report and keep three categories:
  - producers / merchants (hedgers: oil companies, grain traders...)
  - swap dealers (banks)
  - managed money (hedge funds, CTAs: the speculators traders watch most)

Source: CFTC public reporting API (Socrata), free, no key needed.
Same pattern as the prices: extract -> raw (Parquet) -> transform -> idempotent upsert.

Backfill / manual run:  python src/cot.py --weeks 260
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

API_URL = "https://publicreporting.cftc.gov/resource/72hh-3qpy.json"   # Disaggregated, futures only
DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")

# API field -> our column. The double underscore in "swap__positions_short_all" is
# really how the CFTC spells it: copy field names from the documentation, never guess.
COLUMN_MAPPING = {
    "cftc_contract_market_code": "cftc_code",
    "report_date_as_yyyy_mm_dd": "report_date",
    "open_interest_all": "open_interest",
    "prod_merc_positions_long_all": "prod_long",
    "prod_merc_positions_short_all": "prod_short",
    "swap_positions_long_all": "swap_long",
    "swap__positions_short_all": "swap_short",
    "m_money_positions_long_all": "mm_long",
    "m_money_positions_short_all": "mm_short",
    "m_money_positions_spread_all": "mm_spread",
}
POSITION_COLUMNS = [c for c in COLUMN_MAPPING.values() if c not in ("cftc_code", "report_date")]


# --------------------------------------------------------------------------- extract
def fetch_cot(codes: list[str], since: date, timeout: int = 60) -> pd.DataFrame:
    """Download the weekly reports of the given contracts since a date (SoQL query)."""
    codes_sql = ", ".join(f"'{c}'" for c in codes)   # codes come from our own table, not from users
    params = {
        "$select": ", ".join(COLUMN_MAPPING),
        "$where": f"cftc_contract_market_code in ({codes_sql}) AND report_date_as_yyyy_mm_dd >= '{since}T00:00:00'",
        "$order": "report_date_as_yyyy_mm_dd",
        "$limit": 50000,
    }
    headers = {"X-App-Token": os.environ["CFTC_APP_TOKEN"]} if os.environ.get("CFTC_APP_TOKEN") else {}
    response = requests.get(API_URL, params=params, headers=headers, timeout=timeout)
    response.raise_for_status()          # HTTP error -> exception -> Airflow retries the task
    rows = response.json()
    log.info("%d COT rows downloaded since %s", len(rows), since)
    if not rows:
        raise RuntimeError("No COT data returned: API down, or wrong contract codes?")
    return pd.DataFrame(rows)


def save_raw(df: pd.DataFrame, data_lake: str, ingest_date: date) -> str:
    path = storage.join(data_lake, "raw", "cot", f"ingest_date={ingest_date}", "cot.parquet")
    return storage.write_parquet(df, path)


# --------------------------------------------------------------------------- transform
def clean_cot(raw: pd.DataFrame) -> pd.DataFrame:
    """API strings -> typed columns. The API returns every number as a string."""
    df = raw.rename(columns=COLUMN_MAPPING)[list(COLUMN_MAPPING.values())].copy()
    df["report_date"] = pd.to_datetime(df["report_date"].str[:10], format="%Y-%m-%d").dt.date
    for col in POSITION_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    df = df.dropna(subset=["open_interest"])
    return df.drop_duplicates(subset=["cftc_code", "report_date"], keep="last").reset_index(drop=True)


# --------------------------------------------------------------------------- load
CREATE_TEMP_SQL = """
CREATE TEMP TABLE tmp_cot (
    cftc_code TEXT, report_date DATE, open_interest BIGINT,
    prod_long BIGINT, prod_short BIGINT, swap_long BIGINT, swap_short BIGINT,
    mm_long BIGINT, mm_short BIGINT, mm_spread BIGINT
) ON COMMIT DROP
"""
INSERT_TEMP_SQL = f"INSERT INTO tmp_cot ({', '.join(COLUMN_MAPPING.values())}) VALUES ({', '.join(['%s'] * 10)})"
MERGE_SQL = """
INSERT INTO fact_cot_positions (commodity_id, report_date, open_interest, prod_long, prod_short,
                                swap_long, swap_short, mm_long, mm_short, mm_spread, loaded_at)
SELECT d.commodity_id, t.report_date, t.open_interest, t.prod_long, t.prod_short,
       t.swap_long, t.swap_short, t.mm_long, t.mm_short, t.mm_spread, now()
FROM tmp_cot t
JOIN dim_commodity d ON d.cftc_code = t.cftc_code
ON CONFLICT (commodity_id, report_date) DO UPDATE SET
    open_interest = EXCLUDED.open_interest,
    prod_long = EXCLUDED.prod_long, prod_short = EXCLUDED.prod_short,
    swap_long = EXCLUDED.swap_long, swap_short = EXCLUDED.swap_short,
    mm_long = EXCLUDED.mm_long, mm_short = EXCLUDED.mm_short, mm_spread = EXCLUDED.mm_spread,
    loaded_at = EXCLUDED.loaded_at
"""


def get_code_map(conn: psycopg.Connection) -> dict[str, str]:
    """CFTC code -> our ticker, from the dimension table."""
    rows = conn.execute("SELECT cftc_code, ticker FROM dim_commodity WHERE cftc_code IS NOT NULL").fetchall()
    return dict(rows)


def upsert_cot(conn: psycopg.Connection, df: pd.DataFrame) -> int:
    """Same staging-table + merge pattern as the prices (lesson 7), in one transaction."""
    cols = list(COLUMN_MAPPING.values())
    rows = [tuple(r) for r in df[cols].astype(object).where(df[cols].notna(), None).itertuples(index=False)]
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TEMP_SQL)
            cur.executemany(INSERT_TEMP_SQL, rows)
            cur.execute(MERGE_SQL)
            affected = cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    log.info("%d COT rows upserted into fact_cot_positions", affected)
    return affected


def run(conn: psycopg.Connection, weeks: int, data_lake: str, today: date | None = None) -> int:
    """Extract -> raw -> transform -> staging -> load, for the last `weeks` weeks."""
    today = today or date.today()
    code_map = get_code_map(conn)
    raw = fetch_cot(sorted(code_map), today - timedelta(weeks=weeks))
    save_raw(raw, data_lake, today)
    clean = clean_cot(raw)
    # the ticker travels with the data: Spark can join positions and prices from the lake alone
    clean["ticker"] = clean["cftc_code"].map(code_map)
    storage.write_parquet(clean, storage.join(data_lake, "staging", "cot", f"ingest_date={today}", "cot.parquet"))
    return upsert_cot(conn, clean)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Load CFTC Commitments of Traders positions")
    parser.add_argument("--weeks", type=int, default=8, help="how many weeks back (260 = 5 years)")
    args = parser.parse_args()
    with psycopg.connect(DSN) as connection:
        run(connection, args.weeks, storage.data_lake())
