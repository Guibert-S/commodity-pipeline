"""
Lesson 14 - tests of the CFTC Commitments of Traders pipeline.

Unit tests use rows shaped like the CFTC API answer (every value is a string).
Integration tests (only with TEST_WAREHOUSE_DSN, i.e. in the CI) check the upsert
and the analyst view against a real PostgreSQL.
"""

import os
from datetime import date

import pandas as pd
import pytest

import cot

API_ROW = {
    "cftc_contract_market_code": "067651",
    "report_date_as_yyyy_mm_dd": "2026-12-08T00:00:00.000",
    "open_interest_all": "1850000",
    "prod_merc_positions_long_all": "400000",
    "prod_merc_positions_short_all": "600000",
    "swap_positions_long_all": "300000",
    "swap__positions_short_all": "350000",
    "m_money_positions_long_all": "250000",
    "m_money_positions_short_all": "100000",
    "m_money_positions_spread_all": "90000",
}


def api_rows(*overrides):
    return pd.DataFrame([{**API_ROW, **o} for o in overrides])


def test_clean_cot_types_and_names():
    out = cot.clean_cot(api_rows({}))

    assert list(out.columns) == list(cot.COLUMN_MAPPING.values())
    assert out.loc[0, "report_date"] == date(2026, 12, 8)
    assert out.loc[0, "mm_long"] == 250000 and out.loc[0, "swap_short"] == 350000


def test_clean_cot_drops_duplicates_keeping_last():
    out = cot.clean_cot(api_rows({}, {"m_money_positions_long_all": "260000"}))   # corrected re-publication

    assert len(out) == 1 and out.loc[0, "mm_long"] == 260000


def test_fetch_builds_the_query(monkeypatch):
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return [API_ROW]

    def fake_get(url, params, headers, timeout):
        captured.update(url=url, params=params)
        return FakeResponse()

    monkeypatch.setattr(cot.requests, "get", fake_get)
    df = cot.fetch_cot(["067651", "088691"], date(2026, 10, 1))

    assert len(df) == 1
    assert "cftc_contract_market_code in ('067651', '088691')" in captured["params"]["$where"]
    assert "report_date_as_yyyy_mm_dd >= '2026-10-01T00:00:00'" in captured["params"]["$where"]


# ----------------------------------------------------------------- integration (CI only)
DSN = os.environ.get("TEST_WAREHOUSE_DSN")
needs_db = pytest.mark.skipif(not DSN, reason="needs a test PostgreSQL (TEST_WAREHOUSE_DSN)")


@pytest.fixture
def conn():
    import psycopg

    import migrate

    with psycopg.connect(DSN) as connection:
        migrate.apply_migrations(connection)            # idempotent: safe to apply again
        connection.execute("TRUNCATE fact_cot_positions")
        connection.commit()
        yield connection


@needs_db
def test_upsert_cot_is_idempotent_and_maps_codes(conn):
    df = cot.clean_cot(api_rows({}, {"cftc_contract_market_code": "999999"}))   # second code is unknown

    assert cot.upsert_cot(conn, df) == 1                # unknown contract ignored by the join
    assert cot.upsert_cot(conn, df) == 1                # re-run: updated, not duplicated
    assert conn.execute("SELECT count(*) FROM fact_cot_positions").fetchone()[0] == 1


@needs_db
def test_net_positioning_view(conn):
    cot.upsert_cot(conn, cot.clean_cot(api_rows({})))
    ticker, mm_net, pct = conn.execute("SELECT ticker, mm_net, mm_net_pct_oi FROM v_cot_net").fetchone()

    assert ticker == "CL=F"
    assert mm_net == 150000                             # 250k long - 100k short
    assert float(pct) == pytest.approx(8.11)            # 150k / 1.85M
