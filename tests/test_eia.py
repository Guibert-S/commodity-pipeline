"""
Lesson 14 (part 2) - tests of the EIA inventories pipeline. No network, no real key:
the API is replaced by a fake that answers in the same JSON shape.
"""

import os
from datetime import date

import pandas as pd
import pytest

import eia


def api_rows(*rows):
    return pd.DataFrame([{"period": p, "series": s, "value": v, "units": "MBBL"} for s, p, v in rows])


def test_clean_eia_types_and_drops_missing():
    raw = api_rows(("WCESTUS1", "2026-12-04", "421500"), ("WCESTUS1", "2026-12-11", None))
    out = eia.clean_eia(raw)

    assert list(out.columns) == ["series_id", "week_ending", "value"]
    assert len(out) == 1
    assert out.loc[0, "week_ending"] == date(2026, 12, 4) and out.loc[0, "value"] == 421500.0


def test_missing_key_fails_with_a_clear_message(monkeypatch):
    monkeypatch.delenv("EIA_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="EIA_API_KEY"):
        eia.api_key()


def test_fetch_series_builds_the_request(monkeypatch):
    monkeypatch.setenv("EIA_API_KEY", "test-key")
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"response": {"data": [{"period": "2026-12-04", "series": "WCESTUS1", "value": 421500}]}}

    def fake_get(url, params, timeout):
        captured.update(url=url, params=params)
        return FakeResponse()

    monkeypatch.setattr(eia.requests, "get", fake_get)
    df = eia.fetch_series("petroleum/stoc/wstk", ["WCESTUS1", "WGTSTUS1"], date(2026, 10, 1))

    assert captured["url"] == "https://api.eia.gov/v2/petroleum/stoc/wstk/data/"
    assert captured["params"]["facets[series][]"] == ["WCESTUS1", "WGTSTUS1"]
    assert captured["params"]["api_key"] == "test-key" and captured["params"]["start"] == "2026-10-01"
    assert len(df) == 1


# ----------------------------------------------------------------- integration (CI only)
DSN = os.environ.get("TEST_WAREHOUSE_DSN")
needs_db = pytest.mark.skipif(not DSN, reason="needs a test PostgreSQL (TEST_WAREHOUSE_DSN)")


@pytest.fixture
def conn():
    import psycopg

    import migrate

    with psycopg.connect(DSN) as connection:
        migrate.apply_migrations(connection)
        connection.execute("TRUNCATE fact_eia_inventory")
        connection.commit()
        yield connection


@needs_db
def test_upsert_is_idempotent(conn):
    df = eia.clean_eia(api_rows(("WCESTUS1", "2026-12-04", "421500")))

    eia.upsert_eia(conn, df)
    eia.upsert_eia(conn, df)
    assert conn.execute("SELECT count(*) FROM fact_eia_inventory").fetchone()[0] == 1


@needs_db
def test_view_compares_with_the_5_year_average(conn):
    # Same ISO week in 2024 and 2025 (400 and 420 -> average 410), then 2026 at 451
    rows = [("WCESTUS1", "2024-12-06", "400000"), ("WCESTUS1", "2025-12-05", "420000"),
            ("WCESTUS1", "2026-11-27", "455000"), ("WCESTUS1", "2026-12-04", "451000")]
    eia.upsert_eia(conn, eia.clean_eia(api_rows(*rows)))

    change, avg5, pct = conn.execute(
        "SELECT weekly_change, value_5y_avg, pct_vs_5y_avg FROM v_eia_inventory "
        "WHERE series_id = 'WCESTUS1' AND week_ending = '2026-12-04'"
    ).fetchone()
    assert float(change) == -4000          # a 4 million barrel draw
    assert float(avg5) == 410000
    assert float(pct) == 10.0              # 10% above the 5-year average
