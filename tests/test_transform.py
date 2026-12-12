"""
Lesson 6 - unit tests for clean_prices(). No network, no database: fast and repeatable.

Run them with:  pytest -v
"""

from datetime import date

import pandas as pd

from transform import OUTPUT_COLUMNS, clean_prices


def make_raw(rows):
    """Build a fake raw DataFrame with the same columns as the raw CSV."""
    return pd.DataFrame(rows, columns=["ticker", "Date", "Open", "High", "Low", "Close", "Volume"])


def test_renames_columns_and_parses_date():
    raw = make_raw([["CL=F", "2026-12-02 00:00:00-05:00", 86.35, 88.09, 86.03, 86.99, 206670]])
    out = clean_prices(raw)

    assert list(out.columns) == OUTPUT_COLUMNS
    assert out.loc[0, "trade_date"] == date(2026, 12, 2)


def test_rounds_float_noise():
    raw = make_raw([["CL=F", "2026-12-02", 86.3499984741211, 88.09, 86.03, 86.98999786376953, 1]])
    out = clean_prices(raw)

    assert out.loc[0, "open"] == 86.35
    assert out.loc[0, "close"] == 86.99


def test_summer_time_keeps_the_same_day():
    # Summer offset (-04:00): the calendar day must not move
    raw = make_raw([["CL=F", "2026-07-01 00:00:00-04:00", 1, 1, 1, 1, 1]])
    out = clean_prices(raw)

    assert out.loc[0, "trade_date"] == date(2026, 7, 1)


def test_drops_rows_without_close():
    raw = make_raw([
        ["NG=F", "2026-12-09", 3.1, 3.2, 3.0, None, 100],   # no close -> dropped
        ["NG=F", "2026-12-10", 3.1, 3.2, 3.0, 3.15, 100],
    ])
    out = clean_prices(raw)

    assert len(out) == 1
    assert out.loc[0, "trade_date"] == date(2026, 12, 10)


def test_removes_duplicates_keeping_last():
    raw = make_raw([
        ["GC=F", "2026-12-10", 1, 1, 1, 2000.0, 10],
        ["GC=F", "2026-12-10", 1, 1, 1, 2005.0, 10],   # corrected value sent later
    ])
    out = clean_prices(raw)

    assert len(out) == 1
    assert out.loc[0, "close"] == 2005.0


def test_negative_prices_are_kept():
    # WTI, 20 April 2020: real data, must NOT be filtered out
    raw = make_raw([["CL=F", "2020-04-20", 17.73, 17.85, -40.32, -37.63, 247947]])
    out = clean_prices(raw)

    assert out.loc[0, "close"] == -37.63
