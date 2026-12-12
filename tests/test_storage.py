"""
Lesson 12 - tests of the storage layer, on a local folder AND on S3.

The S3 tests start a fake S3 server in memory (moto): same API as AWS, no account,
no network. That is how you test S3 code in CI without paying or leaking credentials.
"""

from datetime import date

import pandas as pd
import pytest

import storage


def sample() -> pd.DataFrame:
    return pd.DataFrame({"ticker": ["CL=F", "GC=F"], "trade_date": [date(2026, 12, 11)] * 2, "close": [77.2, 4200.0]})


def test_join_and_is_s3():
    assert storage.join("s3://lake/", "raw", "prices") == "s3://lake/raw/prices"
    assert storage.is_s3("s3://lake") and not storage.is_s3("data")


def test_local_round_trip(tmp_path):
    path = storage.join(str(tmp_path), "raw", "prices", "ingest_date=2026-12-11", "prices.parquet")
    storage.write_parquet(sample(), path)

    back = storage.read_parquet(path)
    pd.testing.assert_frame_equal(back, sample())     # types survive the trip (dates stay dates)


def test_latest_partition_local(tmp_path):
    for day in ["2026-12-10", "2026-12-11"]:
        path = storage.join(str(tmp_path), "staging", "prices", f"ingest_date={day}", "p.parquet")
        storage.write_parquet(sample(), path)

    assert "ingest_date=2026-12-11" in storage.latest_partition(str(tmp_path), "staging/prices")


@pytest.fixture
def fake_s3(monkeypatch):
    moto_server = pytest.importorskip("moto.server")
    server = moto_server.ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    monkeypatch.setenv("S3_ENDPOINT_URL", f"http://{host}:{port}")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    yield
    server.stop()


def test_s3_round_trip_creates_the_bucket(fake_s3):
    path = "s3://commodity-lake/raw/prices/ingest_date=2026-12-11/prices.parquet"
    storage.write_parquet(sample(), path)                 # bucket does not exist yet

    pd.testing.assert_frame_equal(storage.read_parquet(path), sample())
    assert storage.latest_partition("s3://commodity-lake", "raw/prices") == path
