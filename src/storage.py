"""
Lesson 12 - STORAGE: one small API for the data lake, whether it lives in a local
folder ("data") or in an S3 bucket ("s3://commodity-lake").

The rest of the pipeline never knows where the files are: it calls write_parquet /
read_parquet with a path, and this module routes it. Moving from local disk to S3,
or from a local S3 server to real AWS, is then a configuration change, not a code change.

Configuration (environment variables):
  DATA_LAKE_PATH    "data" (default, local folder) or "s3://<bucket>"
  S3_ENDPOINT_URL   only for a LOCAL S3 server (SeaweedFS in docker-compose);
                    leave it unset on real AWS
  AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY   credentials, read by the S3 client itself
"""

import os
from pathlib import Path

import fsspec
import pandas as pd


def data_lake() -> str:
    return os.environ.get("DATA_LAKE_PATH", "data")


def is_s3(path: str) -> bool:
    return str(path).startswith("s3://")


def storage_options(path: str) -> dict | None:
    """Extra settings for S3: the endpoint of a local S3 server. None for local paths."""
    if not is_s3(path):
        return None
    endpoint = os.environ.get("S3_ENDPOINT_URL")
    return {"client_kwargs": {"endpoint_url": endpoint}} if endpoint else {}


def join(base: str, *parts: str) -> str:
    """Join path parts with "/" (works for local paths and S3 keys alike)."""
    return "/".join([str(base).rstrip("/"), *parts])


def _filesystem(path: str):
    fs, _ = fsspec.core.url_to_fs(path, **(storage_options(path) or {}))
    return fs


def write_parquet(df: pd.DataFrame, path: str) -> str:
    """Write a DataFrame as Parquet. Overwrites the file: re-running a day is idempotent."""
    if is_s3(path):
        bucket = path[len("s3://"):].split("/")[0]
        fs = _filesystem(path)
        if not fs.exists(bucket):          # first write: create the bucket
            fs.mkdir(bucket)
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False, storage_options=storage_options(path))
    return path


def read_parquet(path: str) -> pd.DataFrame:
    return pd.read_parquet(path, storage_options=storage_options(path))


def latest_partition(base: str, dataset: str) -> str:
    """Path of the most recent file of a dataset, e.g. <base>/staging/prices/ingest_date=.../prices.parquet"""
    pattern = join(base, dataset, "ingest_date=*", "*.parquet")
    files = sorted(_filesystem(pattern).glob(pattern))
    if not files:
        raise FileNotFoundError(f"No file matches {pattern}")
    latest = files[-1]
    return latest if not is_s3(base) or latest.startswith("s3://") else "s3://" + latest
