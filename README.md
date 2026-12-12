# Commodity Market Data Platform

![CI](https://github.com/Guibert-S/commodity-pipeline/actions/workflows/ci.yml/badge.svg)

End-to-end data platform for commodity futures (energy, metals, grains, softs), with a **daily batch pipeline** orchestrated by Airflow and a **real-time streaming path** through Kafka into ClickHouse.

**Stack:** Python · SQL · PostgreSQL · Apache Airflow · Apache Spark · Apache Kafka · ClickHouse · S3 / Parquet · Grafana · Docker · pytest · GitHub Actions

## Architecture

```mermaid
flowchart LR
    subgraph Batch["Daily batch (Airflow, Mon-Fri 22:30 UTC)"]
        Y[Yahoo Finance] --> E[extract]
        E --> R[(S3 raw zone<br/>Parquet by ingest_date)]
        R --> T[transform]
        T --> S[(S3 staging zone)]
        S --> L[load: upsert]
        L --> P[(PostgreSQL<br/>star schema)]
        P --> Q[quality checks]
    end
    subgraph Streaming["Real-time"]
        PR[producer] --> K[[Kafka topic<br/>commodity_ticks]]
        K --> C[consumer] --> CH[(ClickHouse<br/>market.ticks)]
    end
    P -. last close .-> PR
```

## Batch pipeline

| Step | Module | What it does |
| --- | --- | --- |
| Extract | `src/extract.py` | Downloads daily OHLCV prices per ticker; one failing ticker never stops the others; stores the payload untouched as Parquet in a date-partitioned raw zone |
| Transform | `src/transform.py` | Renames and types columns, keeps the exchange trading date (no timezone shift), rounds float noise, drops rows without a close, de-duplicates |
| Load | `src/load.py` | Bulk-inserts into a temporary table, then one set-based `INSERT ... ON CONFLICT DO UPDATE`, all in one transaction |
| Quality | `src/quality.py` | Blocking SQL checks (stale tickers, extreme moves, future dates, negative volumes) and non-blocking OHLC consistency warnings |
| Storage | `src/storage.py` | One API for the data lake: a local folder or an S3 bucket (SeaweedFS locally, AWS S3 in the cloud) chosen by configuration only |
| Orchestration | `dags/commodity_prices_daily.py` | Airflow DAG: `get_tickers → extract → transform → load → quality_checks`, retries, no catchup |

**Data model** (`sql/init/01_warehouse.sql`): `dim_commodity` (one row per commodity) and `fact_daily_price` (grain: one close per commodity per trading day, composite primary key), plus a `v_daily_price` view computing daily returns with a window function.

## Fundamentals: CFTC positioning and EIA inventories

A weekly DAG (`commodity_fundamentals_weekly`, Fridays 23:00 UTC) loads the CFTC *Disaggregated, futures only* report from the public Socrata API: open interest and the long/short positions of producers, swap dealers and managed money for each contract (`src/cot.py`). Same pattern as prices: raw and staging Parquet in the lake, idempotent upsert into `fact_cot_positions`, quality checks (stale reports, positions above open interest). The `v_cot_net` view exposes net speculative positioning, its share of open interest and its weekly change.

The same DAG loads the EIA weekly inventories (`src/eia.py`, API v2): US commercial crude, gasoline and distillate stocks, and Lower 48 natural gas storage, into `fact_eia_inventory`. The `v_eia_inventory` view adds the weekly build or draw and the distance to the 5-year average for the same week, the way the market reads the report. The EIA API key lives in a local `.env` file (see `.env.example`), never in Git.

Schema changes on an existing warehouse go through idempotent SQL migrations (`sql/migrations/`, applied by `src/migrate.py` at the start of the DAG).

## Spark analytics (gold layer)

`src/backfill.py` loads several years of history through the same extract / transform / load functions as the DAG. `src/spark_analytics.py` (PySpark) then reads every staging partition of the lake and builds the mart:

| Output | Content |
| --- | --- |
| `mart/daily_metrics` | Daily and log returns, 20-day annualised volatility, 50-day moving average, drawdown from peak; partitioned by ticker |
| `mart/monthly_summary` | Monthly OHLC candles (`min_by` / `max_by`), volume, monthly return |
| `mart/return_correlations` | Correlation of daily returns for every commodity pair over the last year (self-join on date) |

Overlapping daily ingestions are de-duplicated with a window function (latest `ingest_date` wins). Run it with `docker compose run --rm spark`; it reads and writes S3 through the `s3a://` connector.

## Streaming

- `src/stream_producer.py` publishes a tick per commodity every 0.5 s to the `commodity_ticks` topic, keyed by ticker so each commodity stays ordered within its partition (`acks=all`, idempotent producer). Prices are simulated with a random walk starting from the last close in PostgreSQL.
- `src/stream_consumer.py` reads the topic in a consumer group and writes to ClickHouse in batches (500 messages or 2 s). Offsets are committed **after** the write: at-least-once delivery.
- `clickhouse/queries.sql`: 1-minute OHLC candles with `argMin` / `argMax`.

## Dashboards (Grafana)

Three dashboards at http://localhost:3000, provisioned from `grafana/` (data sources and dashboards are JSON/YAML in Git, nothing configured by hand):

| Dashboard | Source | Content |
| --- | --- | --- |
| Commodity markets | PostgreSQL | Close price, 20-day volatility, performance table, managed-money positioning (CFTC), crude and gas stocks vs 5-year average (EIA) |
| Real-time ticks | ClickHouse | Live price, 1-minute candles, ticks per minute, stream freshness; refreshed every 5 s |
| Pipeline health | PostgreSQL | The quality rules as green/red tiles, freshness of every source, rows loaded per day |

The CI runs every PostgreSQL query of the dashboards against the test warehouse, so a schema change cannot silently break a panel.

## Design decisions

- **Idempotent loads.** The composite key `(commodity_id, trade_date)` plus an upsert means any run, retry or backfill can be replayed without duplicates.
- **10-day lookback window.** Each run re-fetches the last 10 days, so weekends, holidays, late corrections and missed runs heal automatically.
- **Raw zone kept untouched.** Bugs in the transform can be fixed and history reprocessed without calling the source again.
- **S3 data lake in Parquet.** Columnar, typed and compressed files, Hive-style partitions (`ingest_date=`); the same code runs on a local S3 server and on AWS.
- **Logic separated from orchestration.** The DAG only wires tasks; all logic lives in plain, unit-tested Python modules.
- **Fail loudly on bad data.** Quality checks fail the run instead of letting wrong numbers reach users. A real example caught in Yahoo data: cocoa closing above the session high.

## Run it locally

Requirements: Docker Desktop, Python 3.11+, a free EIA API key (copy `.env.example` to `.env` and fill it in).

```bash
docker compose up -d --build          # PostgreSQL, Airflow, Kafka, ClickHouse, SeaweedFS (S3)
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

- **Batch:** open http://localhost:8080, enable `commodity_prices_daily`, trigger a run.
- **Streaming:** run `python src/stream_producer.py` and `python src/stream_consumer.py` in two terminals, then query ClickHouse at http://localhost:8123/play.
- **History + Spark:** `docker compose exec airflow python /opt/airflow/src/backfill.py --years 5`, then `docker compose run --rm spark`.
- **Dashboards:** http://localhost:3000 (admin / admin).
- **Warehouse:** `docker compose exec postgres psql -U warehouse -d warehouse -c "SELECT * FROM v_daily_price ORDER BY trade_date DESC LIMIT 10;"`

## Tests and CI

```bash
pytest -v      # unit tests; integration tests run when TEST_WAREHOUSE_DSN points at a test database
```

GitHub Actions (`.github/workflows/ci.yml`) runs on every push: ruff lint, unit tests, Spark tests on a local session, S3 tests against an in-memory S3 server (moto), integration tests of the load against a throw-away PostgreSQL, and validation of `docker-compose.yml`.

## Roadmap

- [x] Raw and staging zones on S3 (SeaweedFS locally), Parquet instead of CSV
- [x] Spark analytics on the full history (gold layer)
- [x] CFTC Commitments of Traders (weekly positioning)
- [x] EIA weekly inventories (crude, products, natural gas storage)
- [x] Grafana dashboards as code (markets, real time, pipeline health)
- [ ] Spark: price reaction to inventory surprises and positioning
- [ ] Alerting on failed runs (Telegram)
- [ ] Live market data feed for the streaming path
- [ ] Deployment on AWS / Kubernetes
