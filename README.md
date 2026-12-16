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

## Do fundamentals move prices? (Spark study)

`src/spark_fundamentals.py` runs after the gold layer and answers two questions a commodity desk asks every week:

- **Inventory surprises (EIA).** The market reacts to the *surprise*, not the level: weekly change minus the average change of the same ISO week over the previous 5 years (stocks build and draw with the seasons). Each report is matched with the futures return of its release day (Wednesday for petroleum, Thursday for gas, next trading day on holidays). Output: correlation, slope, hit ratio, and average return by quintile of surprise.
- **Speculative positioning (CFTC).** COT index = managed-money net position scaled between its 3-year low (0) and high (1). Forward 4-week returns are compared after extreme long (>= 0.9), neutral and extreme short (<= 0.1) weeks, the classic contrarian reading.

Results land in `mart/fundamentals/`; `src/report_fundamentals.py` draws the charts below. Unit tests plant a known signal in synthetic data and check that the study finds it. Caveats: in-sample, no costs, daily closes.

<!-- results: paste docs/analysis/summary.md here after running the study on real data -->

## Kubernetes and Terraform

The same pipeline, deployed the way a production team would.

**Kubernetes (`k8s/`)**: PostgreSQL as a StatefulSet with its own volume, SeaweedFS as the in-cluster S3, a Job for schema migrations, and Airflow from the official Helm chart with the **KubernetesExecutor** (one pod per task) and **git-sync** (DAGs pulled from `main`). Secrets are created with `kubectl`, never committed.

```bash
kind create cluster --name commodity --config k8s/kind-config.yaml
kubectl apply -f k8s/namespace.yaml
kubectl -n commodity create secret generic warehouse-db \
  --from-literal=username=warehouse --from-literal=password=<pick-one> \
  --from-literal=dsn=postgresql://warehouse:<pick-one>@postgres:5432/warehouse
kubectl -n commodity create secret generic airflow-metadata \
  --from-literal=connection=postgresql://warehouse:<pick-one>@postgres:5432/airflow
kubectl -n commodity create secret generic pipeline-secrets \
  --from-literal=eia_api_key=<your key> --from-literal=aws_access_key_id=local --from-literal=aws_secret_access_key=local
kubectl -n commodity create configmap postgres-init --from-file=sql/init
kubectl apply -k k8s/

docker build -t commodity-airflow:local .
kind load docker-image commodity-airflow:local --name commodity
kubectl apply -f k8s/migrate-job.yaml
helm repo add apache-airflow https://airflow.apache.org
helm upgrade --install airflow apache-airflow/airflow -n commodity -f k8s/airflow-values.yaml
kubectl -n commodity port-forward svc/airflow-api-server 8080:8080   # UI on localhost:8080
```

**Terraform (`terraform/`)**: the AWS side. Versioned, encrypted, non-public S3 data lake with lifecycle rules (raw zone to Infrequent Access after 30 days, old versions expired after 90), HTTPS-only bucket policy, an ECR repository with scan on push, and a least-privilege IAM role that can only read and write objects of this bucket.

```bash
cd terraform && cp terraform.tfvars.example terraform.tfvars
terraform init && terraform plan     # apply only with an AWS account you pay for
```

CI checks `terraform fmt` / `validate`, validates the manifests with kubeconform, and renders the Helm chart with our values.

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

**Alerting** (`grafana/provisioning/alerting/`): provisioned alert rules evaluate every 5 minutes (stale prices, stale CFTC or EIA data, extreme moves, inconsistent positions, failed Airflow DAG runs read from the Airflow metadata database) and notify a Telegram chat. The bot token and chat id come from `.env`.

## Design decisions

- **Idempotent loads.** The composite key `(commodity_id, trade_date)` plus an upsert means any run, retry or backfill can be replayed without duplicates.
- **10-day lookback window.** Each run re-fetches the last 10 days, so weekends, holidays, late corrections and missed runs heal automatically.
- **Raw zone kept untouched.** Bugs in the transform can be fixed and history reprocessed without calling the source again.
- **S3 data lake in Parquet.** Columnar, typed and compressed files, Hive-style partitions (`ingest_date=`); the same code runs on a local S3 server and on AWS.
- **Logic separated from orchestration.** The DAG only wires tasks; all logic lives in plain, unit-tested Python modules.
- **Fail loudly on bad data.** Quality checks fail the run instead of letting wrong numbers reach users. A real example caught in Yahoo data: cocoa closing above the session high.

## Run it locally

Requirements: Docker Desktop (about 6 GB of free disk for all images), Python 3.11+, Git, and a free EIA API key from https://www.eia.gov/opendata/.

### Services and ports

| Service | URL / port | Credentials | Role |
| --- | --- | --- | --- |
| Airflow | http://localhost:8080 | none (local dev) | Orchestration: daily prices, weekly fundamentals |
| Grafana | http://localhost:3000 | admin / admin | Dashboards |
| PostgreSQL | localhost:5432 | warehouse / warehouse | Warehouse (star schema) + Airflow metadata |
| ClickHouse | http://localhost:8123/play | warehouse / warehouse | Real-time ticks |
| Kafka | localhost:29092 | none | Tick stream |
| SeaweedFS (S3) | http://localhost:8333 | any key | Data lake: raw, staging, mart |
| Spark | run on demand | | Analytics on the full history |

### 1. Get the code and configure the secret

```bash
git clone https://github.com/Guibert-S/commodity-pipeline.git
cd commodity-pipeline
cp .env.example .env            # Windows: copy .env.example .env
# edit .env: EIA_API_KEY, and optionally TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID for alerts
```

### 2. Start the platform

```bash
docker compose up -d --build    # first start: several minutes (images, Airflow build, Grafana plugin)
docker compose ps               # every service should be "running"
```

### 3. Bring the warehouse schema up to date

```bash
docker compose exec airflow python /opt/airflow/src/migrate.py
```

Fresh databases get the base schema from `sql/init/`; the migrations add the CFTC and EIA tables. They are idempotent and also run at the start of the weekly DAG.

### 4. Load the history (once)

```bash
docker compose exec airflow python /opt/airflow/src/backfill.py --years 5   # prices
docker compose exec airflow python /opt/airflow/src/cot.py --weeks 260      # CFTC positioning
docker compose exec airflow python /opt/airflow/src/eia.py --weeks 260      # EIA inventories
```

### 5. Turn on the daily and weekly pipelines

Open http://localhost:8080, switch on `commodity_prices_daily` and `commodity_fundamentals_weekly`, and trigger each once (play button). They then run on their schedule (Mon-Fri 22:30 UTC, Fri 23:00 UTC).

### 6. Run the Spark analytics

```bash
docker compose run --rm spark   # first run downloads the S3 connector (a few hundred MB, cached)
```

Then turn the fundamentals study into charts for this README (from your venv, the lake is on localhost:8333):

```powershell
$env:DATA_LAKE_PATH="s3://commodity-lake"; $env:S3_ENDPOINT_URL="http://localhost:8333"
$env:AWS_ACCESS_KEY_ID="local"; $env:AWS_SECRET_ACCESS_KEY="local"
python src/report_fundamentals.py   # -> docs/analysis/*.png and docs/analysis/summary.md
```

### 7. Start the real-time stream

From the project folder on your machine, in two terminals:

```bash
python -m venv .venv
source .venv/bin/activate       # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
python src/stream_producer.py   # terminal 1: publishes ticks to Kafka
python src/stream_consumer.py   # terminal 2: writes them to ClickHouse
```

### 8. Explore

- Dashboards: http://localhost:3000 (Commodity markets, Real-time ticks, Pipeline health).
- Warehouse in SQL:

```bash
docker compose exec postgres psql -U warehouse -d warehouse -c "SELECT * FROM v_daily_price ORDER BY trade_date DESC LIMIT 10;"
docker compose exec postgres psql -U warehouse -d warehouse -c "SELECT * FROM v_cot_net WHERE ticker = 'CL=F' ORDER BY report_date DESC LIMIT 5;"
docker compose exec postgres psql -U warehouse -d warehouse -c "SELECT * FROM v_eia_inventory WHERE series_id = 'WCESTUS1' ORDER BY week_ending DESC LIMIT 5;"
```

- Ticks in ClickHouse: queries in `clickhouse/queries.sql`, to paste in http://localhost:8123/play.

### Stop and reset

```bash
docker compose down             # stop, keep the data
docker compose down -v          # stop and delete all data (databases, lake, caches)
```

### Troubleshooting

| Symptom | Check |
| --- | --- |
| A service is not running | `docker compose logs <service>` (airflow, kafka, clickhouse, seaweedfs, grafana) |
| A DAG task is red | Airflow UI > task > Logs |
| EIA task fails with "EIA_API_KEY is not set" | `.env` exists in the project root, then `docker compose up -d` again |
| Grafana panel shows "relation does not exist" | Run step 3 (migrations) |
| Real-time dashboard is empty | Producer and consumer of step 7 are running |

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
- [x] Alerting to Telegram (data freshness, quality, failed DAG runs)
- [x] Spark: price reaction to inventory surprises and positioning
- [x] Kubernetes (kind + Helm, KubernetesExecutor) and Terraform (S3, ECR, IAM)
- [ ] Live market data feed for the streaming path
- [ ] Deployment on AWS / Kubernetes
